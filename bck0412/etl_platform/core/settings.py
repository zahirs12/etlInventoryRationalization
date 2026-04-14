"""
core/settings.py
================
Single source of truth for all platform configuration.

Configuration is loaded exclusively from environment variables (or a ``.env``
file). No configuration lives in source code. All values are validated at
startup via ``Settings.load()``.

Usage
-----
::

    from core.settings import Settings
    settings = Settings.load()           # reads .env from current dir
    settings = Settings.load(Path("config/.env.production"))

The returned ``Settings`` object is **frozen** (immutable after creation) to
prevent accidental mutation across agents.

Environment variables
---------------------
See ``.env.example`` in the project root for the full list with descriptions.
The key variable groups are:

* ``LLM_PROVIDER`` — selects the active LLM backend.
* ``OPENAI_*`` / ``ANTHROPIC_*`` / ``GEMINI_*`` / ``BEDROCK_*`` — provider keys/models.
* ``AGENT_*`` — agent retry, timeout, and confidence settings.
* ``LOG_*`` — log directory, level, and prompt preview toggle.
* ``OUTPUT_DIR`` — root directory for agent JSON outputs and reports.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _load_dotenv(path: Path) -> None:
    """Read ``path`` and set environment variables not already present."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        # Skip blank lines and comments
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        # Strip surrounding quotes and whitespace
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def _env(key: str, default: str = "") -> str:
    """Read a string environment variable."""
    return os.environ.get(key, default).strip()


def _env_int(key: str, default: int) -> int:
    """Read an integer environment variable, falling back to *default*."""
    try:
        return int(os.environ.get(key, str(default)))
    except ValueError:
        return default


def _env_float(key: str, default: float) -> float:
    """Read a float environment variable, falling back to *default*."""
    try:
        return float(os.environ.get(key, str(default)))
    except ValueError:
        return default


def _env_bool(key: str, default: bool = False) -> bool:
    """Read a boolean environment variable (``true``/``1``/``yes`` are truthy)."""
    return os.environ.get(key, str(default)).lower() in ("1", "true", "yes")


# ---------------------------------------------------------------------------
# Nested settings dataclasses (all frozen)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class LLMSettings:
    """
    LLM provider configuration.

    Only the settings for the *active* provider (``provider`` field) are used
    at runtime; the others are silently ignored.

    Attributes
    ----------
    provider:
        Active provider: ``openai`` | ``anthropic`` | ``gemini`` | ``bedrock``.
    """

    provider: str  # openai | anthropic | gemini | bedrock

    # OpenAI
    openai_api_key:     str   = ""
    openai_model:       str   = "gpt-4o"
    openai_max_tokens:  int   = 8192
    openai_temperature: float = 0.1
    openai_timeout:     int   = 120

    # Anthropic
    anthropic_api_key:     str   = ""
    anthropic_model:       str   = "claude-sonnet-4-20250514"
    anthropic_max_tokens:  int   = 8192
    anthropic_temperature: float = 0.1
    anthropic_timeout:     int   = 120

    # Google Gemini
    gemini_api_key:    str = ""
    gemini_model:      str = "gemini-1.5-pro"
    gemini_project_id: str = ""
    gemini_location:   str = "us-central1"

    # AWS Bedrock
    bedrock_region:            str = "us-east-1"
    bedrock_model_id:          str = "anthropic.claude-3-5-sonnet-20241022-v2:0"
    bedrock_access_key_id:     str = ""
    bedrock_secret_access_key: str = ""


@dataclass(frozen=True)
class AgentSettings:
    """
    Agent pipeline runtime configuration.

    Attributes
    ----------
    confidence_threshold:
        Patterns below this score are flagged for human review (0.0–1.0).
    max_retries:
        Number of retry attempts per agent before marking the run failed.
    task_timeout_seconds:
        Maximum wall-clock time per agent execution before forced abort.
    """

    confidence_threshold:  float = 0.90
    max_retries:           int   = 3
    task_timeout_seconds:  int   = 1800


@dataclass(frozen=True)
class LogSettings:
    """
    Observability / logging configuration.

    Attributes
    ----------
    log_dir:
        Directory where the five NDJSON log files are written.
    log_level:
        Minimum Python log level: ``DEBUG`` | ``INFO`` | ``WARNING`` | ``ERROR``.
    log_prompt_preview:
        When ``True``, the first 250 chars of LLM prompts are stored in
        ``llm_calls.log``.  **Disable in staging/production** — prompts may
        contain proprietary ETL source code.
    """

    log_dir:            str  = "logs"
    log_level:          str  = "INFO"
    log_prompt_preview: bool = False


# ---------------------------------------------------------------------------
# Root settings object
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Settings:
    """
    Top-level platform configuration loaded from environment variables.

    Attributes
    ----------
    run_mode:
        Execution mode: ``mvp`` (local dev) | ``factory`` (full GCP).
    environment:
        Deployment environment: ``development`` | ``staging`` | ``production``.
    debug:
        Enable verbose debug output when ``True``.
    output_dir:
        Root directory for all agent JSON outputs and reports.
    db_path:
        Path to the SQLite database file for persistent job/run history.
        Defaults to ``logs/etl_platform.db`` (aligned with architecture doc).
    llm:
        LLM provider settings.
    agent:
        Agent pipeline runtime settings.
    log:
        Observability / logging settings.
    """

    run_mode:    str
    environment: str
    debug:       bool
    output_dir:  str
    db_path:     str
    llm:         LLMSettings
    agent:       AgentSettings
    log:         LogSettings

    @classmethod
    def load(cls, env_file: Path = Path(".env")) -> "Settings":
        """
        Load settings from *env_file* (if it exists) and the process environment.

        Environment variables already set in the process take precedence over
        values in the ``.env`` file (``os.environ.setdefault`` semantics).

        Parameters
        ----------
        env_file:
            Path to the ``.env`` file.  Defaults to ``.env`` in the current
            working directory.  Missing files are silently ignored.

        Returns
        -------
        Settings
            Fully populated, frozen settings object.

        Raises
        ------
        ValueError
            If ``LLM_PROVIDER`` is set to an unsupported value.
        """
        _load_dotenv(env_file)
        provider = _env("LLM_PROVIDER", "openai").lower()
        if provider not in ("openai", "anthropic", "gemini", "bedrock"):
            raise ValueError(
                f"Unsupported LLM_PROVIDER='{provider}'. "
                "Choose: openai | anthropic | gemini | bedrock"
            )
        return cls(
            run_mode=    _env("RUN_MODE", "mvp"),
            environment= _env("ENVIRONMENT", "development"),
            debug=       _env_bool("DEBUG"),
            output_dir=  _env("OUTPUT_DIR", "output"),
            db_path=     _env("DB_PATH", "logs/etl_platform.db"),
            llm=LLMSettings(
                provider=             provider,
                openai_api_key=       _env("OPENAI_API_KEY"),
                openai_model=         _env("OPENAI_MODEL", "gpt-4o"),
                openai_max_tokens=    _env_int("OPENAI_MAX_TOKENS", 8192),
                openai_temperature=   _env_float("OPENAI_TEMPERATURE", 0.1),
                openai_timeout=       _env_int("OPENAI_TIMEOUT", 120),
                anthropic_api_key=    _env("ANTHROPIC_API_KEY"),
                anthropic_model=      _env("ANTHROPIC_MODEL", "claude-sonnet-4-20250514"),
                anthropic_max_tokens= _env_int("ANTHROPIC_MAX_TOKENS", 8192),
                anthropic_temperature=_env_float("ANTHROPIC_TEMPERATURE", 0.1),
                anthropic_timeout=    _env_int("ANTHROPIC_TIMEOUT", 120),
                gemini_api_key=       _env("GEMINI_API_KEY"),
                gemini_model=         _env("GEMINI_MODEL", "gemini-1.5-pro"),
                gemini_project_id=    _env("GEMINI_PROJECT_ID"),
                gemini_location=      _env("GEMINI_LOCATION", "us-central1"),
                bedrock_region=       _env("BEDROCK_REGION", "us-east-1"),
                bedrock_model_id=     _env("BEDROCK_MODEL_ID",
                                          "anthropic.claude-3-5-sonnet-20241022-v2:0"),
                bedrock_access_key_id=    _env("BEDROCK_ACCESS_KEY_ID"),
                bedrock_secret_access_key=_env("BEDROCK_SECRET_ACCESS_KEY"),
            ),
            agent=AgentSettings(
                confidence_threshold= _env_float("AGENT_CONFIDENCE_THRESHOLD", 0.90),
                max_retries=          _env_int("AGENT_MAX_RETRIES", 3),
                task_timeout_seconds= _env_int("AGENT_TASK_TIMEOUT_SECONDS", 1800),
            ),
            log=LogSettings(
                log_dir=            _env("LOG_DIR", "logs"),
                log_level=          _env("LOG_LEVEL", "INFO"),
                log_prompt_preview= _env_bool("LOG_PROMPT_PREVIEW"),
            ),
        )

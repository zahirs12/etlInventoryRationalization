"""
llm/gateway.py
==============
Provider-agnostic LLM gateway.

Switch the active LLM provider by changing ``LLM_PROVIDER`` in ``.env`` —
zero code changes required anywhere else in the codebase.

Supported providers
-------------------
+------------+------------------------------+------------------------------+
| Provider   | Key env var                  | Install                      |
+============+==============================+==============================+
| ``openai`` | ``OPENAI_API_KEY``           | ``pip install openai``       |
+------------+------------------------------+------------------------------+
| ``anthropic``| ``ANTHROPIC_API_KEY``      | ``pip install anthropic``    |
+------------+------------------------------+------------------------------+
| ``gemini`` | ``GEMINI_API_KEY``           | ``pip install google-generativeai`` |
+------------+------------------------------+------------------------------+
| ``bedrock``| AWS credentials in env       | ``pip install boto3``        |
+------------+------------------------------+------------------------------+

Every call is normalised into a :class:`LLMResponse` and logged via
:class:`~observability.logger.ObservabilityManager`.  API keys are **never**
logged — only a SHA-256 prompt hash is stored in ``llm_calls.log``.

Lazy client initialisation
--------------------------
The provider SDK client is initialised lazily on the first ``complete()``
call so the gateway can be constructed at startup without triggering
import errors for providers whose SDK is not installed.
"""
from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from typing import Optional

from core.models import LLMCall
from core.settings import LLMSettings


@dataclass
class LLMResponse:
    """
    Normalised response from any LLM provider.

    Attributes
    ----------
    text:
        Raw completion text returned by the model.
    input_tokens:
        Number of prompt tokens (provider-reported; 0 if unavailable).
    output_tokens:
        Number of completion tokens.
    model:
        Model identifier string used for this call.
    provider:
        Provider name (``openai``, ``anthropic``, ``gemini``, ``bedrock``).
    """

    text:          str
    input_tokens:  int = 0
    output_tokens: int = 0
    model:         str = ""
    provider:      str = ""


class LLMGateway:
    """
    Single entry point for all LLM completions in the pipeline.

    Parameters
    ----------
    cfg:
        LLM configuration section from :class:`~core.settings.Settings`.
    obs:
        Observability manager that receives every LLM call record.
        Pass ``None`` to disable call logging (useful in tests).

    Example
    -------
    ::

        gw   = LLMGateway(settings.llm, obs)
        resp = gw.complete(system=SYSTEM_PROMPT, user=user_prompt,
                           job_id=ctx.job_id, agent_name="PatternClassifier")
        text = resp.text
    """

    def __init__(self, cfg: LLMSettings, obs=None) -> None:
        self.cfg = cfg
        self.obs = obs           # ObservabilityManager or None
        self._client = None      # lazy-loaded provider SDK client

    # ── Public API ────────────────────────────────────────────────────

    def complete(
        self,
        system:     str,
        user:       str,
        job_id:     str = "",
        agent_name: str = "",
        max_tokens: Optional[int] = None,
    ) -> LLMResponse:
        """
        Send a completion request to the configured LLM provider.

        Parameters
        ----------
        system:
            System prompt that defines the model's role and output format.
        user:
            User-turn prompt containing job-specific content.
        job_id:
            Pipeline job identifier (for ``llm_calls.log`` attribution).
        agent_name:
            Calling agent name (for attribution).
        max_tokens:
            Override the provider's default max-tokens setting.

        Returns
        -------
        LLMResponse
            Normalised response with completion text and token counts.

        Raises
        ------
        RuntimeError
            If the provider call fails after exhausting built-in retries
            (the gateway itself does not retry — the Orchestrator handles that).
        ValueError
            If ``LLM_PROVIDER`` is set to an unsupported value.
        """
        t0 = time.monotonic()

        # Build audit record (API key never stored — only prompt hash)
        call = LLMCall(
            provider    = self.cfg.provider,
            model       = self._model_name(),
            job_id      = job_id,
            agent_name  = agent_name,
            prompt_hash = hashlib.sha256((system + user).encode()).hexdigest()[:16],
        )
        if self.obs:
            call.prompt_preview = self.obs.prompt_preview(user)

        try:
            response = self._dispatch(system, user, max_tokens)
            call.input_tokens  = response.input_tokens
            call.output_tokens = response.output_tokens
            call.success       = True
        except Exception as exc:
            call.success     = False
            call.error       = str(exc)
            call.duration_ms = int((time.monotonic() - t0) * 1000)
            if self.obs:
                self.obs.log_llm_call(call)
            raise

        call.duration_ms = int((time.monotonic() - t0) * 1000)
        if self.obs:
            self.obs.log_llm_call(call)
        return response

    # ── Provider dispatch ─────────────────────────────────────────────

    def _dispatch(
        self, system: str, user: str, max_tokens: Optional[int]
    ) -> LLMResponse:
        """Route the completion request to the correct provider method."""
        p = self.cfg.provider
        if p == "openai":
            return self._call_openai(system, user, max_tokens)
        if p == "anthropic":
            return self._call_anthropic(system, user, max_tokens)
        if p == "gemini":
            return self._call_gemini(system, user, max_tokens)
        if p == "bedrock":
            return self._call_bedrock(system, user, max_tokens)
        raise ValueError(
            f"Unknown LLM provider: '{p}'. "
            "Set LLM_PROVIDER to openai | anthropic | gemini | bedrock"
        )

    # ── OpenAI ────────────────────────────────────────────────────────

    def _call_openai(
        self, system: str, user: str, max_tokens: Optional[int]
    ) -> LLMResponse:
        """Call OpenAI Chat Completions API."""
        import openai   # pip install openai

        if self._client is None:
            self._client = openai.OpenAI(
                api_key=self.cfg.openai_api_key,
                timeout=self.cfg.openai_timeout,
            )

        resp = self._client.chat.completions.create(
            model       = self.cfg.openai_model,
            max_tokens  = max_tokens or self.cfg.openai_max_tokens,
            temperature = self.cfg.openai_temperature,
            messages    = [
                {"role": "system", "content": system},
                {"role": "user",   "content": user},
            ],
        )

        return LLMResponse(
            text          = resp.choices[0].message.content or "",
            input_tokens  = resp.usage.prompt_tokens     if resp.usage else 0,
            output_tokens = resp.usage.completion_tokens if resp.usage else 0,
            model         = self.cfg.openai_model,
            provider      = "openai",
        )

    # ── Anthropic ─────────────────────────────────────────────────────

    def _call_anthropic(
        self, system: str, user: str, max_tokens: Optional[int]
    ) -> LLMResponse:
        """Call Anthropic Messages API."""
        import anthropic   # pip install anthropic

        if self._client is None:
            self._client = anthropic.Anthropic(
                api_key=self.cfg.anthropic_api_key
            )

        resp = self._client.messages.create(
            model       = self.cfg.anthropic_model,
            max_tokens  = max_tokens or self.cfg.anthropic_max_tokens,
            temperature = self.cfg.anthropic_temperature,
            system      = system,
            messages    = [{"role": "user", "content": user}],
        )

        return LLMResponse(
            text          = resp.content[0].text if resp.content else "",
            input_tokens  = resp.usage.input_tokens  if resp.usage else 0,
            output_tokens = resp.usage.output_tokens if resp.usage else 0,
            model         = self.cfg.anthropic_model,
            provider      = "anthropic",
        )

    # ── Google Gemini ─────────────────────────────────────────────────

    def _call_gemini(
        self, system: str, user: str, max_tokens: Optional[int]
    ) -> LLMResponse:
        """Call Google Generative AI (Gemini) API."""
        import google.generativeai as genai   # pip install google-generativeai

        if self._client is None:
            genai.configure(api_key=self.cfg.gemini_api_key)
            self._client = genai.GenerativeModel(
                model_name        = self.cfg.gemini_model,
                system_instruction= system,
            )

        gen_cfg = genai.types.GenerationConfig(
            max_output_tokens = max_tokens or 8192,
            temperature       = 0.1,
        )
        resp = self._client.generate_content(user, generation_config=gen_cfg)
        text = resp.text if hasattr(resp, "text") else ""

        return LLMResponse(
            text          = text,
            input_tokens  = getattr(resp.usage_metadata, "prompt_token_count",     0),
            output_tokens = getattr(resp.usage_metadata, "candidates_token_count", 0),
            model         = self.cfg.gemini_model,
            provider      = "gemini",
        )

    # ── AWS Bedrock ───────────────────────────────────────────────────

    def _call_bedrock(
        self, system: str, user: str, max_tokens: Optional[int]
    ) -> LLMResponse:
        """Call AWS Bedrock Runtime (Anthropic Claude on Bedrock)."""
        import boto3, json   # pip install boto3

        if self._client is None:
            session = boto3.Session(
                aws_access_key_id     = self.cfg.bedrock_access_key_id or None,
                aws_secret_access_key = self.cfg.bedrock_secret_access_key or None,
                region_name           = self.cfg.bedrock_region,
            )
            self._client = session.client("bedrock-runtime")

        body = json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": max_tokens or 8192,
            "system":     system,
            "messages":   [{"role": "user", "content": user}],
        })

        raw_resp  = self._client.invoke_model(
            modelId     = self.cfg.bedrock_model_id,
            body        = body,
            contentType = "application/json",
            accept      = "application/json",
        )
        body_out  = json.loads(raw_resp["body"].read())
        text      = body_out.get("content", [{}])[0].get("text", "")
        usage     = body_out.get("usage", {})

        return LLMResponse(
            text          = text,
            input_tokens  = usage.get("input_tokens",  0),
            output_tokens = usage.get("output_tokens", 0),
            model         = self.cfg.bedrock_model_id,
            provider      = "bedrock",
        )

    # ── Utility ───────────────────────────────────────────────────────

    def _model_name(self) -> str:
        """Return the active model identifier string."""
        return {
            "openai":    self.cfg.openai_model,
            "anthropic": self.cfg.anthropic_model,
            "gemini":    self.cfg.gemini_model,
            "bedrock":   self.cfg.bedrock_model_id,
        }.get(self.cfg.provider, "unknown")

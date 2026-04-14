"""
observability/logger.py
=======================
Structured observability layer for the ETL Modernization Analyzer.

Five dedicated NDJSON (newline-delimited JSON) log streams are maintained,
each optimised for a different operational concern:

+------------------+--------------------------------------------------+
| File             | Purpose                                          |
+==================+==================================================+
| ``app.log``      | General platform events at INFO+ level.          |
|                  | First file operators open when debugging.        |
+------------------+--------------------------------------------------+
| ``agent_trace.log`` | Per-agent start/stop/status/duration.         |
|                  | Use to reconstruct exactly what each agent did.  |
+------------------+--------------------------------------------------+
| ``llm_calls.log``| Every LLM API call: provider, model, tokens,     |
|                  | latency, prompt hash.  Used for cost analysis.   |
+------------------+--------------------------------------------------+
| ``errors.log``   | All exceptions with full Python tracebacks.      |
|                  | Never truncated; append-only.                    |
+------------------+--------------------------------------------------+
| ``audit.log``    | Immutable append-only audit trail.               |
|                  | Pipeline start/stop, agent lifecycle events.     |
+------------------+--------------------------------------------------+

Design decisions
----------------
* **NDJSON format** — every line is a self-contained JSON object parseable
  by ``jq``, Datadog, Splunk, or any log aggregator without configuration.
* **Line-buffered file handles** — kept open across the run for performance;
  flushed after every write so no events are lost on crash.
* **``agent_span()`` context manager** — wraps each agent execution, captures
  start/stop timestamps, serialises the result to JSON, and appends to
  ``agent_trace.log`` and ``audit.log`` atomically.
* **API key safety** — prompts are hashed (SHA-256); raw text is only stored
  when ``LOG_PROMPT_PREVIEW=true`` (disabled by default).

Usage
-----
::

    from observability.logger import ObservabilityManager
    obs = ObservabilityManager(log_dir="logs", output_dir="output")

    # Log a plain message
    obs.log_app("Pipeline started", job_id=ctx.job_id)

    # Log an LLM call record
    obs.log_llm_call(call)

    # Wrap an agent execution
    with obs.agent_span(ctx, "PatternClassifierAgent") as span:
        span.output["patterns"] = classify(...)
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
import traceback
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator, Optional

from core.models import AgentResult, AgentStatus, LLMCall, PipelineContext


# ---------------------------------------------------------------------------
# Module-level Python logger (stderr, for startup errors only)
# ---------------------------------------------------------------------------

# Use a dedicated logger name so callers can configure it independently.
_py_log = logging.getLogger("etl_platform")


def _utcnow() -> str:
    """Return current UTC timestamp as ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


def _jl(payload: dict) -> str:
    """Serialise *payload* to a single JSON line (no newline appended)."""
    return json.dumps(payload, default=str, ensure_ascii=False)


# ---------------------------------------------------------------------------
# ObservabilityManager
# ---------------------------------------------------------------------------

class ObservabilityManager:
    """
    Central observability hub for the ETL Modernization Analyzer.

    Manages five NDJSON log file streams and the per-agent JSON output
    writer.  Instantiate **once** in ``cli.py`` or ``main()`` and pass
    the instance to every agent and the LLM gateway.

    Parameters
    ----------
    log_dir:
        Directory where the five ``.log`` files are created.
    output_dir:
        Root directory for agent JSON output files.
    log_level:
        Minimum Python logging level forwarded to stderr.
    log_prompt_preview:
        When ``True``, store the first 250 chars of LLM prompts in
        ``llm_calls.log``.  Keep ``False`` in staging/production.
    """

    #: Names of the five log streams.
    STREAMS = ("app", "agent_trace", "llm_calls", "errors", "audit")

    def __init__(
        self,
        log_dir:            str  = "logs",
        output_dir:         str  = "output",
        log_level:          str  = "INFO",
        log_prompt_preview: bool = False,
    ) -> None:
        self.log_dir    = Path(log_dir)
        self.output_dir = Path(output_dir)
        self.log_prompt_preview = log_prompt_preview

        # Ensure directories exist before opening file handles.
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        # Open one line-buffered file handle per stream (kept open for perf).
        self._handles: dict[str, object] = {}
        for name in self.STREAMS:
            path = self.log_dir / f"{name}.log"
            # buffering=1 → line-buffered; ensures data reaches disk on crash.
            self._handles[name] = open(path, "a", encoding="utf-8", buffering=1)

        # Configure the Python stdlib logger (stderr + level).
        level = getattr(logging, log_level.upper(), logging.INFO)
        _py_log.setLevel(level)
        if not _py_log.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(
                logging.Formatter("[%(levelname)s] %(name)s — %(message)s")
            )
            _py_log.addHandler(handler)

        # Emit startup events to both app and audit streams.
        self._write("app",   {"event": "observability_started",
                              "log_dir": str(self.log_dir),
                              "output_dir": str(self.output_dir)})
        self._write("audit", {"event": "system_start"})

    # ── Internal writer ────────────────────────────────────────────────

    def _write(self, stream: str, payload: dict) -> None:
        """Append a JSON line to *stream*.  Thread-safe (GIL protected)."""
        payload.setdefault("timestamp", _utcnow())
        line = _jl(payload) + "\n"
        handle = self._handles.get(stream)
        if handle:
            handle.write(line)  # type: ignore[union-attr]

    # ── app.log ────────────────────────────────────────────────────────

    def log_app(
        self,
        message: str,
        level:   str = "INFO",
        job_id:  str = "",
        agent:   str = "",
        **extra,
    ) -> None:
        """
        Write a general platform event to ``app.log`` and stderr.

        Parameters
        ----------
        message:
            Human-readable event description.
        level:
            Log level string: ``DEBUG`` | ``INFO`` | ``WARNING`` | ``ERROR``.
        job_id:
            Pipeline job identifier for correlation.
        agent:
            Name of the agent emitting this event.
        **extra:
            Additional key-value pairs merged into the log record.
        """
        payload = {"level": level, "message": message,
                   "job_id": job_id, "agent": agent, **extra}
        self._write("app", payload)
        # Mirror to Python stdlib logger for stderr output.
        log_fn = getattr(_py_log, level.lower(), _py_log.info)
        log_fn(message)

    # ── agent_trace.log ────────────────────────────────────────────────

    def log_agent_start(
        self, agent_name: str, job_id: str, input_summary: dict
    ) -> None:
        """
        Emit an ``agent_start`` event to ``agent_trace.log`` and ``audit.log``.

        Called automatically by :meth:`agent_span` — do not call directly.
        """
        event = {"event": "agent_start", "agent": agent_name,
                 "job_id": job_id, "input": input_summary}
        self._write("agent_trace", event)
        self._write("audit", {"event": "agent_start",
                              "agent": agent_name, "job_id": job_id})

    def log_agent_end(self, result: AgentResult) -> None:
        """
        Emit an ``agent_end`` event to ``agent_trace.log`` and ``audit.log``.

        Called automatically by :meth:`agent_span` — do not call directly.
        """
        event = {
            "event":       "agent_end",
            "agent":       result.agent_name,
            "job_id":      result.job_id,
            "status":      result.status.value,
            "duration_ms": result.duration_ms,
            "errors":      result.errors,
        }
        self._write("agent_trace", event)
        self._write("audit", {"event": "agent_end",
                              "agent": result.agent_name,
                              "job_id": result.job_id,
                              "status": result.status.value})

    # ── llm_calls.log ──────────────────────────────────────────────────

    def log_llm_call(self, call: LLMCall) -> None:
        """
        Write a :class:`~core.models.LLMCall` record to ``llm_calls.log``.

        Also appends a compact summary to ``app.log`` at DEBUG level.

        Parameters
        ----------
        call:
            Populated ``LLMCall`` dataclass from the LLM gateway.
        """
        self._write("llm_calls", call.to_dict())
        # Compact summary in app.log for quick scanning.
        self._write("app", {
            "level":       "DEBUG",
            "event":       "llm_call",
            "provider":    call.provider,
            "model":       call.model,
            "agent":       call.agent_name,
            "tokens_in":   call.input_tokens,
            "tokens_out":  call.output_tokens,
            "duration_ms": call.duration_ms,
            "success":     call.success,
        })

    # ── errors.log ─────────────────────────────────────────────────────

    def log_error(
        self,
        message: str,
        exc:     Optional[Exception] = None,
        job_id:  str = "",
        agent:   str = "",
    ) -> None:
        """
        Write an error event to ``errors.log`` and ``app.log``.

        Parameters
        ----------
        message:
            Short description of what went wrong.
        exc:
            Optional exception instance; triggers full traceback storage.
        job_id:
            Pipeline job identifier for correlation.
        agent:
            Name of the agent where the error occurred.
        """
        payload: dict = {
            "level":   "ERROR",
            "message": message,
            "job_id":  job_id,
            "agent":   agent,
        }
        if exc:
            # Store exception class and full formatted traceback.
            payload["exception"] = type(exc).__name__
            payload["traceback"] = traceback.format_exc()
        self._write("errors", payload)
        self._write("app", {"level": "ERROR", "message": message,
                            "job_id": job_id, "agent": agent})
        _py_log.error(message, exc_info=exc)

    # ── Agent output writer ────────────────────────────────────────────

    def write_agent_output(
        self, result: AgentResult, ctx: PipelineContext
    ) -> Path:
        """
        Write a full ``AgentResult`` to ``output/<run_id>/<agent_name>.json``.

        Parameters
        ----------
        result:
            Completed ``AgentResult`` to persist.
        ctx:
            Pipeline context (provides ``run_id`` for directory naming).

        Returns
        -------
        Path
            Absolute path to the written JSON file.
        """
        job_dir = self.output_dir / ctx.run_id
        job_dir.mkdir(parents=True, exist_ok=True)

        path = job_dir / f"{result.agent_name}.json"
        path.write_text(
            json.dumps(result.to_dict(), indent=2, default=str),
            encoding="utf-8",
        )
        self._write("app", {
            "level": "INFO",
            "event": "agent_output_written",
            "agent": result.agent_name,
            "path":  str(path),
            "job_id": result.job_id,
        })
        return path

    def write_pipeline_summary(self, ctx: PipelineContext) -> Path:
        """
        Write a full pipeline summary to ``output/<run_id>/pipeline_summary.json``.

        Called by the Orchestrator after all agents complete (success or failure).

        Parameters
        ----------
        ctx:
            Completed pipeline context.

        Returns
        -------
        Path
            Absolute path to the written summary file.
        """
        job_dir = self.output_dir / ctx.run_id
        job_dir.mkdir(parents=True, exist_ok=True)

        summary = {
            "run_id":         ctx.run_id,
            "job_id":         ctx.job_id,
            "file_type":      ctx.file_type.value,
            "input_dir":      ctx.input_dir,
            "files":          ctx.file_paths,
            "started_at":     ctx.started_at,
            "completed_at":   _utcnow(),
            "agent_results":  [r.to_dict() for r in ctx.agent_results],
            "total_patterns": len(ctx.enriched_patterns),
            "errors":         ctx.errors,
        }
        path = job_dir / "pipeline_summary.json"
        path.write_text(
            json.dumps(summary, indent=2, default=str), encoding="utf-8"
        )
        self._write("audit", {"event": "pipeline_complete",
                              "run_id": ctx.run_id,
                              "patterns": len(ctx.enriched_patterns),
                              "errors": len(ctx.errors)})
        return path

    # ── agent_span context manager ─────────────────────────────────────

    @contextmanager
    def agent_span(
        self,
        ctx:         PipelineContext,
        agent_name:  str,
        input_summary: Optional[dict] = None,
    ) -> Generator["_AgentSpan", None, None]:
        """
        Context manager that wraps a single agent execution.

        Emits ``agent_start`` / ``agent_end`` trace events, captures timing,
        serialises the result, and appends it to ``ctx.agent_results``.

        Parameters
        ----------
        ctx:
            Active pipeline context.
        agent_name:
            Name of the agent (used as the output JSON filename).
        input_summary:
            Optional dict summarising inputs for the trace log.

        Yields
        ------
        _AgentSpan
            Mutable span object; set ``span.output`` and ``span.metadata``
            inside the ``with`` block.

        Raises
        ------
        Exception
            Re-raises any exception from the agent body after recording it.

        Example
        -------
        ::

            with obs.agent_span(ctx, "MyAgent") as span:
                result = do_work()
                span.output["data"] = result
        """
        span = _AgentSpan(agent_name=agent_name, job_id=ctx.job_id)
        self.log_agent_start(agent_name, ctx.job_id, input_summary or {})
        try:
            yield span
            span.status = AgentStatus.SUCCESS
        except Exception as exc:
            span.status = AgentStatus.FAILED
            span.errors.append(str(exc))
            self.log_error(
                f"{agent_name} failed: {exc}",
                exc=exc, job_id=ctx.job_id, agent=agent_name,
            )
            raise
        finally:
            result = span.to_agent_result()
            self.log_agent_end(result)
            self.write_agent_output(result, ctx)
            ctx.agent_results.append(result)
            if result.status == AgentStatus.FAILED:
                ctx.errors.append(f"{agent_name}: {span.errors}")

    # ── Prompt utilities ───────────────────────────────────────────────

    @staticmethod
    def hash_prompt(prompt: str) -> str:
        """Return a 16-char SHA-256 hex digest of *prompt* for audit logging."""
        return hashlib.sha256(prompt.encode()).hexdigest()[:16]

    def prompt_preview(self, prompt: str) -> str:
        """
        Return the first 250 chars of *prompt* if previewing is enabled.

        When ``log_prompt_preview=False`` (production default), returns a
        placeholder string so no source code leaks into log files.
        """
        if self.log_prompt_preview:
            return prompt[:250]
        return "(preview disabled — set LOG_PROMPT_PREVIEW=true)"

    # ── Lifecycle ──────────────────────────────────────────────────────

    def close(self) -> None:
        """Flush and close all log file handles. Call on application shutdown."""
        for handle in self._handles.values():
            try:
                handle.close()  # type: ignore[union-attr]
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Internal span helper
# ---------------------------------------------------------------------------

class _AgentSpan:
    """
    Mutable span object yielded by :meth:`ObservabilityManager.agent_span`.

    Agents write to ``span.output`` and ``span.metadata`` inside the
    ``with`` block; the context manager converts it to an immutable
    ``AgentResult`` on exit.
    """

    def __init__(self, agent_name: str, job_id: str) -> None:
        self.agent_name  = agent_name
        self.job_id      = job_id
        self.status      = AgentStatus.RUNNING
        self._t0         = time.monotonic()  # monotonic clock for accurate duration
        self._started_at = _utcnow()
        self.output:   dict      = {}
        self.errors:   list[str] = []
        self.metadata: dict      = {}

    def to_agent_result(self) -> AgentResult:
        """Convert the span to an immutable :class:`~core.models.AgentResult`."""
        elapsed_ms = int((time.monotonic() - self._t0) * 1000)
        return AgentResult(
            agent_name   = self.agent_name,
            job_id       = self.job_id,
            status       = self.status,
            started_at   = self._started_at,
            completed_at = _utcnow(),
            duration_ms  = elapsed_ms,
            output       = self.output,
            errors       = self.errors,
            metadata     = self.metadata,
        )

"""
agents/base.py
==============
Abstract base class shared by all pipeline agents.

Every agent in the ETL Modernization Analyzer inherits from ``BaseAgent``.
This enforces a consistent contract:

* Agents implement **only** :meth:`_execute` — all observability wiring,
  retry logic, and JSON output serialisation is handled by :meth:`run`.
* LLM calls go through the shared :class:`~llm.gateway.LLMGateway` so
  every call is logged, timed, and attributed to the correct agent.
* Input summaries for the trace log are provided via :meth:`_input_summary`.

Thread safety
-------------
``BaseAgent`` instances are **not** thread-safe.  The Orchestrator runs one
agent at a time in sequence.  If parallel execution is added in future, each
agent should be instantiated fresh per thread.
"""
from __future__ import annotations

import json
import logging
import re
from abc import ABC, abstractmethod
from typing import Any

from core.models import PipelineContext
from llm.gateway import LLMGateway
from observability.logger import ObservabilityManager

logger = logging.getLogger(__name__)


class BaseAgent(ABC):
    """
    Abstract base class for all ETL Modernization pipeline agents.

    Subclasses must:

    1. Set the class-level ``name`` attribute to a unique agent name.
    2. Implement :meth:`_execute`, which receives the pipeline context and
       returns a dictionary stored in ``span.output``.

    Parameters
    ----------
    gw:
        Shared LLM gateway — used by agents that make LLM calls.
    obs:
        Shared observability manager — receives all log events and
        agent output JSON writes.
    """

    #: Unique agent name — used as the output JSON filename.
    name: str = "BaseAgent"

    def __init__(self, gw: LLMGateway, obs: ObservabilityManager) -> None:
        self.gw  = gw
        self.obs = obs

    # ── Public entry point ────────────────────────────────────────────

    def run(self, ctx: PipelineContext) -> PipelineContext:
        """
        Execute this agent and return the updated pipeline context.

        This method is called by the :class:`~agents.orchestrator.Orchestrator`.
        It:

        1. Emits ``agent_start`` to ``agent_trace.log``.
        2. Calls :meth:`_execute` inside an ``agent_span`` context manager.
        3. Stores the return value in ``span.output``.
        4. Serialises the completed ``AgentResult`` to JSON.
        5. Emits ``agent_end`` to ``agent_trace.log``.

        Parameters
        ----------
        ctx:
            Shared mutable pipeline context.

        Returns
        -------
        PipelineContext
            The same *ctx* object with agent output appended.
        """
        self.obs.log_app(
            f"Starting {self.name}", level="INFO",
            job_id=ctx.job_id, agent=self.name,
        )
        with self.obs.agent_span(ctx, self.name, self._input_summary(ctx)) as span:
            output = self._execute(ctx)
            span.output   = output
            # Record LLM provider / model used (if any) in metadata
            span.metadata = {
                "provider": self.gw.cfg.provider,
                "model":    self.gw._model_name(),
            }
        return ctx

    # ── Abstract interface ────────────────────────────────────────────

    @abstractmethod
    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Agent business logic.

        Subclasses implement this method.  It should:

        * Read data from *ctx* (e.g. ``ctx.parsed_jobs``).
        * Write results back to *ctx* (e.g. ``ctx.classified_patterns``).
        * Return a summary ``dict`` that will be stored in the agent JSON
          output file as ``output``.

        Parameters
        ----------
        ctx:
            Shared mutable pipeline context.

        Returns
        -------
        dict
            Summary of agent outputs for the JSON result file.
        """

    def _input_summary(self, ctx: PipelineContext) -> dict:
        """
        Return a small dictionary summarising the agent's inputs.

        Used by the trace log to record what the agent received.
        Override in subclasses to provide meaningful summaries.

        Parameters
        ----------
        ctx:
            Shared mutable pipeline context.

        Returns
        -------
        dict
            Small dict with key input metrics.
        """
        return {"job_id": ctx.job_id, "file_type": ctx.file_type.value}

    # ── LLM helpers ───────────────────────────────────────────────────

    def _llm(self, system: str, user: str, ctx: PipelineContext) -> str:
        """
        Call the LLM gateway and return the response text.

        Logs the call via :meth:`~observability.logger.ObservabilityManager.log_llm_call`.

        Parameters
        ----------
        system:
            System prompt (defines LLM role and output format).
        user:
            User-turn prompt (job-specific content).
        ctx:
            Pipeline context (provides ``job_id`` for attribution).

        Returns
        -------
        str
            Raw LLM response text.
        """
        resp = self.gw.complete(
            system=system, user=user,
            job_id=ctx.job_id, agent_name=self.name,
        )
        return resp.text

    def _llm_json(self, system: str, user: str, ctx: PipelineContext) -> Any:
        """
        Call the LLM gateway and parse the response as JSON.

        Strips Markdown code fences before parsing.  If JSON parsing fails,
        attempts to extract the first JSON array or object from the response.

        Parameters
        ----------
        system:
            System prompt.
        user:
            User-turn prompt.
        ctx:
            Pipeline context.

        Returns
        -------
        Any
            Parsed JSON (list or dict).

        Raises
        ------
        json.JSONDecodeError
            If the response contains no valid JSON.
        """
        raw = self._llm(system, user, ctx)
        return self._parse_json(raw)

    @staticmethod
    def _parse_json(raw: str) -> Any:
        """
        Parse JSON from *raw*, stripping Markdown code fences first.

        Parameters
        ----------
        raw:
            Raw string that may contain a JSON array/object, optionally
            wrapped in triple-backtick Markdown fences.

        Returns
        -------
        Any
            Parsed Python object.

        Raises
        ------
        json.JSONDecodeError
            If no valid JSON can be extracted.
        """
        # Remove ```json ... ``` wrappers that some LLMs add
        cleaned = re.sub(r"^```(?:json)?\s*", "", raw.strip(), flags=re.MULTILINE)
        cleaned = re.sub(r"\s*```$",           "", cleaned.strip(), flags=re.MULTILINE)
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            # Fallback: find the first JSON array or object in the response
            match = re.search(r"[\[{].*[\]}]", cleaned, re.DOTALL)
            if match:
                return json.loads(match.group(0))
            raise

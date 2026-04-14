"""
agents/classifier_agent.py
==========================
PatternClassifierAgent — uses the LLM to detect design patterns in parsed jobs.

Each ``ParsedJob`` in ``ctx.parsed_jobs`` is classified in a separate LLM call.
The agent uses the ``llm_context`` field produced by the parser (pre-computed
structural metrics) rather than raw source, which:

* Reduces token usage by ~80–95% vs sending raw DSX/XML.
* Improves accuracy because the LLM receives precise metrics (join count,
  expression depth, stage types) rather than raw XML noise.
* Makes the prompt deterministic and reproducible for the same source file.

Output schema
-------------
Each pattern object conforms to the schema defined in
:mod:`prompts.templates` (``PATTERN_CLASSIFIER_SYSTEM``).
"""
from __future__ import annotations

import logging

from agents.base import BaseAgent
from core.models import PipelineContext
from prompts.templates import PATTERN_CLASSIFIER_SYSTEM, build_classifier_prompt

logger = logging.getLogger(__name__)

#: Prompt version — bump when the system prompt changes significantly.
PROMPT_VERSION = "3.1.0"


class PatternClassifierAgent(BaseAgent):
    """
    LLM-powered design pattern classification agent.

    Classifies each ``ParsedJob`` individually so failures in one job
    do not block classification of others.
    """

    name = "PatternClassifierAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Classify patterns in all parsed jobs and write to ``ctx.classified_patterns``.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.parsed_jobs``;
            writes ``ctx.classified_patterns``.

        Returns
        -------
        dict
            ``total_patterns`` and per-job pattern counts.
        """
        all_patterns: list[dict] = []

        for job in ctx.parsed_jobs:
            try:
                # Build the user-turn prompt from the parser's pre-computed context
                user_prompt = build_classifier_prompt(
                    llm_context=job.llm_context,
                    raw_excerpt=job.raw_excerpt,
                )

                # Call LLM and parse JSON response
                patterns = self._llm_json(PATTERN_CLASSIFIER_SYSTEM, user_prompt, ctx)

                if not isinstance(patterns, list):
                    patterns = []

                # Stamp each pattern with provenance metadata
                for p in patterns:
                    p["_job_name"]       = job.job_name
                    p["_file_path"]      = job.file_path
                    p["_source_tech"]    = job.source_tech
                    p["_provider"]       = self.gw.cfg.provider
                    p["_model"]          = self.gw._model_name()
                    p["_prompt_version"] = PROMPT_VERSION

                all_patterns.extend(patterns)
                self.obs.log_app(
                    f"  {job.job_name}: {len(patterns)} pattern(s) classified",
                    level="INFO", job_id=ctx.job_id, agent=self.name,
                )

            except Exception as exc:
                # Non-fatal: log and continue
                self.obs.log_error(
                    f"Classification failed for {job.job_name}: {exc}",
                    exc=exc, job_id=ctx.job_id, agent=self.name,
                )

        ctx.classified_patterns = all_patterns
        return {
            "total_patterns": len(all_patterns),
            "by_job": {
                j.job_name: sum(
                    1 for p in all_patterns if p.get("_job_name") == j.job_name
                )
                for j in ctx.parsed_jobs
            },
        }

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"jobs": len(ctx.parsed_jobs)}

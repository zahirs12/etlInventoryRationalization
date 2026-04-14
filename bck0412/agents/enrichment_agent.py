"""
agents/enrichment_agent.py
==========================
EnrichmentAgent — adds effort estimates, PySpark skeletons, and regulatory flags.

The agent calls the LLM in **batches** of ``BATCH_SIZE`` patterns per request
to reduce the number of API calls while staying within context-window limits.

Fields added per pattern
------------------------
``migration_priority``
    ``Critical`` | ``High`` | ``Medium`` | ``Low`` — based on complexity tier
    and pattern confidence score.
``migration_effort_days``
    Estimated person-days to migrate this pattern.  +20% if ``has_custom_code``.
``reuse_potential``
    ``High`` | ``Medium`` | ``Low`` — likelihood this pattern becomes a shared
    PySpark template.
``pyspark_skeleton``
    15–30 line syntactically plausible PySpark code sketch.
``databricks_features``
    List of specific Databricks features to leverage.
``testing_approach``
    Recommended validation strategy.
``regulatory_flags``
    List of regulatory concerns (PII, GDPR, BCBS 239, etc.).
"""
from __future__ import annotations

import json
import logging

from agents.base import BaseAgent
from core.models import PipelineContext
from prompts.templates import ENRICHMENT_SYSTEM, build_enrichment_prompt

logger = logging.getLogger(__name__)

#: Number of patterns sent to the LLM per API call.
BATCH_SIZE = 10


class EnrichmentAgent(BaseAgent):
    """
    Adds effort estimates, PySpark skeletons, and regulatory flags to
    classified patterns via LLM enrichment.

    Processes patterns in batches to balance API call count vs token usage.
    Falls back to original patterns on batch failure (non-fatal).
    """

    name = "EnrichmentAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Enrich all classified patterns and write to ``ctx.enriched_patterns``.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.classified_patterns``;
            writes ``ctx.enriched_patterns``.

        Returns
        -------
        dict
            ``enriched_count``, ``total_effort_days``, ``critical_count``.
        """
        patterns = ctx.classified_patterns
        enriched: list[dict] = []

        # Split into batches to avoid hitting context-window limits
        batches = [
            patterns[i : i + BATCH_SIZE]
            for i in range(0, len(patterns), BATCH_SIZE)
        ]

        for i, batch in enumerate(batches, 1):
            try:
                user_prompt = build_enrichment_prompt(
                    json.dumps(batch, indent=2, default=str)
                )
                result = self._llm_json(ENRICHMENT_SYSTEM, user_prompt, ctx)

                if isinstance(result, list) and len(result) == len(batch):
                    enriched.extend(result)
                    self.obs.log_app(
                        f"  Batch {i}/{len(batches)}: {len(batch)} patterns enriched",
                        level="INFO", job_id=ctx.job_id, agent=self.name,
                    )
                else:
                    # Length mismatch — fall back to originals for this batch
                    self.obs.log_app(
                        f"  Batch {i}/{len(batches)}: length mismatch, using originals",
                        level="WARNING", job_id=ctx.job_id, agent=self.name,
                    )
                    enriched.extend(batch)

            except Exception as exc:
                # Non-fatal: keep original patterns for this batch
                self.obs.log_error(
                    f"Enrichment batch {i} failed: {exc}",
                    exc=exc, job_id=ctx.job_id, agent=self.name,
                )
                enriched.extend(batch)

        ctx.enriched_patterns = enriched

        total_effort = sum(
            p.get("migration_effort_days", 0) for p in enriched
            if isinstance(p.get("migration_effort_days"), int)
        )
        critical_count = sum(
            1 for p in enriched if p.get("migration_priority") == "Critical"
        )

        return {
            "enriched_count": len(enriched),
            "total_effort_days": total_effort,
            "critical_count": critical_count,
        }

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"patterns": len(ctx.classified_patterns)}

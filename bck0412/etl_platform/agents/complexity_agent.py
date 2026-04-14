"""
agents/complexity_agent.py
==========================
ComplexityScorerAgent — deterministic 4-tier complexity scoring.

This agent makes **no LLM calls**.  Scoring is entirely rule-based using the
:class:`~models.complexity.ComplexityScoringEngine`, which implements the
4-tier framework from the project's architecture document:

+----------+-------+---------------------------------------------------+
| Tier     | Steps | Criteria                                          |
+==========+=======+===================================================+
| Simple   | 3–4   | Basic field mapping, 1 source/target, no custom   |
+----------+-------+---------------------------------------------------+
| Medium   | 5–10  | Derivations, simple joins/lookups, basic scripts  |
+----------+-------+---------------------------------------------------+
| Complex  | 11–20 | CDC/SCD, stored procs, external calls             |
+----------+-------+---------------------------------------------------+
| V.Complex| 21–50 | Streaming, stateful, enterprise frameworks        |
+----------+-------+---------------------------------------------------+

The agent also stamps each classified pattern in ``ctx.classified_patterns``
with its job's complexity tier so downstream agents can prioritise patterns
from the most complex jobs.
"""
from __future__ import annotations

import logging

from agents.base import BaseAgent
from core.models import PipelineContext
from models.complexity import ComplexitySignals, ComplexityScoringEngine

logger = logging.getLogger(__name__)


class ComplexityScorerAgent(BaseAgent):
    """
    Deterministic 4-tier complexity scorer.  No LLM calls.

    Uses :class:`~models.complexity.ComplexityScoringEngine` to score each
    parsed job across 9 measurable dimensions.
    """

    name = "ComplexityScorerAgent"

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # Single engine instance — thread-safe (stateless scoring logic)
        self._engine = ComplexityScoringEngine()

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Score all parsed jobs and write to ``ctx.complexity_results``.

        Also stamps every classified pattern with its job's complexity tier
        so the EnrichmentAgent can use tier in effort estimation.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.parsed_jobs`` and
            ``ctx.classified_patterns``; writes ``ctx.complexity_results``.

        Returns
        -------
        dict
            ``scored_jobs`` count and tier distribution.
        """
        results: dict[str, dict] = {}

        for job in ctx.parsed_jobs:
            # Build ComplexitySignals from the ParsedJob's boolean flags and counts
            signals = self._signals_from_job(job)
            result  = self._engine.score(signals)
            results[job.job_name] = result.to_dict()

            self.obs.log_app(
                f"  {job.job_name}: {result.tier.value} "
                f"(score={result.score}, confidence={result.confidence}%)",
                level="INFO", job_id=ctx.job_id, agent=self.name,
            )

        ctx.complexity_results = results

        # Stamp classified patterns with their job's complexity tier
        for pattern in ctx.classified_patterns:
            jn = pattern.get("_job_name", "")
            if jn in results:
                cr = results[jn]
                pattern["_complexity_tier"]    = cr["tier"]
                pattern["_complexity_numeric"] = cr["tier_numeric"]
                pattern["_complexity_score"]   = cr["score"]

        # Build tier distribution for the summary output
        distribution = {
            tier: sum(1 for r in results.values() if r.get("tier") == tier)
            for tier in ["Simple", "Medium", "Complex", "Very Complex"]
        }

        return {
            "scored_jobs":  len(results),
            "distribution": distribution,
        }

    @staticmethod
    def _signals_from_job(job) -> ComplexitySignals:
        """
        Convert a ``ParsedJob`` into a ``ComplexitySignals`` object.

        Maps the boolean flags and numeric counts from the parser directly
        onto the nine scoring dimensions understood by
        :class:`~models.complexity.ComplexityScoringEngine`.

        Parameters
        ----------
        job:
            ``ParsedJob`` produced by one of the ETL parsers.

        Returns
        -------
        ComplexitySignals
            Populated signals ready for the scoring engine.
        """
        return ComplexitySignals(
            # Dimension 1: processing steps
            num_transformation_steps = job.component_count,
            num_processing_steps     = job.component_count,
            # Dimension 2: source/target objects
            num_source_objects       = max(1, len(job.source_objects)),
            num_target_objects       = max(1, len(job.target_objects)),
            # Dimension 3: join complexity
            num_joins                = sum(
                1 for ex in job.expressions if "JOIN" in ex.upper()
            ),
            # Dimension 4: file formats
            has_ebcdic_sources       = "EBCDIC" in " ".join(job.tech_notes).upper(),
            # Dimension 5: transformation logic
            has_derivations_calculations = job.has_custom_code,
            has_conditional_routing  = job.has_conditional,
            has_aggregations         = job.has_aggregation,
            has_stored_proc_calls    = any(
                "stored" in n.lower() or "proc" in n.lower()
                for n in job.tech_notes
            ),
            has_external_service_calls = job.has_external_calls,
            # Dimension 6: reuse / frameworks
            has_shared_job_components  = job.component_count > 10
                                         and job.has_custom_code,
            # Dimension 7: external calls
            has_external_procedures  = job.has_external_calls,
            has_external_scripts     = any(
                "script" in n.lower() or "run_program" in n.lower()
                for n in job.tech_notes
            ),
            has_external_services    = job.has_external_calls,
            # Dimension 8: performance / SLA
            has_performance_sla_requirements = job.has_streaming
                                               or job.component_count > 10,
            # Dimension 9: orchestration scripts
            has_pre_post_job_scripts = len(job.parameters) > 3,
            has_business_logic_scripts = job.has_cdc or job.has_scd,
            has_complex_orchestration  = job.has_cdc and job.has_custom_code,
            # CDC / SCD / streaming bonus flags
            has_cdc       = job.has_cdc,
            has_scd       = job.has_scd,
            has_streaming = job.has_streaming,
            has_custom_code = job.has_custom_code,
            has_sequences = job.component_count > 10,
        )

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"jobs": len(ctx.parsed_jobs)}

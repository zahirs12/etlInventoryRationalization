"""
agents/orchestrator.py
======================
Pipeline Orchestrator — wires all agents in sequence with retry and back-off.

Pipeline order
--------------
::

    IngestorAgent        → discovers ETL source files (no LLM)
    AnalyzerAgent        → deterministic parsing via ParserRegistry (no LLM)
    PatternClassifierAgent → LLM pattern detection
    ComplexityScorerAgent  → deterministic 4-tier scoring (no LLM)
    EnrichmentAgent        → LLM effort/priority/skeleton enrichment
    ReportAgent            → writes all output artefacts (1 LLM call: plan)

Retry policy
------------
Each agent is retried up to ``settings.agent.max_retries`` times on failure.
The delay between retries uses **exponential back-off**: ``2^attempt`` seconds.

A non-retryable ``FileNotFoundError`` or ``ValueError`` from ``IngestorAgent``
aborts the pipeline immediately without retrying.

State
-----
The :class:`~core.models.PipelineContext` is the sole state object.  Every
agent modifies it in place.  The Orchestrator serialises it to
``output/<run_id>/pipeline_summary.json`` on completion (success or failure).
"""
from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Optional

from pathlib import Path

from agents.base import BaseAgent
from agents.ingestor_agent        import IngestorAgent
from agents.analyzer_agent        import AnalyzerAgent
from agents.classifier_agent      import PatternClassifierAgent
from agents.complexity_agent      import ComplexityScorerAgent
from agents.rationalization_agent import RationalizationAgent
from agents.enrichment_agent      import EnrichmentAgent
from agents.report_agent          import ReportAgent
from core.models import FileType, PipelineContext
from core.settings import Settings
from llm.gateway import LLMGateway
from models.repository import AnalysisRepository
from observability.logger import ObservabilityManager

logger = logging.getLogger(__name__)

#: Errors from IngestorAgent that should abort immediately (no retry).
_ABORT_ERRORS = (FileNotFoundError, ValueError)


class Orchestrator:
    """
    Coordinates the ETL Modernization Analyzer pipeline.

    Parameters
    ----------
    settings:
        Platform configuration (retries, timeout, output paths).
    gw:
        Shared LLM gateway passed to every agent.
    obs:
        Shared observability manager passed to every agent.

    Example
    -------
    ::

        from core.settings import Settings
        from llm.gateway import LLMGateway
        from observability.logger import ObservabilityManager
        from agents.orchestrator import Orchestrator

        settings = Settings.load()
        obs      = ObservabilityManager(settings.log.log_dir)
        gw       = LLMGateway(settings.llm, obs)
        orch     = Orchestrator(settings, gw, obs)

        ctx = orch.run(input_dir="./exports", file_type="DataStage")
    """

    def __init__(
        self,
        settings: Settings,
        gw:       LLMGateway,
        obs:      ObservabilityManager,
    ) -> None:
        self.settings = settings
        self.gw       = gw
        self.obs      = obs

        # Initialise the SQLite repository.
        # Creates the DB file and schema on first run; idempotent thereafter.
        db_file = Path(settings.db_path)
        db_file.parent.mkdir(parents=True, exist_ok=True)
        self.repo = AnalysisRepository(db_file)
        self.obs.log_app(
            f"Database ready: {db_file}",
            level="INFO",
        )

        # Build the ordered agent list once.
        # Each agent receives the same shared gw and obs instances.
        self._agents: list[BaseAgent] = [
            IngestorAgent          (gw, obs),   # Phase 1: file discovery
            AnalyzerAgent          (gw, obs),   # Phase 2: deterministic parsing
            PatternClassifierAgent (gw, obs),   # Phase 3: LLM pattern detection
            ComplexityScorerAgent  (gw, obs),   # Phase 4: deterministic complexity scoring
            RationalizationAgent   (gw, obs),   # Phase 5: duplicate/redundant/obsolete detection
            EnrichmentAgent        (gw, obs),   # Phase 6: LLM effort/priority enrichment
            ReportAgent            (gw, obs),   # Phase 7: all output artefacts
        ]

    # ── Public API ────────────────────────────────────────────────────

    def run(
        self,
        input_dir:  str,
        file_type:  str = "DataStage",
        output_dir: Optional[str] = None,
    ) -> PipelineContext:
        """
        Execute the full pipeline and return the completed context.

        Parameters
        ----------
        input_dir:
            Directory containing ETL source files.
        file_type:
            Source technology: ``DataStage`` | ``AbInitio`` |
            ``ApacheBeam`` | ``ApacheAirflow``.
        output_dir:
            Output root directory.  Defaults to ``settings.output_dir``.

        Returns
        -------
        PipelineContext
            Completed context with all agent results populated.
            Check ``ctx.errors`` for non-fatal errors.
        """
        ctx = PipelineContext(
            file_type  = FileType(file_type),
            input_dir  = input_dir,
            output_dir = output_dir or self.settings.output_dir,
        )

        self.obs.log_app(
            f"Pipeline started | run={ctx.run_id} | type={file_type} | dir={input_dir}",
            level="INFO", job_id=ctx.job_id,
        )
        self.obs.log_app(
            f"LLM: {self.settings.llm.provider} / {self.gw._model_name()}",
            level="INFO", job_id=ctx.job_id,
        )

        # Persist run record to SQLite immediately so it survives crashes
        self.repo.create_run(
            run_id       = ctx.run_id,
            source_tech  = file_type,
            source_dir   = input_dir,
            output_dir   = output_dir or self.settings.output_dir,
        )

        t0 = time.monotonic()

        for agent in self._agents:
            success = self._run_with_retry(agent, ctx)
            if not success:
                # Log the abort and write whatever partial state we have
                self.obs.log_app(
                    f"Pipeline aborted at {agent.name} — see errors.log",
                    level="ERROR", job_id=ctx.job_id,
                )
                break

        elapsed_ms = int((time.monotonic() - t0) * 1000)

        # Always write the pipeline summary (even on partial failure)
        summary_path = self.obs.write_pipeline_summary(ctx)

        # Persist all parsed jobs and patterns to SQLite
        self._persist_to_db(ctx)

        self.obs.log_app(
            f"Pipeline complete | run={ctx.run_id} | "
            f"patterns={len(ctx.enriched_patterns)} | "
            f"errors={len(ctx.errors)} | {elapsed_ms}ms",
            level="INFO", job_id=ctx.job_id,
        )

        return ctx

    # ── Database persistence ───────────────────────────────────────────

    def _persist_to_db(self, ctx: PipelineContext) -> None:
        """
        Write all pipeline results to SQLite for persistent reporting.

        Called after every pipeline run (success or partial failure).
        Non-fatal — any DB error is logged and swallowed so it never
        kills a pipeline that otherwise succeeded.
        """
        try:
            # Save each parsed job
            for job in ctx.parsed_jobs:
                job_id = self.repo.upsert_job(ctx.run_id, job)

                # Save complexity result if available
                cr = ctx.complexity_results.get(job.job_name)
                if cr:
                    self.repo.upsert_complexity(job_id, ctx.run_id, cr)

            # Save enriched patterns (grouped by job)
            if ctx.enriched_patterns:
                # Group patterns by job so we can pass the correct job_id
                from collections import defaultdict as _dd
                patterns_by_job: dict = _dd(list)
                for p in ctx.enriched_patterns:
                    patterns_by_job[p.get("_job_name", "unknown")].append(p)
                for job_name, pats in patterns_by_job.items():
                    import hashlib as _hl
                    jid = _hl.md5(f"{ctx.run_id}:{job_name}".encode()).hexdigest()
                    self.repo.upsert_patterns(jid, ctx.run_id, pats)

            # Save rationalization findings if available
            rat_results = ctx.rationalization_results
            if rat_results and rat_results.get("findings"):
                self.repo.upsert_rationalization(ctx.run_id, rat_results["findings"])

            # Mark run as complete
            status = "DONE" if not ctx.errors else "DONE_WITH_ERRORS"
            self.repo.complete_run(ctx.run_id, status=status)

            self.obs.log_app(
                f"DB: {len(ctx.parsed_jobs)} jobs, "
                f"{len(ctx.enriched_patterns)} patterns saved to SQLite",
                level="INFO", job_id=ctx.job_id,
            )
        except Exception as exc:
            self.obs.log_error(
                f"Database persistence failed for run {ctx.run_id}: {exc}",
                exc=exc, job_id=ctx.job_id,
            )

    # ── Retry logic ───────────────────────────────────────────────────

    def _run_with_retry(self, agent: BaseAgent, ctx: PipelineContext) -> bool:
        """
        Run *agent* with exponential back-off retry.

        Parameters
        ----------
        agent:
            Agent to execute.
        ctx:
            Shared pipeline context.

        Returns
        -------
        bool
            ``True`` if the agent succeeded within the retry budget.
            ``False`` if all retries were exhausted.
        """
        max_retries = self.settings.agent.max_retries

        for attempt in range(1, max_retries + 1):
            try:
                agent.run(ctx)
                return True

            except _ABORT_ERRORS as exc:
                # Configuration errors — retrying won't help, abort immediately.
                self.obs.log_error(
                    f"{agent.name} aborted (non-retryable): {exc}",
                    exc=exc, job_id=ctx.job_id, agent=agent.name,
                )
                ctx.errors.append(f"{agent.name}: {exc}")
                return False

            except Exception as exc:
                self.obs.log_error(
                    f"{agent.name} attempt {attempt}/{max_retries} failed: {exc}",
                    exc=exc, job_id=ctx.job_id, agent=agent.name,
                )
                if attempt == max_retries:
                    ctx.errors.append(
                        f"{agent.name} failed after {max_retries} attempts: {exc}"
                    )
                    return False

                # Exponential back-off: 2s, 4s, 8s, …
                delay = 2 ** attempt
                logger.info("Retrying %s in %ds…", agent.name, delay)
                time.sleep(delay)

        return False

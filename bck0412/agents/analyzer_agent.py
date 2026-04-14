"""
agents/analyzer_agent.py
=========================
AnalyzerAgent — dispatches each source file to the correct deterministic parser.

Responsibilities
----------------
* Instantiate the :class:`~parsers.base_parser.ParserRegistry` with all four
  built-in parsers (DataStage, AbInitio, Beam, Airflow).
* For each path in ``ctx.file_paths``, call ``registry.parse(path, file_type)``.
* Collect ``ParsedJob`` objects and write them to ``ctx.parsed_jobs``.
* Write a native inventory JSON alongside the agent output.

This agent makes **no LLM calls**.  It is the boundary between raw file I/O
and the AI-powered classification stages.

Parser dispatch logic
---------------------
* ``.dsx``, ``.xml`` → DataStageParser
* ``.mp``, ``.phase``, ``.xfr``, ``.plan`` → AbInitioParser
* ``.dag`` → AirflowParser
* ``.py`` → content-detected (Beam imports → BeamParser; Airflow imports → AirflowParser)
* ``.sql`` → generic SQL handler inside DataStageParser
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

from agents.base import BaseAgent
from core.models import ParsedJob, PipelineContext
from parsers.base_parser import ParserRegistry

logger = logging.getLogger(__name__)


class AnalyzerAgent(BaseAgent):
    """
    Dispatches source files to deterministic ETL parsers.

    Makes no LLM calls — all parsing is deterministic and rule-based.
    """

    name = "AnalyzerAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Parse all discovered source files and populate ``ctx.parsed_jobs``.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.file_paths`` and ``ctx.file_type``;
            writes ``ctx.parsed_jobs``.

        Returns
        -------
        dict
            ``analyzed_count``, summary list of parsed jobs.
        """
        # Build the registry once per pipeline run
        registry = ParserRegistry.default()
        parsed:   list[ParsedJob] = []

        for fp in ctx.file_paths:
            path = Path(fp)
            try:
                job = registry.parse(path, ctx.file_type)
                if job is not None:
                    parsed.append(job)
                    self.obs.log_app(
                        f"  Parsed: {job.job_name} "
                        f"({job.source_tech}, {job.component_count} components)",
                        level="INFO", job_id=ctx.job_id, agent=self.name,
                    )
                else:
                    self.obs.log_app(
                        f"  Skipped: {path.name} (no parser matched)",
                        level="WARNING", job_id=ctx.job_id, agent=self.name,
                    )
            except Exception as exc:
                # Non-fatal: log and continue with remaining files
                self.obs.log_error(
                    f"Failed to parse {path.name}: {exc}",
                    exc=exc, job_id=ctx.job_id, agent=self.name,
                )

        ctx.parsed_jobs = parsed

        # Write a native inventory JSON for downstream use and auditability
        self._write_inventory(ctx, parsed)

        return {
            "analyzed_count": len(parsed),
            "jobs": [
                {
                    "job_name":        j.job_name,
                    "source_tech":     j.source_tech,
                    "component_count": j.component_count,
                    "has_cdc":         j.has_cdc,
                    "has_scd":         j.has_scd,
                    "has_streaming":   j.has_streaming,
                    "has_custom_code": j.has_custom_code,
                }
                for j in parsed
            ],
        }

    def _write_inventory(self, ctx: PipelineContext, jobs: list[ParsedJob]) -> None:
        """
        Write a native_inventory.json file alongside the agent output.

        Parameters
        ----------
        ctx:
            Pipeline context (provides output directory and run ID).
        jobs:
            List of parsed jobs to include in the inventory.
        """
        out_dir = Path(ctx.output_dir) / ctx.run_id
        out_dir.mkdir(parents=True, exist_ok=True)

        inventory = {
            "analyzer":     "Native Python Parser",
            "file_type":    ctx.file_type.value,
            "job_count":    len(jobs),
            "total_components": sum(j.component_count for j in jobs),
            "jobs": [
                {
                    "job_name":       j.job_name,
                    "source_tech":    j.source_tech,
                    "component_count":j.component_count,
                    "component_types":j.component_types,
                    "source_objects": j.source_objects[:10],
                    "target_objects": j.target_objects[:5],
                    "has_cdc":        j.has_cdc,
                    "has_scd":        j.has_scd,
                    "has_streaming":  j.has_streaming,
                    "has_custom_code":j.has_custom_code,
                }
                for j in jobs
            ],
        }

        inv_path = out_dir / "native_inventory.json"
        inv_path.write_text(
            json.dumps(inventory, indent=2, default=str), encoding="utf-8"
        )

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"file_count": len(ctx.file_paths), "file_type": ctx.file_type.value}

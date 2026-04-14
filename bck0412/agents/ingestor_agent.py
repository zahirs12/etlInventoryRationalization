"""
agents/ingestor_agent.py
========================
IngestorAgent — discovers and validates ETL source files.

Responsibilities
----------------
* Scan ``ctx.input_dir`` recursively for supported ETL source files.
* Validate that at least one file was found (raises on empty directory).
* Populate ``ctx.file_paths`` with absolute path strings.
* Return a file inventory for the agent output JSON.

This agent makes **no LLM calls** and performs **no parsing** — it only
collects file paths.  Actual parsing is delegated to ``AnalyzerAgent``.

Supported extensions
--------------------
``.dsx``, ``.xml``, ``.mp``, ``.phase``, ``.xfr``, ``.plan``,
``.py``, ``.dag``, ``.sql``
"""
from __future__ import annotations

import logging
from pathlib import Path

from agents.base import BaseAgent
from core.models import PipelineContext

logger = logging.getLogger(__name__)


class IngestorAgent(BaseAgent):
    """
    Discovers ETL source files in the input directory.

    Makes no LLM calls — purely file-system I/O.
    """

    name = "IngestorAgent"

    #: File extensions this agent will collect.
    SUPPORTED_EXTENSIONS: set[str] = {
        ".dsx", ".xml",                      # DataStage
        ".mp", ".phase", ".xfr", ".plan",   # Ab Initio
        ".py", ".dag",                       # Beam / Airflow
        ".sql",                              # Generic SQL
    }

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Discover source files and populate ``ctx.file_paths``.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.input_dir``; writes ``ctx.file_paths``.

        Returns
        -------
        dict
            ``file_count``, ``file_inventory``, ``input_dir``.

        Raises
        ------
        FileNotFoundError
            If ``ctx.input_dir`` does not exist.
        ValueError
            If no supported files are found.
        """
        source_dir = Path(ctx.input_dir)

        if not source_dir.exists():
            raise FileNotFoundError(f"input_dir not found: {source_dir}")

        # Recursive scan — collect all files with supported extensions
        files = [
            f for f in source_dir.rglob("*")
            if f.is_file() and f.suffix.lower() in self.SUPPORTED_EXTENSIONS
        ]

        if not files:
            raise ValueError(
                f"No supported ETL files found in {source_dir}. "
                f"Supported: {sorted(self.SUPPORTED_EXTENSIONS)}"
            )

        ctx.file_paths = [str(f) for f in files]

        # Build a serialisable inventory for the output JSON
        inventory = [
            {
                "name":     f.stem,
                "path":     str(f),
                "ext":      f.suffix.lower(),
                "size_kb":  max(1, f.stat().st_size // 1024),
            }
            for f in files
        ]

        self.obs.log_app(
            f"Discovered {len(files)} file(s) in {source_dir}",
            level="INFO", job_id=ctx.job_id, agent=self.name,
        )

        return {
            "file_count":     len(files),
            "file_inventory": inventory,
            "input_dir":      str(source_dir),
        }

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"input_dir": ctx.input_dir, "file_type": ctx.file_type.value}

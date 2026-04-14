"""
parsers/abinitio_parser.py
==========================
Deterministic parser for Ab Initio graph (``.mp``) and phase files.

Ab Initio export format
-----------------------
Ab Initio graphs are structured plain-text files (not XML). A typical
``.mp`` file looks like::

    HEADER
    PHASE: phase_0
    BEGIN reformat "clean_customer"
    {
        INPUT "in" { ... }
        OUTPUT "out" { ... }
        $ENV_DATE = parameter
        EXPR "Trim(name)"
    }
    BEGIN join "join_accounts"
    {
        INPUT "left" { ... }
        INPUT "right" { ... }
    }

Parsing strategy
----------------
1. **Component extraction** — regex matches ``BEGIN <type> "<name>"`` patterns.
2. **Parameter detection** — matches ``$<VARNAME>`` references.
3. **SQL extraction** — matches ``sql = "..."`` blocks inside components.
4. **Port classification** — ``INPUT``/``OUTPUT`` port keywords classify
   source vs sink components.
5. **Flag detection** — keyword scanning for CDC, streaming (MFS), error
   ports, and parallel graph markers.

Orchestration vs engineering
----------------------------
Ab Initio distinguishes between:

* **Engineering graphs** (``.mp``) — data processing pipelines (reformat,
  join, rollup, filter, etc.).
* **Orchestration plans** (``.plan``) / **xfr** files — job control and
  scheduling (run_program, if-then-else, foreach, etc.).

Both are handled; orchestration components are flagged in ``tech_notes``.
"""
from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Optional

from core.models import ParsedJob
from parsers.base_parser import BaseParser

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Component taxonomy
# ---------------------------------------------------------------------------

#: Engineering (data processing) component types.
ENGINEERING_COMPONENTS: set[str] = {
    "reformat", "join", "sort", "rollup", "scan",
    "filter_by_expression", "dedup_sorted", "normalize",
    "denormalize", "gather", "broadcast", "replicate",
    "partition_by_expression", "interleave", "multiplex",
    "generate_records", "run_sql", "input_file", "output_file",
    "input_table", "output_table",
}

#: Orchestration (job control) component types.
ORCHESTRATION_COMPONENTS: set[str] = {
    "run_program", "if_then_else", "foreach", "while_loop",
    "sequence", "parallel", "begin_end", "checkpoint",
    "notify", "wait_for_file",
}

#: Component types that read from external sources.
SOURCE_COMPONENTS: set[str] = {
    "input_file", "input_table", "run_sql",
    "mfs_input", "odbc_input",
}

#: Component types that write to external targets.
SINK_COMPONENTS: set[str] = {
    "output_file", "output_table",
    "mfs_output", "odbc_output",
}


class AbInitioParser(BaseParser):
    """
    Deterministic parser for Ab Initio ``.mp``, ``.phase``, ``.xfr``, and
    ``.plan`` export files.

    All analysis is performed using regular expressions — no external
    dependencies required.
    """

    SUPPORTED_EXTENSIONS = {".mp", ".phase", ".xfr", ".plan"}
    SOURCE_TECH          = "AbInitio"

    # ── Compiled patterns (class-level, compiled once) ─────────────────

    # Matches: BEGIN <type> "<name>" (component declaration)
    _COMPONENT = re.compile(
        r'^\s*BEGIN\s+([\w_]+)\s+"([^"]+)"', re.M
    )
    # Matches: $VARNAME (parameter references)
    _PARAM     = re.compile(r'\$([A-Z][A-Z0-9_]+)', re.M)
    # Matches: sql = "..." (SQL statements in component bodies)
    _SQL       = re.compile(r'sql\s*=\s*"([^"]+)"', re.I | re.M)
    # Matches: INPUT "portname" / OUTPUT "portname"
    _PORT      = re.compile(r'^\s*(INPUT|OUTPUT)\s+"?([^"\n]+)"?', re.I | re.M)
    # Matches error port declarations
    _ERROR_PORT = re.compile(r'error_port|reject_port|bad_data', re.I)
    # Matches MFS (Multi-File System) — Ab Initio's distributed file system
    _MFS       = re.compile(r'\bmfs_(?:input|output)\b', re.I)
    # Matches CDC-like parameter naming conventions
    _CDC       = re.compile(r'\b(?:CDC|CHANGE_CAPTURE|DML_TYPE|DELTA)\b', re.I)
    # Orchestration control keywords
    _ORCH      = re.compile(r'\b(?:run_program|if_then_else|foreach|while_loop)\b', re.I)

    def parse(self, path: Path) -> Optional[ParsedJob]:
        """
        Parse an Ab Initio graph or phase file.

        Parameters
        ----------
        path:
            Path to the ``.mp``, ``.phase``, ``.xfr``, or ``.plan`` file.

        Returns
        -------
        ParsedJob or None
            ``None`` only if the file is empty or unreadable.
        """
        raw = self._read(path)
        if not raw.strip():
            logger.warning("Empty Ab Initio file: %s", path)
            return None

        size_kb = self._size_kb(path)

        # ── Component extraction ──────────────────────────────────────
        # Each match gives (type, name) — type is normalised to lowercase.
        raw_components = self._COMPONENT.findall(raw)
        component_types: dict[str, int] = {}
        for ctype, _ in raw_components:
            key = ctype.strip().lower()
            component_types[key] = component_types.get(key, 0) + 1

        # ── Parameter extraction ──────────────────────────────────────
        params = list(set(self._PARAM.findall(raw)))

        # ── SQL extraction ────────────────────────────────────────────
        sql_snippets = [m.strip() for m in self._SQL.findall(raw)]

        # ── Port analysis ─────────────────────────────────────────────
        ports = self._PORT.findall(raw)
        # Count INPUT vs OUTPUT to infer source/sink counts
        input_ports  = [p[1].strip() for p in ports if p[0].upper() == "INPUT"]
        output_ports = [p[1].strip() for p in ports if p[0].upper() == "OUTPUT"]

        # ── Boolean flags ─────────────────────────────────────────────
        ctype_set = set(component_types.keys())

        has_join        = "join" in ctype_set
        has_rollup      = "rollup" in ctype_set
        has_sort        = "sort" in ctype_set
        has_reformat    = "reformat" in ctype_set
        has_filter      = "filter_by_expression" in ctype_set
        has_gather      = "gather" in ctype_set or "broadcast" in ctype_set
        has_parallel    = has_gather or "replicate" in ctype_set
        has_run_sql     = "run_sql" in ctype_set
        has_streaming   = bool(self._MFS.search(raw))
        has_cdc         = bool(self._CDC.search(raw))
        has_orch        = bool(self._ORCH.search(raw)) or bool(
            ctype_set & ORCHESTRATION_COMPONENTS
        )
        has_error       = bool(self._ERROR_PORT.search(raw))
        has_custom      = has_reformat or "dedup_sorted" in ctype_set
        has_ext_calls   = "run_program" in ctype_set or has_run_sql

        # ── Source / target objects ───────────────────────────────────
        # Extract table/file names from run_sql and input/output_table blocks
        tbl_pat       = re.compile(r'\bFROM\s+([\w.]+)|\bINTO\s+([\w.]+)', re.I)
        source_tables = list(set(
            m.group(1) or m.group(2)
            for sql in sql_snippets
            for m in tbl_pat.finditer(sql)
            if m.group(1) or m.group(2)
        ))

        # ── Analyst notes ─────────────────────────────────────────────
        notes = []
        if has_orch:
            notes.append("Orchestration components detected (run_program / foreach / if_then_else)")
        if has_run_sql:
            notes.append("run_sql component — embedded SQL execution, map to SparkSQL or JDBC")
        if has_streaming:
            notes.append("MFS (Multi-File System) I/O — Ab Initio distributed file system")
        if has_cdc:
            notes.append("CDC pattern suspected (DML_TYPE / CHANGE_CAPTURE parameter naming)")
        if has_parallel:
            notes.append("gather/broadcast/replicate detected — parallel fan-in/fan-out")

        llm_ctx = self._build_llm_context(
            path.stem, path, size_kb, component_types, params,
            sql_snippets, has_join, has_rollup, has_parallel,
            has_streaming, has_cdc, has_custom, notes
        )

        return ParsedJob(
            job_name          = path.stem,
            file_path         = str(path),
            file_size_kb      = size_kb,
            source_tech       = self.SOURCE_TECH,
            component_count   = len(raw_components),
            connection_count  = len(input_ports) + len(output_ports),
            component_types   = component_types,
            source_objects    = source_tables[:20],
            target_objects    = [],
            parameters        = params[:20],
            sql_snippets      = sql_snippets[:10],
            has_custom_code   = has_custom,
            has_cdc           = has_cdc,
            has_streaming     = has_streaming,
            has_parallel      = has_parallel,
            has_conditional   = has_filter,
            has_aggregation   = has_rollup,
            has_error_handling= has_error,
            has_external_calls= has_ext_calls,
            tech_notes        = notes,
            llm_context       = llm_ctx,
            raw_excerpt       = raw[:2500],
        )

    def _build_llm_context(
        self, job_name, path, size_kb, component_types,
        params, sql_snippets, has_join, has_rollup,
        has_parallel, has_streaming, has_cdc, has_custom, notes
    ) -> str:
        """Build the structured LLM prompt context block."""
        lines = [
            f"=== ABINITIO JOB: {job_name} ===",
            f"File: {path.name}  Size: {size_kb}KB",
            "",
            "--- COMPONENT INVENTORY ---",
            f"Total components: {sum(component_types.values())}",
            "Component types:",
        ]
        for ctype, cnt in sorted(component_types.items(), key=lambda x: -x[1]):
            lines.append(f"  {ctype}: {cnt}")

        lines += [
            "",
            "--- FLAGS ---",
            f"  has_join         : {has_join}",
            f"  has_aggregation  : {has_rollup}",
            f"  has_parallel     : {has_parallel}",
            f"  has_streaming    : {has_streaming}",
            f"  has_cdc          : {has_cdc}",
            f"  has_custom_code  : {has_custom}",
        ]
        if sql_snippets:
            lines.append(f"\nSQL found: {len(sql_snippets)} statement(s)")
        if params:
            lines.append(f"Parameters: {', '.join(params[:10])}")
        if notes:
            lines.append("\nNotes:")
            for n in notes:
                lines.append(f"  • {n}")
        return "\n".join(lines)

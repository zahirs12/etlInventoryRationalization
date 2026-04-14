"""
parsers/airflow_parser.py
==========================
Deterministic parser for Apache Airflow DAG Python files.

Parsing strategy
----------------
Uses Python's ``ast`` module to walk the DAG file AST, extracting:

1. **Operator instantiations** — every ``XxxOperator(...)`` call is captured
   with its ``task_id``, operator type, and key arguments.
2. **Dependency edges** — ``>>`` (bitshift) and ``set_downstream()`` calls
   are counted to estimate the DAG's complexity.
3. **Schedule expression** — extracted from the ``DAG()`` constructor call.
4. **Callback detection** — ``on_failure_callback``, ``on_retry_callback``,
   and ``on_success_callback`` presence.
5. **XCom usage** — ``xcom_push`` / ``xcom_pull`` attribute access.
6. **Sensor patterns** — ``ExternalTaskSensor``, ``S3KeySensor``, etc.
7. **Cross-DAG triggers** — ``TriggerDagRunOperator`` usage.

Engineering vs orchestration
-----------------------------
Airflow DAGs are inherently orchestration artefacts.  This parser
classifies operators into two categories:

* **Compute operators** (engineering): ``SparkSubmitOperator``,
  ``BigQueryOperator``, ``DataprocSubmitJobOperator``, ``PythonOperator``
  with heavy computation.
* **Control operators** (orchestration): ``BranchPythonOperator``,
  ``ShortCircuitOperator``, ``TriggerDagRunOperator``, sensors, dummies.

Both categories are reported in ``component_types``.
"""
from __future__ import annotations

import ast
import logging
import re
from pathlib import Path
from typing import Optional

from core.models import ParsedJob
from parsers.base_parser import BaseParser

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Operator taxonomy
# ---------------------------------------------------------------------------

#: Compute (engineering) operators — do actual data processing.
COMPUTE_OPERATORS: set[str] = {
    "SparkSubmitOperator",
    "BigQueryOperator", "BigQueryInsertJobOperator",
    "DataprocSubmitJobOperator", "DataprocCreateClusterOperator",
    "KubernetesPodOperator",
    "PostgresOperator", "MySqlOperator", "MsSqlOperator",
    "SQLExecuteQueryOperator",
    "PythonOperator",
    "BashOperator",
    "S3ToGCSOperator", "GCSToGCSOperator",
    "HttpOperator", "SimpleHttpOperator",
}

#: Control (orchestration) operators — manage flow and dependencies.
CONTROL_OPERATORS: set[str] = {
    "BranchPythonOperator", "ShortCircuitOperator",
    "TriggerDagRunOperator",
    "ExternalTaskSensor", "S3KeySensor", "FileSensor",
    "HttpSensor", "SqlSensor",
    "DummyOperator", "EmptyOperator",
    "EmailOperator", "SlackAPIPostOperator",
}

#: All known operators (union of compute + control)
ALL_OPERATORS: set[str] = COMPUTE_OPERATORS | CONTROL_OPERATORS

#: Sensor base names for flag detection
SENSOR_NAMES: set[str] = {
    "ExternalTaskSensor", "S3KeySensor", "FileSensor",
    "HttpSensor", "SqlSensor", "BaseSensor",
}


class AirflowParser(BaseParser):
    """
    Deterministic parser for Apache Airflow DAG ``.py`` and ``.dag`` files.

    Uses Python's ``ast`` module for accurate operator and dependency
    extraction.  Falls back to regex for files with syntax errors.
    """

    SUPPORTED_EXTENSIONS = {".py", ".dag"}
    SOURCE_TECH          = "ApacheAirflow"

    # ── Fallback regex patterns ────────────────────────────────────────
    _AIRFLOW_IMPORT = re.compile(r'from\s+airflow|import\s+DAG', re.M)
    _SCHEDULE       = re.compile(
        r'schedule(?:_interval)?\s*=\s*["\']([^"\']+)["\']', re.M
    )
    _ARROW          = re.compile(r'>>')    # dependency operator
    _CALLBACK       = re.compile(
        r'on_(?:failure|retry|success)_callback', re.M
    )
    _XCOM           = re.compile(r'xcom_(?:push|pull)', re.M)

    def parse(self, path: Path) -> Optional[ParsedJob]:
        """
        Parse an Airflow DAG file.

        Parameters
        ----------
        path:
            Path to the ``.py`` or ``.dag`` file.

        Returns
        -------
        ParsedJob or None
            ``None`` if the file is not an Airflow DAG.
        """
        raw = self._read(path)
        if not raw.strip():
            return None

        # Quick check: is this actually an Airflow file?
        if not self._AIRFLOW_IMPORT.search(raw):
            logger.debug("Not an Airflow DAG: %s", path.name)
            return None

        size_kb = self._size_kb(path)

        try:
            tree = ast.parse(raw, filename=str(path))
            return self._parse_ast(tree, raw, path, size_kb)
        except SyntaxError as exc:
            logger.warning("AST parse failed for %s (%s) — regex fallback", path.name, exc)
            return self._parse_regex(raw, path, size_kb)

    # ── AST path ──────────────────────────────────────────────────────

    def _parse_ast(self, tree: ast.AST, raw: str, path: Path, size_kb: int) -> ParsedJob:
        """Walk the AST and extract full DAG metrics."""

        operators:  dict[str, int] = {}   # operator type → count
        task_ids:   list[str]      = []   # task_id values
        schedule    = ""
        has_branch  = False
        has_sensor  = False
        has_trigger = False
        has_xcom    = False
        has_pool    = False

        for node in ast.walk(tree):

            # ── Function / class instantiations ───────────────────────
            if isinstance(node, ast.Call):
                op_name = self._call_name(node)

                # Record any known operator
                if any(op in op_name for op in ALL_OPERATORS):
                    operators[op_name] = operators.get(op_name, 0) + 1

                # Classify control patterns
                if "Branch"  in op_name: has_branch  = True
                if "Sensor"  in op_name: has_sensor  = True
                if "Trigger" in op_name: has_trigger = True

                # Extract task_id from keyword arguments
                for kw in node.keywords:
                    if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                        task_ids.append(str(kw.value.value))
                    # Extract schedule from DAG() constructor
                    if kw.arg in ("schedule_interval", "schedule") \
                            and isinstance(kw.value, ast.Constant):
                        schedule = str(kw.value.value)
                    # Pool usage indicates resource-constrained parallelism
                    if kw.arg == "pool":
                        has_pool = True

            # ── Attribute access ──────────────────────────────────────
            if isinstance(node, ast.Attribute):
                if node.attr in ("xcom_push", "xcom_pull"):
                    has_xcom = True

        # Dependency edge count from >> operators in raw source
        arrow_count = len(self._ARROW.findall(raw))

        # Error handling detection
        has_error = bool(self._CALLBACK.search(raw))

        # Build target/source objects from SQL operators if present
        src_objects = self._extract_sql_tables(raw, mode="source")
        tgt_objects = self._extract_sql_tables(raw, mode="target")

        # Analyst notes
        notes = self._build_notes(
            has_sensor, has_xcom, has_trigger, has_branch,
            schedule, operators, has_pool
        )

        llm_ctx = self._build_llm_context(
            path.stem, path, size_kb, operators, task_ids,
            arrow_count, schedule, has_branch, has_sensor,
            has_trigger, has_xcom, has_error, notes
        )

        return ParsedJob(
            job_name          = path.stem,
            file_path         = str(path),
            file_size_kb      = size_kb,
            source_tech       = self.SOURCE_TECH,
            component_count   = sum(operators.values()),
            connection_count  = arrow_count,
            component_types   = operators,
            source_objects    = src_objects[:20],
            target_objects    = tgt_objects[:10],
            parameters        = task_ids[:20],   # task IDs as pseudo-parameters
            sql_snippets      = [],
            has_custom_code   = "PythonOperator" in operators
                                or "BashOperator" in operators,
            has_cdc           = "CDC" in raw.upper() or "incremental" in raw.lower(),
            has_streaming     = False,   # Airflow is fundamentally batch
            has_parallel      = has_pool or any(
                "Dataproc" in k or "Kubernetes" in k for k in operators
            ),
            has_conditional   = has_branch,
            has_aggregation   = "GroupBy" in raw or "rollup" in raw.lower(),
            has_error_handling= has_error,
            has_external_calls= "HttpOperator" in operators
                                or "SimpleHttpOperator" in operators
                                or "KubernetesPodOperator" in operators,
            tech_notes        = notes,
            llm_context       = llm_ctx,
            raw_excerpt       = raw[:2500],
        )

    # ── Regex fallback ────────────────────────────────────────────────

    def _parse_regex(self, raw: str, path: Path, size_kb: int) -> ParsedJob:
        """Regex-based extraction when AST parsing fails."""
        operators: dict[str, int] = {}
        for op in ALL_OPERATORS:
            if op in raw:
                operators[op] = raw.count(op)

        schedule_m = self._SCHEDULE.search(raw)
        schedule   = schedule_m.group(1) if schedule_m else ""
        arrow_cnt  = len(self._ARROW.findall(raw))

        notes = [f"Regex fallback (syntax error in {path.name})"]
        if schedule:
            notes.append(f"Schedule: {schedule}")

        return ParsedJob(
            job_name        = path.stem,
            file_path       = str(path),
            file_size_kb    = size_kb,
            source_tech     = self.SOURCE_TECH,
            component_count = sum(operators.values()),
            connection_count= arrow_cnt,
            component_types = operators,
            has_custom_code = "PythonOperator" in raw or "BashOperator" in raw,
            has_conditional = "BranchPython" in raw,
            has_error_handling = bool(self._CALLBACK.search(raw)),
            tech_notes      = notes,
            llm_context     = f"=== AIRFLOW DAG: {path.stem} ===\n(regex fallback)",
            raw_excerpt     = raw[:2500],
        )

    # ── Helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _call_name(node) -> str:
        """Extract the function name from a Call or Name/Attribute node."""
        if isinstance(node, ast.Call):
            node = node.func
        if isinstance(node, ast.Attribute):
            return node.attr
        if isinstance(node, ast.Name):
            return node.id
        return ""

    @staticmethod
    def _extract_sql_tables(raw: str, mode: str) -> list[str]:
        """
        Extract table names from inline SQL strings in operator arguments.

        Parameters
        ----------
        raw:
            Full source text.
        mode:
            ``"source"`` → FROM/JOIN tables; ``"target"`` → INSERT INTO tables.
        """
        if mode == "source":
            pat = re.compile(r'\bFROM\s+([\w.]+)|\bJOIN\s+([\w.]+)', re.I)
        else:
            pat = re.compile(r'\bINTO\s+([\w.]+)', re.I)
        return list(set(
            m.group(1) or m.group(2) if pat.groups > 1 else m.group(1)
            for m in pat.finditer(raw)
            if m.group(1) or (pat.groups > 1 and m.group(2))
        ))[:20]

    @staticmethod
    def _build_notes(
        has_sensor, has_xcom, has_trigger, has_branch,
        schedule, operators, has_pool
    ) -> list[str]:
        notes = []
        if has_sensor:
            notes.append("External sensors detected — upstream system dependency")
        if has_xcom:
            notes.append("XCom usage — inter-task data passing; "
                         "map to Databricks Workflow run parameters")
        if has_trigger:
            notes.append("TriggerDagRunOperator — cross-DAG triggers; "
                         "map to Databricks Workflow trigger API")
        if has_branch:
            notes.append("BranchPythonOperator — conditional branching; "
                         "map to Databricks Workflow conditional tasks")
        if schedule:
            notes.append(f"Schedule: {schedule} — map to Databricks Job schedule")
        if has_pool:
            notes.append("Pool/concurrency limits — review Databricks cluster autoscaling")
        compute_ops = [k for k in operators if k in COMPUTE_OPERATORS]
        if "SparkSubmitOperator" in compute_ops:
            notes.append("SparkSubmitOperator — direct migration path to Databricks Job")
        return notes

    @staticmethod
    def _build_llm_context(
        job_name, path, size_kb, operators, task_ids,
        arrow_count, schedule, has_branch, has_sensor,
        has_trigger, has_xcom, has_error, notes
    ) -> str:
        lines = [
            f"=== AIRFLOW DAG: {job_name} ===",
            f"File: {path.name}  Size: {size_kb}KB",
            f"Schedule: {schedule or 'not specified'}",
            "",
            "--- OPERATOR INVENTORY ---",
            f"Total operators : {sum(operators.values())}",
            f"Dependency edges: {arrow_count}",
        ]
        for op, cnt in sorted(operators.items(), key=lambda x: -x[1]):
            lines.append(f"  {op}: {cnt}")

        if task_ids:
            lines.append(f"\nTask IDs (sample): {', '.join(task_ids[:8])}")

        lines += [
            "",
            "--- FLAGS ---",
            f"  has_branch       : {has_branch}",
            f"  has_sensor       : {has_sensor}",
            f"  has_trigger      : {has_trigger}",
            f"  has_xcom         : {has_xcom}",
            f"  has_error_handling: {has_error}",
        ]
        if notes:
            lines.append("\nNotes:")
            for n in notes:
                lines.append(f"  • {n}")
        return "\n".join(lines)

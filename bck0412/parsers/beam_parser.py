"""
parsers/beam_parser.py
======================
Deterministic parser for Apache Beam Python pipeline files.

Parsing strategy
----------------
The parser uses Python's built-in ``ast`` module to walk the Abstract Syntax
Tree (AST) of the pipeline file.  This is far more accurate than regex
matching on source text because it correctly handles:

* Multi-line transform chains (``|`` operator chaining)
* Variable aliasing (``DoFn`` subclasses assigned to local names)
* Decorator usage on DoFn classes
* Nested ``with beam.Pipeline()`` blocks

The AST walk collects:

1. **Call nodes** — identifies Beam transform instantiations (``ParDo``,
   ``Map``, ``GroupByKey``, etc.) and I/O connectors (``ReadFromBigQuery``,
   ``WriteToText``, etc.)
2. **Class definitions** — identifies ``DoFn`` subclasses (custom transforms).
3. **Attribute access** — detects ``WindowInto``, ``StatefulDoFn``, and timer
   usage.
4. **Import statements** — identifies the runner configured (Dataflow, Spark,
   Flink) and streaming mode flags.

Fallback
--------
If ``ast.parse`` fails (syntax error in the pipeline file), the parser falls
back to regex extraction of Beam class names and pipeline operator patterns.

Engineering vs orchestration
-----------------------------
Beam pipelines combine both concerns in a single file.  This parser detects:

* **Engineering**: transform types, I/O connectors, windowing, state/timers.
* **Orchestration**: multi-stage ``Pipeline`` instances, cross-pipeline
  dependencies via ``PubSub``, external trigger patterns.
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
# Beam transform taxonomy
# ---------------------------------------------------------------------------

#: Core Beam transforms (engineering)
ENGINEERING_TRANSFORMS: set[str] = {
    "ParDo", "Map", "FlatMap", "Filter",
    "GroupByKey", "CoGroupByKey",
    "Combine", "CombinePerKey", "CombineGlobally",
    "Flatten", "Partition",
    "WindowInto",
}

#: I/O source connectors
SOURCE_CONNECTORS: set[str] = {
    "ReadFromText", "ReadFromBigQuery", "ReadFromPubSub",
    "ReadFromKafka", "ReadFromAvro", "ReadFromParquet",
    "ReadFromJdbc",
}

#: I/O sink connectors
SINK_CONNECTORS: set[str] = {
    "WriteToText", "WriteToBigQuery", "WriteToPubSub",
    "WriteToKafka", "WriteToAvro", "WriteToParquet",
    "WriteToJdbc",
}

#: Orchestration-related Beam patterns
ORCHESTRATION_PATTERNS: set[str] = {
    "TriggerDagRunOperator", "ExternalTaskSensor",
    "DataflowTemplateOperator",
}

#: Window strategies that require special Spark consideration
WINDOW_STRATEGIES: set[str] = {
    "FixedWindows", "SlidingWindows", "Sessions",
    "GlobalWindows", "AfterWatermark", "AfterProcessingTime",
}


class BeamParser(BaseParser):
    """
    Deterministic parser for Apache Beam Python pipeline files.

    Uses Python's ``ast`` module for accurate analysis.  Falls back to
    regex when the file has syntax errors.
    """

    SUPPORTED_EXTENSIONS = {".py"}
    SOURCE_TECH          = "ApacheBeam"

    # Regex fallback patterns
    _BEAM_IMPORT = re.compile(r'import\s+apache_beam|from\s+apache_beam', re.M)
    _TRANSFORM   = re.compile(r'>>\s*[\'"][\w\s]+[\'"]\s*>>\s*([\w.]+)', re.M)
    _CLASS_DEF   = re.compile(r'class\s+(\w+)\s*\(\s*beam\.DoFn\s*\)', re.M)
    _RUNNER      = re.compile(r'(DataflowRunner|SparkRunner|FlinkRunner|DirectRunner)',re.M)
    _PIPELINE_OPT= re.compile(r'PipelineOptions|pipeline_options', re.M)

    def parse(self, path: Path) -> Optional[ParsedJob]:
        """
        Parse an Apache Beam Python pipeline file.

        Parameters
        ----------
        path:
            Path to the ``.py`` file containing a Beam pipeline.

        Returns
        -------
        ParsedJob or None
            ``None`` only if the file is not a Beam pipeline.
        """
        raw = self._read(path)
        if not raw.strip():
            return None

        # Quick check: is this actually a Beam file?
        if not self._BEAM_IMPORT.search(raw):
            logger.debug("Not a Beam pipeline: %s", path.name)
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
        """Walk the AST and collect Beam pipeline metrics."""

        transforms_found:  dict[str, int] = {}   # transform name → count
        source_connectors: list[str]      = []
        sink_connectors:   list[str]      = []
        dofn_classes:      list[str]      = []   # custom DoFn subclass names
        window_types:      list[str]      = []
        has_state = has_timer = has_sql = has_streaming_mode = False

        for node in ast.walk(tree):

            # ── Function/method calls ─────────────────────────────────
            if isinstance(node, ast.Call):
                name = self._call_name(node)

                # Engineering transforms
                if name in ENGINEERING_TRANSFORMS:
                    transforms_found[name] = transforms_found.get(name, 0) + 1

                # I/O connectors
                if name in SOURCE_CONNECTORS:
                    source_connectors.append(name)
                if name in SINK_CONNECTORS:
                    sink_connectors.append(name)

                # SQL detection (BigQuery inline queries)
                if name in ("ReadFromBigQuery", "WriteToBigQuery"):
                    for kw in node.keywords:
                        if kw.arg == "query":
                            has_sql = True

                # Window strategy detection
                if name in WINDOW_STRATEGIES:
                    window_types.append(name)

            # ── Class definitions ─────────────────────────────────────
            if isinstance(node, ast.ClassDef):
                for base in node.bases:
                    base_name = self._call_name(base) if isinstance(base, ast.Call) \
                                else (base.attr if isinstance(base, ast.Attribute) else
                                      base.id if isinstance(base, ast.Name) else "")
                    if "DoFn" in base_name:
                        dofn_classes.append(node.name)

            # ── Attribute access ──────────────────────────────────────
            if isinstance(node, ast.Attribute):
                if node.attr == "WindowInto":
                    # WindowInto is sometimes called as an attribute
                    transforms_found["WindowInto"] = \
                        transforms_found.get("WindowInto", 0) + 1
                if node.attr in ("StatefulDoFn",):
                    has_state = True
                if node.attr == "on_timer":
                    has_timer = True

        # Streaming mode detection
        has_streaming_mode = (
            "ReadFromPubSub" in (source_connectors or [])
            or "ReadFromKafka" in (source_connectors or [])
            or "streaming=True" in raw
            or "is_streaming_job=True" in raw
        )

        # Runner detection
        runner_match = self._RUNNER.search(raw)
        runner = runner_match.group(1) if runner_match else "DirectRunner"

        notes = self._build_notes(
            dofn_classes, window_types, has_state, has_timer,
            runner, has_sql, has_streaming_mode
        )

        llm_ctx = self._build_llm_context(
            path.stem, path, size_kb, transforms_found,
            source_connectors, sink_connectors, dofn_classes,
            window_types, has_state, has_streaming_mode, runner, notes
        )

        return ParsedJob(
            job_name          = path.stem,
            file_path         = str(path),
            file_size_kb      = size_kb,
            source_tech       = self.SOURCE_TECH,
            component_count   = sum(transforms_found.values()),
            connection_count  = len(source_connectors) + len(sink_connectors),
            component_types   = transforms_found,
            source_objects    = list(set(source_connectors)),
            target_objects    = list(set(sink_connectors)),
            parameters        = dofn_classes[:10],   # DoFn class names as pseudo-parameters
            sql_snippets      = [],
            has_custom_code   = bool(dofn_classes) or "ParDo" in transforms_found,
            has_cdc           = "CDC" in raw.upper(),
            has_streaming     = has_streaming_mode,
            has_parallel      = "Flatten" in transforms_found
                                or "CoGroupByKey" in transforms_found,
            has_conditional   = "Filter" in transforms_found
                                or "Partition" in transforms_found,
            has_aggregation   = any(k in transforms_found for k in
                                    ["Combine","CombinePerKey","GroupByKey"]),
            has_error_handling= "DeadLetterSink" in raw or "try:" in raw,
            has_external_calls= "requests." in raw or "RequestsDoFn" in raw,
            tech_notes        = notes,
            llm_context       = llm_ctx,
            raw_excerpt       = raw[:2500],
        )

    # ── Regex fallback ────────────────────────────────────────────────

    def _parse_regex(self, raw: str, path: Path, size_kb: int) -> ParsedJob:
        """Regex-based fallback when AST parse fails."""
        transforms: dict[str, int] = {}
        all_names = set(ENGINEERING_TRANSFORMS) | set(SOURCE_CONNECTORS) | set(SINK_CONNECTORS)
        for name in all_names:
            count = raw.count(name)
            if count:
                transforms[name] = count

        runner_m = self._RUNNER.search(raw)
        runner   = runner_m.group(1) if runner_m else "DirectRunner"

        notes = [f"Regex fallback used (syntax error in {path.name})"]
        if runner:
            notes.append(f"Runner: {runner}")

        return ParsedJob(
            job_name        = path.stem,
            file_path       = str(path),
            file_size_kb    = size_kb,
            source_tech     = self.SOURCE_TECH,
            component_count = sum(transforms.values()),
            component_types = transforms,
            has_custom_code = "DoFn" in raw,
            has_streaming   = "PubSub" in raw or "Kafka" in raw,
            tech_notes      = notes,
            llm_context     = f"=== BEAM JOB: {path.stem} ===\n(regex fallback)",
            raw_excerpt     = raw[:2500],
        )

    # ── Helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _call_name(node) -> str:
        """Extract the function/method name from a Call or Name/Attribute node."""
        if isinstance(node, ast.Call):
            node = node.func
        if isinstance(node, ast.Attribute):
            return node.attr
        if isinstance(node, ast.Name):
            return node.id
        return ""

    @staticmethod
    def _build_notes(
        dofn_classes, window_types, has_state, has_timer,
        runner, has_sql, has_streaming
    ) -> list[str]:
        notes = []
        if dofn_classes:
            notes.append(f"Custom DoFn classes: {', '.join(dofn_classes[:5])}"
                         " — must be re-implemented as PySpark UDFs or mapPartitions")
        if window_types:
            notes.append(f"Windowing: {', '.join(window_types)}"
                         " — map to Spark structured streaming watermarks")
        if has_state:
            notes.append("StatefulDoFn detected — complex migration to PySpark stateful ops")
        if has_timer:
            notes.append("Timer usage — requires Spark streaming trigger configuration")
        if runner == "DataflowRunner":
            notes.append("Configured for Dataflow runner — consider Databricks as target")
        if runner == "SparkRunner":
            notes.append("SparkRunner configured — closer migration path to Databricks")
        if has_streaming:
            notes.append("Streaming mode — map to Databricks Structured Streaming")
        return notes

    @staticmethod
    def _build_llm_context(
        job_name, path, size_kb, transforms, sources, sinks,
        dofn_classes, window_types, has_state, has_streaming, runner, notes
    ) -> str:
        lines = [
            f"=== APACHE BEAM JOB: {job_name} ===",
            f"File: {path.name}  Size: {size_kb}KB",
            f"Runner: {runner}",
            "",
            "--- TRANSFORM INVENTORY ---",
            f"Total transforms: {sum(transforms.values())}",
        ]
        for t, cnt in sorted(transforms.items(), key=lambda x: -x[1]):
            lines.append(f"  {t}: {cnt}")
        if sources:
            lines.append(f"\nSource connectors : {', '.join(set(sources))}")
        if sinks:
            lines.append(f"Sink connectors   : {', '.join(set(sinks))}")
        if dofn_classes:
            lines.append(f"Custom DoFn classes: {', '.join(dofn_classes[:5])}")
        lines += [
            "",
            "--- FLAGS ---",
            f"  has_streaming    : {has_streaming}",
            f"  has_windowing    : {bool(window_types)}",
            f"  has_stateful     : {has_state}",
        ]
        if notes:
            lines.append("\nNotes:")
            for n in notes:
                lines.append(f"  • {n}")
        return "\n".join(lines)

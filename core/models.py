"""
core/models.py
==============
Shared domain models for the ETL Modernization Analyzer.

All agents read and write these types. No framework dependencies — pure
Python dataclasses so the models are portable, testable, and serialisable
to JSON without any third-party library.

Design principles
-----------------
* ``PipelineContext`` is the **single mutable state object** threaded through
  the entire agent pipeline. Every agent reads from it and writes back to it.
* ``AgentResult`` is the **immutable output** written by every agent to
  ``output/<run_id>/<AgentName>.json`` so every run is fully reproducible.
* ``LLMCall`` captures every LLM API call for the ``llm_calls.log`` stream.
* ``ParsedJob`` is the normalised output produced by every ETL parser,
  consumed by downstream agents (ClassifierAgent, ComplexityScorerAgent).
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------

def _utcnow() -> str:
    """Return current UTC time as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class FileType(str, Enum):
    """Supported source ETL technologies."""
    DATASTAGE = "DataStage"
    ABINITIO  = "AbInitio"
    BEAM      = "ApacheBeam"
    AIRFLOW   = "ApacheAirflow"


class ComplexityTier(str, Enum):
    """Four-tier complexity classification (from architecture doc §12)."""
    SIMPLE       = "Simple"        # 3-4 steps, basic field mapping
    MEDIUM       = "Medium"        # 5-10 steps, derivations / simple joins
    COMPLEX      = "Complex"       # 11-20 steps, CDC/SCD, stored procs
    VERY_COMPLEX = "Very Complex"  # 21-50 steps, streaming, enterprise frameworks


class AgentStatus(str, Enum):
    """Lifecycle status of a single agent execution."""
    PENDING  = "pending"
    RUNNING  = "running"
    SUCCESS  = "success"
    FAILED   = "failed"
    SKIPPED  = "skipped"


# ---------------------------------------------------------------------------
# Parsed job — normalised output from every parser
# ---------------------------------------------------------------------------

@dataclass
class ParsedJob:
    """
    Normalised representation of an ETL job produced by any parser.

    Every parser (DataStage, AbInitio, Beam, Airflow) produces a ``ParsedJob``
    so downstream agents can work with a single unified model regardless of
    the source technology.

    Attributes
    ----------
    job_name:
        Human-readable name derived from the source file stem or XML metadata.
    file_path:
        Absolute path to the source file on disk.
    file_size_kb:
        File size rounded to the nearest KB (min 1).
    source_tech:
        Source ETL technology string, e.g. ``"DataStage"``.
    component_count:
        Total number of stages/components/operators found.
    connection_count:
        Number of directed links/edges between components.
    component_types:
        Dictionary mapping component type name → count, e.g.
        ``{"CTransformerStage": 3, "JoinStage": 1}``.
    source_objects:
        List of source table/queue/topic names detected.
    target_objects:
        List of target table/file/topic names detected.
    parameters:
        List of parameter/variable names used by the job.
    sql_snippets:
        Up to 20 SQL statements found inside the job (truncated to 500 chars each).
    expressions:
        Derivation expressions / lambda functions / UDF snippets.
    has_custom_code:
        True if the job contains custom BASIC/Python/script expressions.
    has_cdc:
        True if a Change Capture or CDC pattern is detected.
    has_scd:
        True if a Slowly Changing Dimension pattern is detected.
    has_streaming:
        True if Kafka, MQ, PubSub, or streaming connectors are present.
    has_parallel:
        True if fan-out, broadcast, or parallel execution stages exist.
    has_conditional:
        True if branch/filter/switch conditional logic is present.
    has_aggregation:
        True if rollup, GROUP BY, CombinePerKey, or aggregation stages exist.
    has_error_handling:
        True if reject links, dead-letter sinks, or failure callbacks exist.
    has_external_calls:
        True if REST, web service, or subprocess invocations are present.
    tech_notes:
        Short analyst notes generated during parsing (e.g. detected patterns).
    llm_context:
        Pre-formatted structured text block injected into LLM prompts.
        Replaces raw source to reduce token usage and improve accuracy.
    raw_excerpt:
        First 2 500 characters of the original source, kept for grounding.
    """

    job_name:          str
    file_path:         str
    file_size_kb:      int
    source_tech:       str

    # ── Structural metrics ──────────────────────────────────────────────
    component_count:   int           = 0
    connection_count:  int           = 0
    component_types:   dict          = field(default_factory=dict)

    # ── Data lineage ────────────────────────────────────────────────────
    source_objects:    list[str]     = field(default_factory=list)
    target_objects:    list[str]     = field(default_factory=list)
    parameters:        list[str]     = field(default_factory=list)

    # ── Content extracts ────────────────────────────────────────────────
    sql_snippets:      list[str]     = field(default_factory=list)
    expressions:       list[str]     = field(default_factory=list)

    # ── Boolean capability flags ────────────────────────────────────────
    has_custom_code:   bool          = False
    has_cdc:           bool          = False
    has_scd:           bool          = False
    has_streaming:     bool          = False
    has_parallel:      bool          = False
    has_conditional:   bool          = False
    has_aggregation:   bool          = False
    has_error_handling: bool         = False
    has_external_calls: bool         = False

    # ── Parser notes and LLM context ───────────────────────────────────
    tech_notes:        list[str]     = field(default_factory=list)
    llm_context:       str           = ""
    raw_excerpt:       str           = ""

    def to_dict(self) -> dict:
        """Serialise to a plain dictionary (JSON-compatible)."""
        import dataclasses
        return dataclasses.asdict(self)


# ---------------------------------------------------------------------------
# Agent result — immutable output written to output/<run_id>/<Agent>.json
# ---------------------------------------------------------------------------

@dataclass
class AgentResult:
    """
    Standardised output record written by every agent.

    Written atomically to ``output/<run_id>/<agent_name>.json`` after each
    agent completes, whether it succeeded or failed.  Accumulated in
    ``PipelineContext.agent_results`` for the pipeline summary.

    Attributes
    ----------
    agent_name:
        Class name of the agent that produced this result.
    job_id:
        Unique pipeline job identifier (UUID prefix).
    status:
        Final status of this agent run.
    started_at:
        ISO-8601 UTC timestamp when the agent started.
    completed_at:
        ISO-8601 UTC timestamp when the agent finished.
    duration_ms:
        Wall-clock execution time in milliseconds.
    input_summary:
        Small dict summarising the agent's inputs (for tracing).
    output:
        Full structured output of the agent (pattern list, metrics, etc.).
    errors:
        List of error messages if the agent failed or partially failed.
    metadata:
        Supplementary metadata (provider, model, token counts, etc.).
    """

    agent_name:    str
    job_id:        str
    status:        AgentStatus
    started_at:    str
    completed_at:  str
    duration_ms:   int
    input_summary: dict      = field(default_factory=dict)
    output:        dict      = field(default_factory=dict)
    errors:        list[str] = field(default_factory=list)
    metadata:      dict      = field(default_factory=dict)

    def to_dict(self) -> dict:
        """Serialise to a plain dictionary."""
        return {
            "agent":        self.agent_name,
            "job_id":       self.job_id,
            "status":       self.status.value,
            "started_at":   self.started_at,
            "completed_at": self.completed_at,
            "duration_ms":  self.duration_ms,
            "input_summary":self.input_summary,
            "output":       self.output,
            "errors":       self.errors,
            "metadata":     self.metadata,
        }


# ---------------------------------------------------------------------------
# LLM call record — written to llm_calls.log
# ---------------------------------------------------------------------------

@dataclass
class LLMCall:
    """
    Audit record for a single LLM API call.

    Every call made through ``LLMGateway.complete()`` produces one of these
    records. Written to ``logs/llm_calls.log`` as a newline-delimited JSON
    entry.  API keys are never stored; only a SHA-256 prompt hash is kept.

    Attributes
    ----------
    call_id:
        Short UUID prefix unique to this call.
    provider:
        LLM provider name (``openai``, ``anthropic``, ``gemini``, ``bedrock``).
    model:
        Full model identifier string.
    job_id:
        Pipeline job this call belongs to.
    agent_name:
        Agent that initiated the call.
    prompt_hash:
        SHA-256 hex digest (first 16 chars) of the full prompt.
    prompt_preview:
        First 250 chars of the prompt — only stored when
        ``LOG_PROMPT_PREVIEW=true`` in ``.env`` (disabled in production).
    input_tokens:
        Number of tokens in the prompt (provider-reported).
    output_tokens:
        Number of tokens in the completion (provider-reported).
    duration_ms:
        Round-trip latency in milliseconds.
    success:
        Whether the call completed without an exception.
    error:
        Error message if ``success=False``.
    timestamp:
        ISO-8601 UTC timestamp of the call.
    """

    call_id:        str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    provider:       str = ""
    model:          str = ""
    job_id:         str = ""
    agent_name:     str = ""
    prompt_hash:    str = ""
    prompt_preview: str = ""
    input_tokens:   int = 0
    output_tokens:  int = 0
    duration_ms:    int = 0
    success:        bool = True
    error:          str = ""
    timestamp:      str = field(default_factory=_utcnow)

    def to_dict(self) -> dict:
        """Serialise to a plain dictionary."""
        return self.__dict__.copy()


# ---------------------------------------------------------------------------
# Pipeline context — shared mutable state threaded through the pipeline
# ---------------------------------------------------------------------------

@dataclass
class PipelineContext:
    """
    Shared mutable state object threaded through the entire agent pipeline.

    The Orchestrator creates one ``PipelineContext`` per ``run()`` call and
    passes it to every agent in sequence.  Each agent reads from it, writes
    its results back, and returns it.  After all agents complete the context
    is serialised to ``output/<run_id>/pipeline_summary.json``.

    Attributes
    ----------
    job_id:
        Unique identifier for this pipeline execution (UUID prefix).
    run_id:
        Short run identifier used as the output subdirectory name.
    file_type:
        Source ETL technology being analysed.
    input_dir:
        Absolute path to the directory containing ETL source files.
    output_dir:
        Absolute path to the root output directory.
    file_paths:
        Populated by ``IngestorAgent``: list of discovered source file paths.
    parsed_jobs:
        Populated by ``AnalyzerAgent``: ``ParsedJob`` objects from parsers.
    classified_patterns:
        Populated by ``ClassifierAgent``: raw LLM pattern classification dicts.
    complexity_results:
        Populated by ``ComplexityScorerAgent``: job_name → complexity result dict.
    enriched_patterns:
        Populated by ``EnrichmentAgent``: patterns with effort/priority/skeletons.
    agent_results:
        Appended by each agent: ``AgentResult`` records for pipeline summary.
    started_at:
        ISO-8601 UTC timestamp when the pipeline started.
    errors:
        Accumulated non-fatal errors from all agents.
    extra:
        Escape hatch for agent-specific data that doesn't fit other fields.
    """

    # ── Identity ────────────────────────────────────────────────────────
    job_id:  str = field(default_factory=lambda: str(uuid.uuid4())[:12])
    run_id:  str = field(default_factory=lambda: str(uuid.uuid4())[:8])

    # ── Configuration ───────────────────────────────────────────────────
    file_type:  FileType = FileType.DATASTAGE
    input_dir:  str      = ""
    output_dir: str      = "output"

    # ── Agent payload (populated sequentially) ──────────────────────────
    file_paths:           list[str]       = field(default_factory=list)
    parsed_jobs:          list[ParsedJob] = field(default_factory=list)
    classified_patterns:  list[dict]      = field(default_factory=list)
    complexity_results:   dict            = field(default_factory=dict)
    rationalization_results: dict           = field(default_factory=dict)  # RationalizationAgent output
    enriched_patterns:    list[dict]      = field(default_factory=list)

    # ── Observability ───────────────────────────────────────────────────
    agent_results: list[AgentResult] = field(default_factory=list)
    started_at:    str               = field(default_factory=_utcnow)
    errors:        list[str]         = field(default_factory=list)

    # ── Extensibility ───────────────────────────────────────────────────
    extra: dict = field(default_factory=dict)

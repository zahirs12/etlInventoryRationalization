"""
Complexity Scoring Engine
=========================
Implements the 4-tier complexity framework:

  Simple | Medium | Complex | Very Complex

Scoring is deterministic (rule-based) from job metadata extracted by the
IngestorAgent, then optionally refined by LLM classification.

Complexity Tier Definitions (source: "Our Understanding - Complexity Definitions"):

┌─────────────────────────────┬──────────────────────────────────┬──────────────────────────────────┬─────────────────────────────────────┐
│ SIMPLE                      │ MEDIUM                           │ COMPLEX                          │ VERY COMPLEX                        │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ 3–4 transformation/         │ 5–10 transformation/             │ 11–20 transformation/            │ 21–50 transformation/               │
│ processing steps            │ processing steps                 │ processing steps                 │ processing steps                    │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ 1 source + 1 target;        │ >1 source/target, up to 2–3      │ >1 source and/or target          │ >1 source and/or target             │
│ simple read/write           │ sources or targets               │                                  │                                     │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ Multiple source/target      │ >1 source/target object          │ Source extract joins multiple    │ Source extract performs multi-table │
│ objects (basic)             │                                  │ tables with complex join logic   │ joins with complex join logic       │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ No EBCDIC/XML sources       │ Non-regular formats incl.        │ Includes EBCDIC- and XML-based   │ Includes EBCDIC- and XML-based      │
│                             │ EBCDIC and XML                   │ data                             │ data formats                        │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ Basic field mapping only;   │ Derivations/calculations,        │ Derivations, filtering,          │ Complex multi-source lookups/joins, │
│ excludes complex business   │ filtering, conditional routing,  │ conditional routing/splitting,   │ multi-level aggregations, stored    │
│ or transformation logic     │ simple joins/lookups, sequence   │ multiple lookups/joins,          │ procedures/service integrations,    │
│                             │ or row-number generation,        │ aggregations, stored procedures  │ stateful/window-based processing,   │
│                             │ straightforward sorting/dedup    │ or external calls, advanced      │ highly complex business rules       │
│                             │                                  │ conditional logic                │                                     │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ No external procedures,     │ Max 4 simple lookup/join ops     │ Uses shared/reusable job         │ Extensive use of enterprise         │
│ scripts, or services        │ with straightforward join cond.; │ components, common frameworks,   │ frameworks, shared job components,  │
│                             │ no complex business/transform    │ standardized utility logic       │ reusable processing modules         │
│                             │ logic                            │                                  │ across jobs/sequences               │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ No reusable job components  │ No external procedure/function/  │ Stricter performance             │ Stricter performance requirements   │
│ or shared framework modules │ script/service                   │ requirements (throughput/volume/ │ (throughput/volume/SLA), tuning     │
│                             │                                  │ SLA), tuning expected            │ expected                            │
├─────────────────────────────┼──────────────────────────────────┼──────────────────────────────────┼─────────────────────────────────────┤
│ No supporting scripts;      │ Basic supporting scripts or      │ Supporting scripts before/after  │ Extensive supporting scripts and    │
│ job/sequence execution only │ pre/post job logic for standard  │ jobs/sequences to handle         │ orchestration logic before, during, │
│                             │ operational activities (setup,   │ specific business or technical   │ and after jobs/sequences; complex   │
│                             │ cleanup, logging, notifications) │ logic beyond standard success    │ processing conditions, dependency   │
│                             │                                  │ or failure notifications         │ management, dynamic execution,      │
│                             │                                  │                                  │ advanced recovery scenarios         │
└─────────────────────────────┴──────────────────────────────────┴──────────────────────────────────┴─────────────────────────────────────┘
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ComplexityTier(str, Enum):
    SIMPLE       = "Simple"
    MEDIUM       = "Medium"
    COMPLEX      = "Complex"
    VERY_COMPLEX = "Very Complex"


@dataclass
class ComplexitySignals:
    """
    All measurable signals extracted from a job used for scoring.
    Populated by IngestorAgent + PatternClassifierAgent combined.
    """
    # --- Dimension 1: Processing steps ---
    num_transformation_steps: int = 0       # transformer, filter, aggregator, sort, etc.
    num_processing_steps: int = 0           # total stage count incl. connectors

    # --- Dimension 2: Sources / targets ---
    num_source_objects: int = 1
    num_target_objects: int = 1

    # --- Dimension 3: Join complexity ---
    has_multi_table_joins: bool = False
    num_joins: int = 0
    join_complexity: str = "None"           # None | Simple | Complex | Multi-table

    # --- Dimension 4: File formats ---
    has_ebcdic_sources: bool = False
    has_xml_sources: bool = False
    has_non_regular_formats: bool = False

    # --- Dimension 5: Transformation logic ---
    has_derivations_calculations: bool = False
    has_conditional_routing: bool = False
    has_lookups: bool = False
    num_lookups: int = 0
    has_aggregations: bool = False
    has_stored_proc_calls: bool = False
    has_external_service_calls: bool = False
    has_advanced_conditional_logic: bool = False
    has_stateful_window_processing: bool = False
    has_complex_business_rules: bool = False
    has_multi_level_aggregations: bool = False
    has_basic_field_mapping_only: bool = False

    # --- Dimension 6: Reuse / frameworks ---
    has_shared_job_components: bool = False
    has_reusable_modules: bool = False
    uses_enterprise_frameworks: bool = False
    num_lookup_join_ops: int = 0

    # --- Dimension 7: External calls ---
    has_external_procedures: bool = False
    has_external_scripts: bool = False
    has_external_services: bool = False

    # --- Dimension 8: Performance / SLA ---
    has_performance_sla_requirements: bool = False
    has_tuning_requirements: bool = False

    # --- Dimension 9: Supporting scripts / orchestration ---
    has_pre_post_job_scripts: bool = False
    has_operational_support_scripts: bool = False  # setup, cleanup, logging
    has_business_logic_scripts: bool = False        # beyond standard success/failure
    has_complex_orchestration: bool = False         # dependency mgmt, dynamic exec, recovery

    # --- Derived from patterns ---
    has_cdc: bool = False
    has_scd: bool = False
    has_streaming: bool = False
    has_custom_code: bool = False
    has_sequences: bool = False


@dataclass
class ComplexityResult:
    """Full complexity assessment output stored in SQLite."""
    tier: ComplexityTier
    tier_numeric: int                        # 1=Simple, 2=Medium, 3=Complex, 4=Very Complex
    score: int                               # 0–100 composite score
    confidence: int                          # 0–100 confidence in the assessment
    rationale: str                           # Human-readable explanation
    dimension_scores: dict = field(default_factory=dict)
    signals: Optional[ComplexitySignals] = None
    upgrade_triggers: list[str] = field(default_factory=list)  # what pushed it to this tier
    downgrade_blockers: list[str] = field(default_factory=list)  # what prevented lower tier

    def to_dict(self) -> dict:
        return {
            "tier":              self.tier.value,
            "tier_numeric":      self.tier_numeric,
            "score":             self.score,
            "confidence":        self.confidence,
            "rationale":         self.rationale,
            "dimension_scores":  self.dimension_scores,
            "upgrade_triggers":  self.upgrade_triggers,
            "downgrade_blockers": self.downgrade_blockers,
        }


# ---------------------------------------------------------------------------
# Scoring engine
# ---------------------------------------------------------------------------

class ComplexityScoringEngine:
    """
    Deterministic rule-based complexity scorer implementing the 4-tier framework.

    Each dimension is scored independently on a 0–4 scale:
      0 = Simple, 1 = Medium, 2 = Complex, 3 = Very Complex

    Final tier = max(dimension scores) with weighted composite for confidence.
    """

    def score(self, signals: ComplexitySignals) -> ComplexityResult:
        dim_scores: dict[str, int] = {}
        upgrade_triggers: list[str] = []
        downgrade_blockers: list[str] = []

        # ----------------------------------------------------------------
        # Dimension 1: Processing / Transformation Steps
        # ----------------------------------------------------------------
        n = signals.num_transformation_steps or signals.num_processing_steps
        if n <= 4:
            dim_scores["processing_steps"] = 0
        elif n <= 10:
            dim_scores["processing_steps"] = 1
        elif n <= 20:
            dim_scores["processing_steps"] = 2
            upgrade_triggers.append(f"{n} transformation/processing steps (Complex threshold: 11–20)")
        else:
            dim_scores["processing_steps"] = 3
            upgrade_triggers.append(f"{n} transformation/processing steps (Very Complex: 21–50)")

        # ----------------------------------------------------------------
        # Dimension 2: Source / Target Object Count
        # ----------------------------------------------------------------
        src = signals.num_source_objects
        tgt = signals.num_target_objects
        if src == 1 and tgt == 1:
            dim_scores["source_target"] = 0
        elif src <= 3 or tgt <= 3:
            dim_scores["source_target"] = 1
        else:
            dim_scores["source_target"] = 2
            upgrade_triggers.append(f"{src} sources / {tgt} targets (Complex: multiple sources and/or targets)")

        # ----------------------------------------------------------------
        # Dimension 3: Join Complexity
        # ----------------------------------------------------------------
        if signals.num_joins == 0:
            dim_scores["join_complexity"] = 0
        elif signals.num_joins <= 4 and not signals.has_multi_table_joins:
            dim_scores["join_complexity"] = 1
            if signals.num_joins > 0:
                upgrade_triggers.append(f"{signals.num_joins} join(s) — Medium (simple join conditions)")
        elif signals.has_multi_table_joins and signals.num_joins > 0:
            dim_scores["join_complexity"] = 2
            upgrade_triggers.append("Multi-table joins with complex join logic (Complex)")
        if signals.num_joins > 4 and signals.has_multi_table_joins:
            dim_scores["join_complexity"] = 3
            upgrade_triggers.append("Multi-table joins with complex logic across many tables (Very Complex)")

        # ----------------------------------------------------------------
        # Dimension 4: File / Data Formats
        # ----------------------------------------------------------------
        if not signals.has_ebcdic_sources and not signals.has_xml_sources:
            dim_scores["file_formats"] = 0
        elif signals.has_non_regular_formats and not (signals.has_ebcdic_sources or signals.has_xml_sources):
            dim_scores["file_formats"] = 1
        elif signals.has_ebcdic_sources or signals.has_xml_sources:
            dim_scores["file_formats"] = 2
            upgrade_triggers.append("EBCDIC or XML-based data sources (Complex)")
        # Very Complex uses same marker — both XML/EBCDIC present simultaneously
        if signals.has_ebcdic_sources and signals.has_xml_sources:
            dim_scores["file_formats"] = 3
            upgrade_triggers.append("Both EBCDIC and XML-based data formats present (Very Complex)")

        # ----------------------------------------------------------------
        # Dimension 5: Transformation Logic
        # ----------------------------------------------------------------
        # Simple: basic field mapping only
        if signals.has_basic_field_mapping_only and not signals.has_derivations_calculations:
            dim_scores["transformation_logic"] = 0
        # Medium: derivations, filtering, conditional routing, simple joins/lookups,
        #         sequence/row-number, sorting/dedup
        elif (signals.has_derivations_calculations or signals.has_conditional_routing
              or (signals.num_lookups > 0 and signals.num_lookups <= 4)
              or signals.has_aggregations) and not signals.has_advanced_conditional_logic:
            dim_scores["transformation_logic"] = 1
        # Complex: multiple lookups/joins, aggregations, stored proc/external calls,
        #          advanced conditional logic
        elif (signals.has_stored_proc_calls or signals.has_external_service_calls
              or signals.has_advanced_conditional_logic
              or (signals.num_lookups > 4)
              or (signals.num_joins > 2 and signals.has_aggregations)):
            dim_scores["transformation_logic"] = 2
            upgrade_triggers.append(
                "Complex transformation: stored procedures / external calls / "
                "advanced conditional logic / multiple lookups+joins+aggregations"
            )
        # Very Complex: stateful/window, complex multi-source, multi-level agg, complex business rules
        if (signals.has_stateful_window_processing or signals.has_complex_business_rules
                or signals.has_multi_level_aggregations):
            dim_scores["transformation_logic"] = 3
            upgrade_triggers.append(
                "Very Complex transformation: stateful/window processing, "
                "multi-level aggregations, or highly complex business rules"
            )

        # ----------------------------------------------------------------
        # Dimension 6: Reuse / Shared Components / Frameworks
        # ----------------------------------------------------------------
        if not signals.has_shared_job_components and not signals.has_reusable_modules:
            dim_scores["reuse_frameworks"] = 0
        elif signals.num_lookup_join_ops <= 4 and not signals.has_shared_job_components:
            dim_scores["reuse_frameworks"] = 1
        elif signals.has_shared_job_components or signals.has_reusable_modules:
            dim_scores["reuse_frameworks"] = 2
            upgrade_triggers.append("Shared/reusable job components or common frameworks (Complex)")
        if signals.uses_enterprise_frameworks:
            dim_scores["reuse_frameworks"] = 3
            upgrade_triggers.append(
                "Extensive use of enterprise frameworks and reusable processing modules (Very Complex)"
            )

        # ----------------------------------------------------------------
        # Dimension 7: External Calls
        # ----------------------------------------------------------------
        if not signals.has_external_procedures and not signals.has_external_scripts:
            dim_scores["external_calls"] = 0
        elif not signals.has_external_procedures and not signals.has_external_services:
            dim_scores["external_calls"] = 1   # basic scripts only
        elif signals.has_external_procedures or signals.has_external_services:
            dim_scores["external_calls"] = 2
            upgrade_triggers.append("External procedure / service calls present (Complex)")
        if signals.has_external_services and signals.has_external_procedures:
            dim_scores["external_calls"] = 3
            upgrade_triggers.append("Both external services AND external procedures (Very Complex)")

        # ----------------------------------------------------------------
        # Dimension 8: Performance / SLA / Tuning
        # ----------------------------------------------------------------
        if not signals.has_performance_sla_requirements:
            dim_scores["performance_sla"] = 0
        else:
            dim_scores["performance_sla"] = 2
            upgrade_triggers.append("Stricter throughput/volume/SLA requirements with tuning expected")

        # ----------------------------------------------------------------
        # Dimension 9: Supporting Scripts / Orchestration
        # ----------------------------------------------------------------
        if not signals.has_pre_post_job_scripts and not signals.has_operational_support_scripts:
            dim_scores["supporting_scripts"] = 0
        elif signals.has_operational_support_scripts and not signals.has_business_logic_scripts:
            dim_scores["supporting_scripts"] = 1   # setup, cleanup, logging, notifications
            upgrade_triggers.append("Basic pre/post job scripts for operational activities (Medium)")
        elif signals.has_business_logic_scripts:
            dim_scores["supporting_scripts"] = 2
            upgrade_triggers.append(
                "Supporting scripts with specific business/technical logic "
                "beyond standard success/failure notifications (Complex)"
            )
        if signals.has_complex_orchestration:
            dim_scores["supporting_scripts"] = 3
            upgrade_triggers.append(
                "Extensive orchestration: dependency management, dynamic execution, "
                "advanced recovery scenarios (Very Complex)"
            )

        # ----------------------------------------------------------------
        # Bonus signals from pattern analysis
        # ----------------------------------------------------------------
        if signals.has_cdc:
            if dim_scores.get("transformation_logic", 0) < 2:
                dim_scores["cdc_bonus"] = 2
                upgrade_triggers.append("CDC (Change Capture) detected — promotes to Complex minimum")
        if signals.has_scd:
            if dim_scores.get("transformation_logic", 0) < 2:
                dim_scores["scd_bonus"] = 2
                upgrade_triggers.append("SCD pattern detected — promotes to Complex minimum")
        if signals.has_streaming:
            if dim_scores.get("transformation_logic", 0) < 3:
                dim_scores["streaming_bonus"] = 3
                upgrade_triggers.append("Streaming/MQ/Kafka detected — promotes to Very Complex minimum")

        # ----------------------------------------------------------------
        # Final tier determination: maximum across all dimensions
        # ----------------------------------------------------------------
        max_dim = max(dim_scores.values()) if dim_scores else 0

        tier_map = {
            0: (ComplexityTier.SIMPLE,       1),
            1: (ComplexityTier.MEDIUM,        2),
            2: (ComplexityTier.COMPLEX,       3),
            3: (ComplexityTier.VERY_COMPLEX,  4),
        }
        tier, tier_numeric = tier_map[max_dim]

        # Composite score (0–100) — weighted average across dimensions
        weights = {
            "processing_steps":    0.20,
            "source_target":       0.08,
            "join_complexity":     0.15,
            "file_formats":        0.05,
            "transformation_logic":0.25,
            "reuse_frameworks":    0.08,
            "external_calls":      0.08,
            "performance_sla":     0.05,
            "supporting_scripts":  0.06,
        }
        weighted_sum = sum(
            dim_scores.get(k, 0) * w * 100 / 3
            for k, w in weights.items()
        )
        score = min(100, int(weighted_sum))

        # Confidence: how many signals were actually available
        total_signals = sum([
            signals.num_transformation_steps > 0,
            signals.num_source_objects > 0,
            signals.num_joins >= 0,
            signals.num_lookups >= 0,
            True,  # transformation logic always scoreable
        ])
        confidence = min(95, 60 + (total_signals * 7))

        # Build rationale
        rationale = self._build_rationale(tier, dim_scores, signals, upgrade_triggers)

        # Identify downgrade blockers (what's preventing a lower tier)
        if tier != ComplexityTier.SIMPLE:
            downgrade_blockers = upgrade_triggers[:3]

        return ComplexityResult(
            tier=tier,
            tier_numeric=tier_numeric,
            score=score,
            confidence=confidence,
            rationale=rationale,
            dimension_scores=dim_scores,
            signals=signals,
            upgrade_triggers=upgrade_triggers,
            downgrade_blockers=downgrade_blockers,
        )

    def _build_rationale(
        self,
        tier: ComplexityTier,
        dim_scores: dict,
        signals: ComplexitySignals,
        triggers: list[str],
    ) -> str:
        n = signals.num_transformation_steps or signals.num_processing_steps
        parts = [f"Classified as {tier.value}."]

        step_desc = {0: "3–4", 1: "5–10", 2: "11–20", 3: "21–50"}
        parts.append(
            f"Processing steps: {n} "
            f"(tier {step_desc.get(dim_scores.get('processing_steps', 0), '?')})."
        )

        if triggers:
            parts.append("Key drivers: " + "; ".join(triggers[:4]) + ".")

        return " ".join(parts)


# ---------------------------------------------------------------------------
# Convenience: signals from IngestedJob
# ---------------------------------------------------------------------------

def signals_from_ingested_job(job) -> ComplexitySignals:
    """
    Convert an IngestedJob (from ingestor.py) into a ComplexitySignals object.
    Stage-type heuristics are applied for signals not directly stored on the job.
    """
    stage_types = [s.stage_type for s in job.stages]

    # Count transformation steps (exclude pure connector stages)
    connector_stages = {
        "SequentialFileStage", "DataSet", "OracleConnectorPX", "DB2ConnectorPX",
        "TeradataConnectorPX", "NetezzaConnectorPX", "ODBCConnectorPX",
        "KafkaConnectorPX", "MQConnectorPX",
    }
    transform_steps = sum(1 for s in stage_types if s not in connector_stages)
    source_count = sum(1 for s in stage_types if any(c in s for c in
        ["Connector", "Sequential", "DataSet", "FileStage"]))
    target_count = max(1, source_count // 2)  # rough heuristic

    num_joins    = sum(1 for s in stage_types if "Join" in s or "Lookup" in s or "Merge" in s)
    num_lookups  = sum(1 for s in stage_types if "Lookup" in s)
    has_agg      = any("Aggregator" in s or "Pivot" in s for s in stage_types)
    has_sort     = any("Sort" in s for s in stage_types)
    has_dedup    = any("RemoveDup" in s or "Dedup" in s for s in stage_types)

    # Check embedded SQL for join complexity
    has_multi_join = False
    for sql in job.embedded_sql:
        sql_upper = sql.upper()
        join_count = sql_upper.count(" JOIN ")
        if join_count >= 2:
            has_multi_join = True
            break

    # EBCDIC / XML detection
    raw_upper = job.raw_source.upper()
    has_ebcdic = "EBCDIC" in raw_upper or any("EBCDIC" in s.upper() for s in job.embedded_sql)
    has_xml    = any("XML" in s for s in stage_types) or "XMLSTAGE" in raw_upper

    return ComplexitySignals(
        num_transformation_steps=transform_steps,
        num_processing_steps=job.stage_count,
        num_source_objects=max(1, source_count),
        num_target_objects=max(1, target_count),
        has_multi_table_joins=has_multi_join,
        num_joins=num_joins,
        has_ebcdic_sources=has_ebcdic,
        has_xml_sources=has_xml,
        has_non_regular_formats=has_ebcdic or has_xml,
        has_derivations_calculations=job.has_custom_code or any("Transformer" in s for s in stage_types),
        has_conditional_routing=any("Filter" in s or "Switch" in s or "Copy" in s for s in stage_types),
        has_lookups=num_lookups > 0,
        num_lookups=num_lookups,
        has_aggregations=has_agg,
        has_stored_proc_calls=any("Stored" in s or "Procedure" in s or "Routine" in s for s in stage_types),
        has_external_service_calls=any("REST" in s or "WebService" in s or "HTTP" in s for s in stage_types),
        has_advanced_conditional_logic=job.has_cdc or job.has_scd,
        has_stateful_window_processing=job.has_streaming,
        has_complex_business_rules=job.stage_count > 15 and job.has_custom_code,
        has_multi_level_aggregations=has_agg and num_joins > 2,
        has_basic_field_mapping_only=(job.stage_count <= 4 and not job.has_custom_code
                                      and num_joins == 0 and not has_agg),
        has_shared_job_components=job.has_sequences,
        has_reusable_modules=any("Routine" in s for s in stage_types),
        uses_enterprise_frameworks=job.has_sequences and job.has_custom_code and job.stage_count > 15,
        num_lookup_join_ops=num_joins + num_lookups,
        has_external_procedures=any("Exec" in s or "Routine" in s for s in stage_types),
        has_external_scripts=any("ExecCommand" in s for s in stage_types),
        has_external_services=any("REST" in s or "MQ" in s or "Kafka" in s for s in stage_types),
        has_performance_sla_requirements=job.has_streaming or (job.stage_count > 10 and num_joins > 3),
        has_tuning_requirements=job.stage_count > 15,
        has_pre_post_job_scripts=job.has_sequences,
        has_operational_support_scripts=bool(job.parameter_sets),
        has_business_logic_scripts=job.has_sequences and job.has_cdc,
        has_complex_orchestration=job.has_sequences and job.has_custom_code and job.has_cdc,
        has_cdc=job.has_cdc,
        has_scd=job.has_scd,
        has_streaming=job.has_streaming,
        has_custom_code=job.has_custom_code,
        has_sequences=job.has_sequences,
    )

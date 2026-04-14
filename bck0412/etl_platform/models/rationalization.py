"""
models/rationalization.py
==========================
Domain models for the ETL Job Rationalization Agent.

Rationalization is the process of identifying which legacy ETL jobs should be:

* **Migrated**  — converted 1-to-1 to Databricks PySpark (high business value, unique logic)
* **Consolidated** — merged with a near-duplicate job into a single Databricks pipeline
* **Deprecated** — decommissioned because a downstream consumer no longer exists
* **Eliminated** — removed because the job is provably obsolete (no outputs consumed,
  superseded by another job, or empty pass-through with zero transformation logic)

Industry Framework (Gartner TIME adapted for ETL)
--------------------------------------------------
The Gartner TIME (Tolerate, Invest, Migrate, Eliminate) framework is the standard
methodology for application portfolio rationalization.  Adapted for ETL jobs:

+-------------+--------------------+-------------------------------------------+
| Decision    | Criteria           | Action                                    |
+=============+====================+===========================================+
| MIGRATE     | Unique logic,      | Convert 1-to-1 to PySpark + Delta Lake   |
|             | active consumers   |                                           |
+-------------+--------------------+-------------------------------------------+
| CONSOLIDATE | Near-duplicate of  | Merge into one parameterised pipeline;    |
|             | another job        | retire the duplicate                      |
+-------------+--------------------+-------------------------------------------+
| DEPRECATE   | No active          | Place in watchlist; decommission after    |
|             | downstream usage   | confirmation period                       |
+-------------+--------------------+-------------------------------------------+
| ELIMINATE   | Obsolete, zero     | Remove immediately; do not migrate        |
|             | business value     |                                           |
+-------------+--------------------+-------------------------------------------+

Lakebridge Alignment
--------------------
Lakebridge's Analyzer generates:
* Job inventory (mappings, programs, transformations)
* Cross-system interdependency mapping
* Complexity metrics feeding the Conversion Calculator

This agent replicates and extends that analysis deterministically in Python,
then uses an LLM to apply business context and produce final recommendations.

Detection Dimensions
--------------------
Each rationalization finding is built from six deterministic detection dimensions:

1. **Structural Similarity** — Jaccard similarity of source/target table sets
   and stage-type fingerprints.  ≥ 0.80 Jaccard → candidate duplicate pair.

2. **Data Lineage Overlap** — Same source tables AND same target tables with
   identical or near-identical column projections.

3. **Transformation Fingerprint** — SHA-256 of normalised stage-type sequence.
   Identical hash across two jobs → exact duplicate.

4. **Downstream Consumer Analysis** — A job whose target tables never appear
   as source tables in any other job and has no known downstream reference is
   a deprecation candidate.

5. **Business Activity Signal** — File modification timestamp, job size,
   and parameter count as a proxy for "was this job ever actively maintained?"

6. **Pass-through Detection** — Jobs with zero transformations (all stages
   are connectors) are pure copy jobs with no business logic — eliminate or
   consolidate into Auto Loader.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class RationalizationDecision(str, Enum):
    """Final rationalization recommendation for a job (Gartner TIME adapted)."""
    MIGRATE      = "Migrate"      # Unique value — convert 1-to-1
    CONSOLIDATE  = "Consolidate"  # Near-duplicate — merge with partner job
    DEPRECATE    = "Deprecate"    # No known downstream consumers
    ELIMINATE    = "Eliminate"    # Provably obsolete, zero business value


class DuplicateType(str, Enum):
    """Categorises the nature of the duplication between two jobs."""
    EXACT           = "Exact"           # Identical fingerprint hash
    STRUCTURAL      = "Structural"      # Same stage types, same source/target
    FUNCTIONAL      = "Functional"      # Different structure, same business outcome
    NEAR_DUPLICATE  = "NearDuplicate"   # ≥ 80% Jaccard similarity
    SHADOW_COPY     = "ShadowCopy"      # Same source, different target (fan-out copy)


@dataclass
class SimilarityScore:
    """
    Pairwise similarity score between two jobs across multiple dimensions.

    Attributes
    ----------
    source_jaccard:
        Jaccard similarity of source table sets (0.0–1.0).
    target_jaccard:
        Jaccard similarity of target table sets (0.0–1.0).
    stage_type_jaccard:
        Jaccard similarity of stage-type multisets (0.0–1.0).
    fingerprint_match:
        True if SHA-256 transformation fingerprints are identical.
    combined_score:
        Weighted composite (source 0.35 + target 0.35 + stage_type 0.30).
    duplicate_type:
        Best-fit duplicate category.
    """
    source_jaccard:     float = 0.0
    target_jaccard:     float = 0.0
    stage_type_jaccard: float = 0.0
    fingerprint_match:  bool  = False
    combined_score:     float = 0.0
    duplicate_type:     Optional[DuplicateType] = None


@dataclass
class DuplicateGroup:
    """
    A cluster of jobs that are duplicates or near-duplicates of each other.

    Attributes
    ----------
    group_id:
        Deterministic hash of the sorted job-name list.
    jobs:
        Ordered list of job names in the group (primary first).
    primary_job:
        The job recommended to keep (lowest complexity or highest component count).
    duplicate_jobs:
        Jobs recommended for elimination/consolidation.
    duplicate_type:
        Nature of the duplication.
    similarity_score:
        Pairwise score between primary and first duplicate.
    consolidation_saving_days:
        Estimated person-days saved by not migrating the duplicates.
    evidence:
        Human-readable list of evidence items supporting this grouping.
    """
    group_id:                  str
    jobs:                      list[str]
    primary_job:               str
    duplicate_jobs:            list[str]
    duplicate_type:            DuplicateType
    similarity_score:          float
    consolidation_saving_days: int          = 0
    evidence:                  list[str]    = field(default_factory=list)


@dataclass
class ObsolescenceSignal:
    """
    Evidence that a job is obsolete, redundant, or a pass-through.

    Attributes
    ----------
    job_name:
        Name of the candidate job.
    signal_type:
        Category of the obsolescence signal.
    description:
        Human-readable explanation of why the job may be obsolete.
    confidence:
        0–100 confidence that the signal is a true positive.
    supporting_evidence:
        List of specific facts backing the signal.
    """
    job_name:           str
    signal_type:        str     # "no_downstream", "pass_through", "shadowed", "empty", "superseded"
    description:        str
    confidence:         int     # 0–100
    supporting_evidence: list[str] = field(default_factory=list)


@dataclass
class RationalizationFinding:
    """
    Complete rationalization assessment for a single ETL job.

    This is the primary output of ``RationalizationAgent`` — one record
    per job in the input portfolio.

    Attributes
    ----------
    job_name:
        Job identifier.
    decision:
        Recommended rationalization action (TIME framework).
    rationale:
        2-4 sentence human-readable justification.
    confidence:
        0–100 overall confidence in the decision.
    duplicate_group_id:
        ID of the ``DuplicateGroup`` this job belongs to (if any).
    duplicate_type:
        Nature of the duplication (if decision is CONSOLIDATE or ELIMINATE).
    similarity_score:
        Combined Jaccard similarity to its nearest duplicate partner.
    nearest_duplicate:
        Job name of the closest structural duplicate.
    obsolescence_signals:
        List of detected obsolescence signals.
    downstream_consumers:
        Job names that read from this job's target tables.
    upstream_dependencies:
        Job names whose target tables feed this job.
    is_pass_through:
        True if the job has zero transformation stages.
    has_no_downstream:
        True if no other job reads this job's outputs.
    is_shadowed:
        True if a more capable job produces the same outputs.
    migration_wave:
        Suggested migration wave (1=first, 5=last/eliminate).
    estimated_saving_days:
        Person-days saved by consolidating/eliminating this job.
    llm_recommendation:
        Full LLM-generated recommendation text.
    llm_migration_notes:
        Specific technical notes for the migration engineer.
    """
    job_name:               str
    decision:               RationalizationDecision
    rationale:              str
    confidence:             int

    # ── Duplication ────────────────────────────────────────────────────
    duplicate_group_id:     Optional[str]            = None
    duplicate_type:         Optional[DuplicateType]  = None
    similarity_score:       float                    = 0.0
    nearest_duplicate:      Optional[str]            = None

    # ── Obsolescence ───────────────────────────────────────────────────
    obsolescence_signals:   list[ObsolescenceSignal] = field(default_factory=list)

    # ── Dependency graph ───────────────────────────────────────────────
    downstream_consumers:   list[str]                = field(default_factory=list)
    upstream_dependencies:  list[str]                = field(default_factory=list)

    # ── Quick flags ────────────────────────────────────────────────────
    is_pass_through:        bool = False
    has_no_downstream:      bool = False
    is_shadowed:            bool = False

    # ── Planning ───────────────────────────────────────────────────────
    migration_wave:         int  = 3
    estimated_saving_days:  int  = 0

    # ── LLM enrichment ─────────────────────────────────────────────────
    llm_recommendation:     str = ""
    llm_migration_notes:    str = ""

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary."""
        return {
            "job_name":             self.job_name,
            "decision":             self.decision.value,
            "rationale":            self.rationale,
            "confidence":           self.confidence,
            "duplicate_group_id":   self.duplicate_group_id,
            "duplicate_type":       self.duplicate_type.value if self.duplicate_type else None,
            "similarity_score":     round(self.similarity_score, 3),
            "nearest_duplicate":    self.nearest_duplicate,
            "obsolescence_signals": [
                {
                    "signal_type": s.signal_type,
                    "description": s.description,
                    "confidence":  s.confidence,
                    "evidence":    s.supporting_evidence,
                }
                for s in self.obsolescence_signals
            ],
            "downstream_consumers":  self.downstream_consumers,
            "upstream_dependencies": self.upstream_dependencies,
            "is_pass_through":       self.is_pass_through,
            "has_no_downstream":     self.has_no_downstream,
            "is_shadowed":           self.is_shadowed,
            "migration_wave":        self.migration_wave,
            "estimated_saving_days": self.estimated_saving_days,
            "llm_recommendation":    self.llm_recommendation,
            "llm_migration_notes":   self.llm_migration_notes,
        }


@dataclass
class RationalizationSummary:
    """
    Portfolio-level rationalization summary across all jobs.

    Written to ``output/<run_id>/rationalization_summary.json``.

    Attributes
    ----------
    total_jobs:
        Total number of jobs analysed.
    migrate_count / consolidate_count / deprecate_count / eliminate_count:
        Count of jobs in each TIME category.
    duplicate_groups:
        List of detected duplicate clusters.
    total_saving_days:
        Estimated total person-days saved by rationalization.
    rationalization_rate:
        Percentage of jobs not requiring 1-to-1 migration.
    migration_waves:
        Jobs grouped by recommended migration wave (1=early, 5=eliminate).
    findings:
        Full list of per-job ``RationalizationFinding`` dicts.
    """
    total_jobs:            int
    migrate_count:         int
    consolidate_count:     int
    deprecate_count:       int
    eliminate_count:       int
    duplicate_groups:      list[dict]
    total_saving_days:     int
    rationalization_rate:  float           # (non-migrate / total) * 100
    migration_waves:       dict            # wave_number → list[job_name]
    findings:              list[dict]

    def to_dict(self) -> dict:
        return {
            "total_jobs":           self.total_jobs,
            "migrate_count":        self.migrate_count,
            "consolidate_count":    self.consolidate_count,
            "deprecate_count":      self.deprecate_count,
            "eliminate_count":      self.eliminate_count,
            "duplicate_groups":     self.duplicate_groups,
            "total_saving_days":    self.total_saving_days,
            "rationalization_rate": round(self.rationalization_rate, 1),
            "migration_waves":      self.migration_waves,
            "findings":             self.findings,
        }

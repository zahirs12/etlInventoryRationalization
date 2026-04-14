"""
agents/rationalization_agent.py
================================
RationalizationAgent — identifies duplicate, redundant, and obsolete ETL jobs
for portfolio rationalization before migration.

Overview
--------
This agent sits between ``ComplexityScorerAgent`` and ``EnrichmentAgent`` in the
pipeline.  It analyses the **entire parsed job portfolio as a whole** (cross-job
analysis) rather than each job in isolation.

It implements the Gartner TIME framework adapted for ETL portfolios:

+--------------+-------------------------------------------------------------+
| Decision     | Criteria                                                    |
+==============+=============================================================+
| MIGRATE      | Unique logic, active consumers, non-zero business value     |
+--------------+-------------------------------------------------------------+
| CONSOLIDATE  | Near-duplicate of another job — merge into one pipeline     |
+--------------+-------------------------------------------------------------+
| DEPRECATE    | No downstream consumers detected, may be inactive           |
+--------------+-------------------------------------------------------------+
| ELIMINATE    | Proven obsolete: pass-through / empty / shadowed / orphan   |
+--------------+-------------------------------------------------------------+

Detection Pipeline (all deterministic, no LLM)
-----------------------------------------------
Phase 1 — Transformation Fingerprinting
    SHA-256 hash of normalised stage-type sequence per job.
    Identical hashes → exact duplicates.

Phase 2 — Structural Similarity (Jaccard)
    For every job pair, compute weighted Jaccard similarity across:
    * Source table sets       (weight 0.35)
    * Target table sets       (weight 0.35)
    * Stage-type multisets    (weight 0.30)
    Pairs above DUPLICATE_THRESHOLD (0.80) → duplicate candidates.

Phase 3 — Dependency Graph Construction
    Build a directed graph: job A → job B if A's target tables overlap
    with B's source tables.  Used for:
    * Downstream consumer detection (jobs with in-degree = 0)
    * Migration wave ordering (topological sort)

Phase 4 — Obsolescence Signal Detection
    Six signal types:
    a) no_downstream   — target tables never consumed by another job
    b) pass_through    — zero transformation stages (pure connector chain)
    c) shadowed        — another job produces the same targets with more logic
    d) empty           — < 2 stages and no SQL/expressions
    e) superseded      — structurally identical to a higher-complexity job
    f) naming_pattern  — job name contains _OLD, _BAK, _DEP, _TEST, _COPY, _V1

Phase 5 — LLM Enrichment
    The deterministic findings are sent to the LLM for:
    * Business context interpretation
    * Final decision validation
    * Specific migration notes per job
    * Rewrite recommendations for consolidation candidates

Output
------
* ``ctx.rationalization_findings`` — list[RationalizationFinding] (written to extra)
* ``output/<run_id>/RationalizationAgent.json`` — full agent output
* ``output/<run_id>/rationalization_summary.json`` — portfolio summary
* ``output/<run_id>/rationalization_inventory.xlsx`` — Excel workbook
* ``output/<run_id>/rationalization_report.html`` — interactive dashboard
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from agents.base import BaseAgent
from core.models import ParsedJob, PipelineContext
from prompts.templates import RATIONALIZATION_ENRICHMENT_SYSTEM, build_rationalization_prompt
from models.rationalization import (
    DuplicateGroup,
    DuplicateType,
    ObsolescenceSignal,
    RationalizationDecision,
    RationalizationFinding,
    RationalizationSummary,
    SimilarityScore,
)

logger = logging.getLogger(__name__)

# ── Thresholds ────────────────────────────────────────────────────────────────

#: Jaccard similarity above which two jobs are treated as duplicates.
DUPLICATE_THRESHOLD: float = 0.80

#: Jaccard similarity in [NEAR_DUP_LOW, DUPLICATE_THRESHOLD) → near-duplicate.
NEAR_DUP_LOW_THRESHOLD: float = 0.60

#: Job name suffixes that indicate a deprecated/backup copy.
DEPRECATED_NAME_PATTERNS: list[str] = [
    r"_OLD$", r"_BAK$", r"_BKP$", r"_BACKUP$",
    r"_DEP(RECATED)?$", r"_RETIRED$", r"_DECOM(MISSIONED)?$",
    r"_TEST$", r"_DEV$", r"_TEMP$", r"_TMP$",
    r"_COPY\d*$", r"_COPY_OF_",
    r"_V\d+$", r"_VERSION\d+$",
    r"_OLD_\d{4}$",  # e.g. _OLD_2022
]

#: Stage types that count as connectors (not transformations).
CONNECTOR_STAGE_TYPES: set[str] = {
    "SequentialFileStage", "DataSet", "OracleConnectorPX", "DB2ConnectorPX",
    "TeradataConnectorPX", "NetezzaConnectorPX", "ODBCConnectorPX", "JDBCConnectorPX",
    "SnowflakeConnectorPX", "BigQueryConnectorPX", "S3ConnectorPX",
    "KafkaConnectorPX", "MQConnectorPX", "JMSConnectorPX",
    "RestConnectorPX", "WebServicesStagePX",
    "input_file", "output_file", "input_table", "output_table",  # Ab Initio
    "ReadFromBigQuery", "WriteToBigQuery", "ReadFromText", "WriteToText",  # Beam
}

# ── LLM prompt for rationalization enrichment ─────────────────────────────────

RATIONALIZATION_SYSTEM = """
You are a Senior ETL Architect and Migration Strategist with deep expertise in
IBM DataStage, Ab Initio, Apache Beam, and Apache Airflow portfolio rationalization.

You apply the Gartner TIME framework adapted for ETL:
  MIGRATE     — Unique logic, active downstream consumers, non-zero business value
  CONSOLIDATE — Near-duplicate that can be merged with a partner job
  DEPRECATE   — No active downstream consumers; confirm before decommissioning
  ELIMINATE   — Provably obsolete: pass-through / empty / superseded

You receive a JSON array of deterministic rationalization findings with evidence.
For each finding, you must:
1. VALIDATE or OVERRIDE the deterministic decision (state your reasoning if overriding)
2. Add a clear RATIONALE (2-3 sentences: business impact, technical evidence, recommendation)
3. Provide MIGRATION_NOTES (specific technical guidance for the engineer who acts on this)
4. Assign a MIGRATION_WAVE (1=migrate first, 2=standard wave, 3=later, 4=last/decommission)

Return ONLY a valid JSON array with these ADDITIONAL fields per finding:
{
  "job_name": "string (unchanged)",
  "validated_decision": "Migrate|Consolidate|Deprecate|Eliminate",
  "rationale": "2-3 sentence explanation",
  "migration_notes": "specific technical guidance",
  "migration_wave": integer 1-4,
  "confidence_adjustment": integer -20 to +20 (adjust original confidence),
  "consolidation_target": "job_name to consolidate into (if decision=Consolidate, else null)"
}

DECISION GUIDELINES:
- MIGRATE: unique stage types + active downstream + complex logic → priority migration
- CONSOLIDATE: Jaccard ≥ 0.80 + same targets + lower complexity → merge into primary
- DEPRECATE: no downstream detected but cannot confirm from code alone → watchlist
- ELIMINATE: is_pass_through=true OR empty=true OR naming_pattern=true → safe to remove
- When in doubt between DEPRECATE and ELIMINATE: prefer DEPRECATE (safer)

Return ONLY the JSON array starting with [.
""".strip()


# ── Main agent class ──────────────────────────────────────────────────────────

class RationalizationAgent(BaseAgent):
    """
    Portfolio-level ETL rationalization agent.

    Implements a six-phase analysis pipeline:
      1. Transformation fingerprinting (SHA-256)
      2. Pairwise Jaccard similarity scoring
      3. Duplicate group clustering
      4. Dependency graph construction
      5. Obsolescence signal detection
      6. LLM enrichment and final decision

    No LLM is used in phases 1-5 — all analysis is deterministic and
    reproducible for the same input portfolio.
    """

    name = "RationalizationAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Run the full rationalization pipeline on all parsed jobs.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.parsed_jobs`` and
            ``ctx.complexity_results``.  Writes rationalization findings
            to ``ctx.extra["rationalization_findings"]``.

        Returns
        -------
        dict
            Agent output JSON: counts by decision, duplicate groups,
            total saving estimate, output file paths.
        """
        jobs = ctx.parsed_jobs
        if not jobs:
            self.obs.log_app("No parsed jobs — skipping rationalization",
                             level="WARNING", job_id=ctx.job_id, agent=self.name)
            return {"skipped": True, "reason": "no_parsed_jobs"}

        self.obs.log_app(f"Starting rationalization analysis on {len(jobs)} jobs",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Phase 1: Transformation fingerprints ──────────────────────
        fingerprints = self._compute_fingerprints(jobs)
        self.obs.log_app(f"  Phase 1: {len(set(fingerprints.values()))} unique fingerprints",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Phase 2: Pairwise Jaccard similarity ───────────────────────
        similarity_matrix = self._compute_similarity_matrix(jobs)
        self.obs.log_app(f"  Phase 2: {len(similarity_matrix)} job pairs scored",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Phase 3: Duplicate group clustering ────────────────────────
        duplicate_groups = self._cluster_duplicates(jobs, similarity_matrix, fingerprints)
        self.obs.log_app(f"  Phase 3: {len(duplicate_groups)} duplicate group(s) found",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Phase 4: Dependency graph ──────────────────────────────────
        dep_graph = self._build_dependency_graph(jobs)
        self.obs.log_app(f"  Phase 4: dependency graph built ({len(dep_graph['edges'])} edges)",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Phase 5: Obsolescence signals ─────────────────────────────
        signals = self._detect_obsolescence(jobs, dep_graph, duplicate_groups)
        self.obs.log_app(f"  Phase 5: {len(signals)} obsolescence signal(s) detected",
                         level="INFO", job_id=ctx.job_id, agent=self.name)

        # ── Build preliminary findings (deterministic) ─────────────────
        findings = self._build_findings(
            jobs, fingerprints, similarity_matrix,
            duplicate_groups, dep_graph, signals,
            ctx.complexity_results,
        )

        # ── Phase 6: LLM enrichment ────────────────────────────────────
        findings = self._enrich_with_llm(findings, ctx)

        # ── Compile summary ────────────────────────────────────────────
        summary = self._compile_summary(findings, duplicate_groups)

        # ── Write outputs ──────────────────────────────────────────────
        out_dir = Path(ctx.output_dir) / ctx.run_id
        out_dir.mkdir(parents=True, exist_ok=True)
        written = self._write_outputs(findings, summary, duplicate_groups, out_dir)

        # Store in context for downstream agents (e.g. ReportAgent and EnrichmentAgent)
        ctx.rationalization_results = {
            "findings": [f.to_dict() for f in findings],
            "summary":  summary.to_dict(),
        }

        self.obs.log_app(
            f"  Rationalization complete: "
            f"migrate={summary.migrate_count} "
            f"consolidate={summary.consolidate_count} "
            f"deprecate={summary.deprecate_count} "
            f"eliminate={summary.eliminate_count} "
            f"saving≈{summary.total_saving_days}d",
            level="INFO", job_id=ctx.job_id, agent=self.name,
        )

        return {
            "total_jobs":          summary.total_jobs,
            "migrate_count":       summary.migrate_count,
            "consolidate_count":   summary.consolidate_count,
            "deprecate_count":     summary.deprecate_count,
            "eliminate_count":     summary.eliminate_count,
            "duplicate_groups":    len(duplicate_groups),
            "total_saving_days":   summary.total_saving_days,
            "rationalization_rate":summary.rationalization_rate,
            "files_written":       written,
        }

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 1 — Transformation fingerprinting
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _compute_fingerprints(self, jobs: list[ParsedJob]) -> dict[str, str]:
        """
        Compute a SHA-256 fingerprint for each job's transformation logic.

        The fingerprint is based on:
        * Sorted, normalised stage-type sequence (case-insensitive, whitespace-stripped)
        * Source table set (sorted)
        * Target table set (sorted)

        Two jobs with identical fingerprints are **exact duplicates** regardless
        of job name or file path.

        Parameters
        ----------
        jobs:
            List of parsed jobs.

        Returns
        -------
        dict[str, str]
            Maps job_name → 16-char hex fingerprint.
        """
        fingerprints: dict[str, str] = {}
        for job in jobs:
            # Normalise stage types: lowercase, strip whitespace, sort
            stage_seq = "|".join(sorted(
                t.lower().strip()
                for t in job.component_types.keys()
            ))
            # Normalise table names: lowercase, strip schema prefix, sort
            src = "|".join(sorted(t.lower().split(".")[-1] for t in job.source_objects))
            tgt = "|".join(sorted(t.lower().split(".")[-1] for t in job.target_objects))

            raw = f"{stage_seq}::{src}::{tgt}"
            fingerprints[job.job_name] = hashlib.sha256(raw.encode()).hexdigest()[:16]
        return fingerprints

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 2 — Pairwise Jaccard similarity
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _compute_similarity_matrix(
        self, jobs: list[ParsedJob]
    ) -> dict[tuple[str, str], SimilarityScore]:
        """
        Compute pairwise Jaccard similarity scores for all job pairs.

        Only upper-triangle pairs are computed (symmetry); the matrix is
        keyed by (job_a, job_b) where job_a < job_b alphabetically.

        Parameters
        ----------
        jobs:
            List of parsed jobs.

        Returns
        -------
        dict[tuple[str,str], SimilarityScore]
            Pairwise similarity scores for all pairs above NEAR_DUP_LOW_THRESHOLD.
        """
        matrix: dict[tuple[str, str], SimilarityScore] = {}
        n = len(jobs)

        for i in range(n):
            for j in range(i + 1, n):
                a, b = jobs[i], jobs[j]
                score = self._jaccard_score(a, b)
                if score.combined_score >= NEAR_DUP_LOW_THRESHOLD:
                    key = tuple(sorted([a.job_name, b.job_name]))  # type: ignore[assignment]
                    matrix[key] = score

        return matrix

    @staticmethod
    def _jaccard(set_a: set, set_b: set) -> float:
        """Compute Jaccard similarity between two sets."""
        if not set_a and not set_b:
            return 1.0   # both empty → identical
        if not set_a or not set_b:
            return 0.0
        intersection = len(set_a & set_b)
        union        = len(set_a | set_b)
        return intersection / union if union > 0 else 0.0

    def _jaccard_score(self, a: ParsedJob, b: ParsedJob) -> SimilarityScore:
        """
        Compute a weighted Jaccard similarity score between jobs *a* and *b*.

        Weights:
          source tables  0.35  (reading from the same data is a strong signal)
          target tables  0.35  (writing to the same data is the strongest signal)
          stage types    0.30  (same transformation building blocks)
        """
        src_j = self._jaccard(
            {t.lower().split(".")[-1] for t in a.source_objects},
            {t.lower().split(".")[-1] for t in b.source_objects},
        )
        tgt_j = self._jaccard(
            {t.lower().split(".")[-1] for t in a.target_objects},
            {t.lower().split(".")[-1] for t in b.target_objects},
        )
        stg_j = self._jaccard(
            set(a.component_types.keys()),
            set(b.component_types.keys()),
        )
        combined = 0.35 * src_j + 0.35 * tgt_j + 0.30 * stg_j

        # Classify duplicate type from similarity profile
        if combined >= 0.95:
            dtype = DuplicateType.EXACT
        elif tgt_j >= 0.90 and src_j >= 0.80:
            dtype = DuplicateType.STRUCTURAL
        elif tgt_j >= 0.90 and src_j < 0.60:
            dtype = DuplicateType.SHADOW_COPY
        elif combined >= DUPLICATE_THRESHOLD:
            dtype = DuplicateType.NEAR_DUPLICATE
        else:
            dtype = None

        return SimilarityScore(
            source_jaccard     = round(src_j, 3),
            target_jaccard     = round(tgt_j, 3),
            stage_type_jaccard = round(stg_j, 3),
            combined_score     = round(combined, 3),
            duplicate_type     = dtype,
        )

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 3 — Duplicate group clustering
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _cluster_duplicates(
        self,
        jobs: list[ParsedJob],
        matrix: dict[tuple[str, str], SimilarityScore],
        fingerprints: dict[str, str],
    ) -> list[DuplicateGroup]:
        """
        Cluster jobs into duplicate groups using Union-Find.

        Two jobs are connected if their combined Jaccard score ≥ DUPLICATE_THRESHOLD
        or if their fingerprints are identical.  Connected components form groups.
        The primary job in each group is the one with the highest component_count
        (most complex → most likely to be the "master" version).

        Parameters
        ----------
        jobs:
            List of parsed jobs.
        matrix:
            Pairwise similarity matrix (Phase 2 output).
        fingerprints:
            Transformation fingerprints (Phase 1 output).

        Returns
        -------
        list[DuplicateGroup]
            One group per duplicate cluster (groups with ≥ 2 members only).
        """
        # Build job lookup by name
        job_map = {j.job_name: j for j in jobs}

        # Union-Find data structure
        parent: dict[str, str] = {j.job_name: j.job_name for j in jobs}

        def find(x: str) -> str:
            while parent[x] != x:
                parent[x] = parent[parent[x]]  # path compression
                x = parent[x]
            return x

        def union(x: str, y: str) -> None:
            parent[find(x)] = find(y)

        # Connect pairs above duplicate threshold
        for (a, b), score in matrix.items():
            if score.combined_score >= DUPLICATE_THRESHOLD:
                union(a, b)

        # Connect pairs with identical fingerprints
        fp_groups: dict[str, list[str]] = defaultdict(list)
        for name, fp in fingerprints.items():
            fp_groups[fp].append(name)
        for fp_members in fp_groups.values():
            for k in range(1, len(fp_members)):
                union(fp_members[0], fp_members[k])

        # Collect connected components
        components: dict[str, list[str]] = defaultdict(list)
        for j in jobs:
            components[find(j.job_name)].append(j.job_name)

        groups: list[DuplicateGroup] = []
        for root, members in components.items():
            if len(members) < 2:
                continue

            # Primary = highest component_count (most developed version)
            primary = max(members, key=lambda n: job_map[n].component_count)
            duplicates = [m for m in members if m != primary]

            # Best pairwise score for the group representative pair
            best_score = 0.0
            best_dtype = DuplicateType.NEAR_DUPLICATE
            for dup in duplicates:
                key = tuple(sorted([primary, dup]))  # type: ignore[assignment]
                if key in matrix:
                    s = matrix[key]
                    if s.combined_score > best_score:
                        best_score = s.combined_score
                        if s.duplicate_type:
                            best_dtype = s.duplicate_type

            # Check for exact fingerprint match
            if len({fingerprints[m] for m in members}) == 1:
                best_dtype = DuplicateType.EXACT

            # Evidence list
            evidence = [
                f"Combined Jaccard similarity: {best_score:.2f}",
                f"Source table overlap: {matrix.get(tuple(sorted([primary, duplicates[0]])), SimilarityScore()).source_jaccard:.2f}",  # noqa
                f"Target table overlap: {matrix.get(tuple(sorted([primary, duplicates[0]])), SimilarityScore()).target_jaccard:.2f}",  # noqa
                f"Stage-type overlap:   {matrix.get(tuple(sorted([primary, duplicates[0]])), SimilarityScore()).stage_type_jaccard:.2f}",  # noqa
            ]
            if len({fingerprints[m] for m in members}) == 1:
                evidence.append("Identical transformation fingerprints (SHA-256)")

            # Saving estimate: 3 days per duplicate eliminated (industry baseline)
            saving_days = len(duplicates) * 3

            group_id = hashlib.md5(",".join(sorted(members)).encode()).hexdigest()[:8]
            groups.append(DuplicateGroup(
                group_id                  = group_id,
                jobs                      = sorted(members),
                primary_job               = primary,
                duplicate_jobs            = duplicates,
                duplicate_type            = best_dtype,
                similarity_score          = best_score,
                consolidation_saving_days = saving_days,
                evidence                  = evidence,
            ))

        return groups

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 4 — Dependency graph
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _build_dependency_graph(self, jobs: list[ParsedJob]) -> dict:
        """
        Build a directed dependency graph across all jobs.

        An edge A → B exists when A's target tables overlap with B's source
        tables (A produces data that B consumes).

        Also computes:
        * ``downstream`` dict: job_name → set of job names that consume its outputs
        * ``upstream`` dict: job_name → set of job names it depends on
        * ``no_downstream`` set: jobs with zero downstream consumers

        Parameters
        ----------
        jobs:
            List of parsed jobs.

        Returns
        -------
        dict
            Keys: ``edges``, ``downstream``, ``upstream``, ``no_downstream``.
        """
        # Normalised target → job producer map
        target_to_producer: dict[str, list[str]] = defaultdict(list)
        for job in jobs:
            for tbl in job.target_objects:
                target_to_producer[tbl.lower().split(".")[-1]].append(job.job_name)

        downstream: dict[str, set[str]] = {j.job_name: set() for j in jobs}
        upstream:   dict[str, set[str]] = {j.job_name: set() for j in jobs}
        edges: list[tuple[str, str]] = []

        for job in jobs:
            for src_tbl in job.source_objects:
                tbl_norm = src_tbl.lower().split(".")[-1]
                for producer in target_to_producer.get(tbl_norm, []):
                    if producer != job.job_name:
                        downstream[producer].add(job.job_name)
                        upstream[job.job_name].add(producer)
                        edges.append((producer, job.job_name))

        # Jobs with no downstream consumers
        no_downstream = {
            j.job_name for j in jobs
            if not downstream[j.job_name]
        }

        return {
            "edges":         edges,
            "downstream":    {k: sorted(v) for k, v in downstream.items()},
            "upstream":      {k: sorted(v) for k, v in upstream.items()},
            "no_downstream": no_downstream,
        }

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 5 — Obsolescence signal detection
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _detect_obsolescence(
        self,
        jobs: list[ParsedJob],
        dep_graph: dict,
        duplicate_groups: list[DuplicateGroup],
    ) -> dict[str, list[ObsolescenceSignal]]:
        """
        Detect obsolescence signals for each job across six signal types.

        Parameters
        ----------
        jobs:
            List of parsed jobs.
        dep_graph:
            Dependency graph from Phase 4.
        duplicate_groups:
            Duplicate groups from Phase 3.

        Returns
        -------
        dict[str, list[ObsolescenceSignal]]
            Maps job_name → list of detected signals.
        """
        signals: dict[str, list[ObsolescenceSignal]] = defaultdict(list)

        # Build set of jobs that are duplicates (not primary)
        duplicate_job_names: set[str] = set()
        primary_for: dict[str, str] = {}   # dup_job → primary_job
        for grp in duplicate_groups:
            for dup in grp.duplicate_jobs:
                duplicate_job_names.add(dup)
                primary_for[dup] = grp.primary_job

        job_map = {j.job_name: j for j in jobs}

        for job in jobs:
            jn = job.job_name

            # ── Signal 1: No downstream consumers ─────────────────────
            if jn in dep_graph["no_downstream"]:
                # Skip sinks/loads — they're supposed to have no downstream
                is_likely_sink = any(
                    t.lower() in jn.lower()
                    for t in ["load", "load_", "sink", "write", "output", "export", "publish"]
                )
                confidence = 55 if is_likely_sink else 75
                signals[jn].append(ObsolescenceSignal(
                    job_name    = jn,
                    signal_type = "no_downstream",
                    description = (
                        f"No other job reads from {jn}'s target tables "
                        f"({', '.join(job.target_objects[:3]) or 'none detected'})."
                    ),
                    confidence  = confidence,
                    supporting_evidence = [
                        f"Target tables: {', '.join(job.target_objects[:5]) or 'none'}",
                        "No cross-job dependency detected to these targets",
                    ],
                ))

            # ── Signal 2: Pass-through (zero transformations) ──────────
            transform_count = sum(
                cnt for stype, cnt in job.component_types.items()
                if stype not in CONNECTOR_STAGE_TYPES
            )
            if transform_count == 0 and job.component_count > 0:
                signals[jn].append(ObsolescenceSignal(
                    job_name    = jn,
                    signal_type = "pass_through",
                    description = (
                        f"{jn} has {job.component_count} stages but "
                        f"zero transformation stages — it is a pure data copy."
                    ),
                    confidence  = 90,
                    supporting_evidence = [
                        f"All {job.component_count} stages are connector/I-O types",
                        f"Stage types: {', '.join(list(job.component_types.keys())[:5])}",
                        "Databricks Auto Loader or COPY INTO replaces pure copy jobs",
                    ],
                ))

            # ── Signal 3: Shadowed by a duplicate ──────────────────────
            if jn in duplicate_job_names:
                primary = primary_for[jn]
                primary_job = job_map.get(primary)
                signals[jn].append(ObsolescenceSignal(
                    job_name    = jn,
                    signal_type = "shadowed",
                    description = (
                        f"{jn} is shadowed by {primary}, which produces the same "
                        f"outputs with {'more' if primary_job and primary_job.component_count > job.component_count else 'equivalent'} transformation logic."
                    ),
                    confidence  = 85,
                    supporting_evidence = [
                        f"Primary job: {primary}",
                        f"Primary component count: {primary_job.component_count if primary_job else '?'} "
                        f"vs this job: {job.component_count}",
                        "Recommend: consolidate into primary and retire this job",
                    ],
                ))

            # ── Signal 4: Empty / trivial job ──────────────────────────
            if (job.component_count < 2
                    and not job.sql_snippets
                    and not job.expressions):
                signals[jn].append(ObsolescenceSignal(
                    job_name    = jn,
                    signal_type = "empty",
                    description = (
                        f"{jn} has fewer than 2 stages, no SQL, and no expressions "
                        f"— it carries no meaningful business logic."
                    ),
                    confidence  = 92,
                    supporting_evidence = [
                        f"Stage count: {job.component_count}",
                        "No embedded SQL detected",
                        "No transformation expressions detected",
                    ],
                ))

            # ── Signal 5: Superseded by naming pattern ─────────────────
            name_upper = jn.upper()
            for pattern in DEPRECATED_NAME_PATTERNS:
                if re.search(pattern, name_upper):
                    signals[jn].append(ObsolescenceSignal(
                        job_name    = jn,
                        signal_type = "naming_pattern",
                        description = (
                            f"Job name '{jn}' matches a deprecated/backup naming "
                            f"pattern (pattern: {pattern}), indicating it was "
                            f"intentionally marked as obsolete."
                        ),
                        confidence  = 80,
                        supporting_evidence = [
                            f"Matched pattern: {pattern}",
                            "Common patterns: _OLD, _BAK, _DEP, _TEST, _COPY, _V1",
                            "Recommend: verify with business owner before elimination",
                        ],
                    ))
                    break

            # ── Signal 6: Superseded by version (same base name, higher ver) ──
            # e.g. CUST_LOAD_V1 when CUST_LOAD_V2 also exists
            ver_match = re.search(r'_V(\d+)$', name_upper)
            if ver_match:
                ver_num = int(ver_match.group(1))
                base    = jn[:ver_match.start()]
                # Look for a higher-versioned sibling
                for other_job in jobs:
                    other_match = re.search(r'_V(\d+)$', other_job.job_name.upper())
                    if (other_match
                            and other_job.job_name.upper()[:other_match.start()] == base.upper()
                            and int(other_match.group(1)) > ver_num):
                        signals[jn].append(ObsolescenceSignal(
                            job_name    = jn,
                            signal_type = "superseded",
                            description = (
                                f"{jn} (version {ver_num}) is superseded by "
                                f"{other_job.job_name} (version {int(other_match.group(1))})."
                            ),
                            confidence  = 88,
                            supporting_evidence = [
                                f"Higher version: {other_job.job_name}",
                                f"This version: {ver_num}",
                                "Only the latest version should be migrated",
                            ],
                        ))
                        break

        return dict(signals)

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Build preliminary findings (deterministic — no LLM)
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _build_findings(
        self,
        jobs:             list[ParsedJob],
        fingerprints:     dict[str, str],
        matrix:           dict,
        duplicate_groups: list[DuplicateGroup],
        dep_graph:        dict,
        signals:          dict[str, list[ObsolescenceSignal]],
        complexity:       dict,
    ) -> list[RationalizationFinding]:
        """
        Build a preliminary ``RationalizationFinding`` for every job using
        only the deterministic analysis from Phases 1-5.

        Parameters
        ----------
        jobs / fingerprints / matrix / duplicate_groups / dep_graph / signals / complexity:
            Outputs of Phases 1-5 and the complexity scorer.

        Returns
        -------
        list[RationalizationFinding]
            One finding per job, sorted: Eliminate → Consolidate → Deprecate → Migrate.
        """
        # Build fast lookups
        dup_group_for:   dict[str, DuplicateGroup] = {}
        nearest_dup_for: dict[str, str]            = {}
        for grp in duplicate_groups:
            for member in grp.jobs:
                dup_group_for[member] = grp
            for dup in grp.duplicate_jobs:
                nearest_dup_for[dup] = grp.primary_job
            # Also give the primary its nearest duplicate
            if grp.duplicate_jobs:
                nearest_dup_for[grp.primary_job] = grp.duplicate_jobs[0]

        findings: list[RationalizationFinding] = []

        for job in jobs:
            jn         = job.job_name
            job_signals = signals.get(jn, [])
            grp         = dup_group_for.get(jn)
            cr          = complexity.get(jn, {})
            is_primary  = grp is not None and grp.primary_job == jn
            is_dup      = grp is not None and not is_primary

            # ── Determine decision ─────────────────────────────────────
            decision, confidence, rationale = self._decide(
                job, job_signals, grp, is_primary, is_dup,
                dep_graph, cr,
            )

            # ── Compute similarity scores ──────────────────────────────
            sim_score  = 0.0
            dup_type   = None
            nearest    = nearest_dup_for.get(jn)
            if nearest:
                key = tuple(sorted([jn, nearest]))  # type: ignore[assignment]
                if key in matrix:
                    sim_score = matrix[key].combined_score
                    dup_type  = matrix[key].duplicate_type

            # ── Migration wave ─────────────────────────────────────────
            wave = self._assign_wave(decision, cr, dep_graph, jn)

            # ── Saving estimate ────────────────────────────────────────
            saving = 0
            if decision == RationalizationDecision.ELIMINATE:
                saving = max(1, job.component_count // 3)
            elif decision == RationalizationDecision.CONSOLIDATE and grp:
                saving = grp.consolidation_saving_days // max(1, len(grp.duplicate_jobs))
            elif decision == RationalizationDecision.DEPRECATE:
                saving = 2

            findings.append(RationalizationFinding(
                job_name              = jn,
                decision              = decision,
                rationale             = rationale,
                confidence            = confidence,
                duplicate_group_id    = grp.group_id if grp else None,
                duplicate_type        = dup_type,
                similarity_score      = sim_score,
                nearest_duplicate     = nearest,
                obsolescence_signals  = job_signals,
                downstream_consumers  = dep_graph["downstream"].get(jn, []),
                upstream_dependencies = dep_graph["upstream"].get(jn, []),
                is_pass_through       = any(s.signal_type == "pass_through" for s in job_signals),
                has_no_downstream     = jn in dep_graph["no_downstream"],
                is_shadowed           = any(s.signal_type == "shadowed" for s in job_signals),
                migration_wave        = wave,
                estimated_saving_days = saving,
            ))

        # Sort: Eliminate first, then Consolidate, Deprecate, Migrate
        order = {
            RationalizationDecision.ELIMINATE:   0,
            RationalizationDecision.CONSOLIDATE: 1,
            RationalizationDecision.DEPRECATE:   2,
            RationalizationDecision.MIGRATE:     3,
        }
        findings.sort(key=lambda f: (order[f.decision], f.job_name))
        return findings

    def _decide(
        self,
        job:        ParsedJob,
        job_signals: list[ObsolescenceSignal],
        grp:        Optional[DuplicateGroup],
        is_primary: bool,
        is_dup:     bool,
        dep_graph:  dict,
        cr:         dict,
    ) -> tuple[RationalizationDecision, int, str]:
        """
        Apply deterministic decision rules to produce a preliminary decision.

        Decision priority (highest first):
          1. ELIMINATE — empty, pass-through, naming-pattern, or superseded signal ≥ 80%
          2. CONSOLIDATE — is a non-primary duplicate
          3. DEPRECATE — no downstream AND ≥ 1 obsolescence signal
          4. MIGRATE — everything else (unique and active)

        Returns
        -------
        tuple[decision, confidence, rationale]
        """
        # Rule 1: Eliminate — strong obsolescence signals
        eliminate_signals = [
            s for s in job_signals
            if s.signal_type in ("empty", "pass_through", "naming_pattern", "superseded")
            and s.confidence >= 80
        ]
        if eliminate_signals:
            primary_sig = eliminate_signals[0]
            return (
                RationalizationDecision.ELIMINATE,
                min(95, primary_sig.confidence + 5),
                (
                    f"Job '{job.job_name}' is a strong elimination candidate. "
                    f"{primary_sig.description} "
                    f"Eliminating this job removes it from the migration scope, "
                    f"saving approximately {max(1, job.component_count // 3)} person-days."
                ),
            )

        # Rule 2: Consolidate — non-primary duplicate
        if is_dup and grp:
            return (
                RationalizationDecision.CONSOLIDATE,
                80,
                (
                    f"Job '{job.job_name}' is a near-duplicate of '{grp.primary_job}' "
                    f"(combined Jaccard={grp.similarity_score:.2f}, type={grp.duplicate_type.value}). "
                    f"Consolidating into '{grp.primary_job}' and retiring this job "
                    f"saves ~{grp.consolidation_saving_days // max(1,len(grp.duplicate_jobs))} person-days."
                ),
            )

        # Rule 3: Deprecate — no downstream + some obsolescence signal
        no_ds_signal = [s for s in job_signals if s.signal_type == "no_downstream"]
        if no_ds_signal and job_signals:
            return (
                RationalizationDecision.DEPRECATE,
                65,
                (
                    f"Job '{job.job_name}' has no detected downstream consumers and "
                    f"{len(job_signals)} obsolescence signal(s). "
                    f"Place on the deprecation watchlist and confirm with business owners "
                    f"before decommissioning."
                ),
            )

        # Rule 4: Migrate — unique and active
        tier = cr.get("tier", "Unknown")
        return (
            RationalizationDecision.MIGRATE,
            82,
            (
                f"Job '{job.job_name}' appears unique and active. "
                f"Complexity tier: {tier}. "
                f"No duplicate or strong obsolescence signals detected. "
                f"Proceed with 1-to-1 migration to Databricks PySpark."
            ),
        )

    @staticmethod
    def _assign_wave(
        decision: RationalizationDecision,
        cr:       dict,
        dep_graph: dict,
        job_name: str,
    ) -> int:
        """
        Assign a migration wave number (1=first, 4=eliminate).

        Wave assignment logic:
          Wave 4 — Eliminate
          Wave 3 — Deprecate
          Wave 2 — Consolidate (migrate primary, retire duplicate)
          Wave 1 — Migrate + Simple complexity + no upstream deps
          Wave 2 — Migrate + Medium/Complex + has upstreams
        """
        if decision == RationalizationDecision.ELIMINATE:
            return 4
        if decision == RationalizationDecision.DEPRECATE:
            return 3
        if decision == RationalizationDecision.CONSOLIDATE:
            return 2

        # MIGRATE: wave based on complexity and upstream count
        tier = cr.get("tier", "Simple")
        upstreams = len(dep_graph.get("upstream", {}).get(job_name, []))
        if tier == "Simple" and upstreams == 0:
            return 1
        if tier in ("Medium", "Complex"):
            return 2
        return 3  # Very Complex or many upstreams → late wave

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Phase 6 — LLM enrichment
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _enrich_with_llm(
        self,
        findings: list[RationalizationFinding],
        ctx:      PipelineContext,
    ) -> list[RationalizationFinding]:
        """
        Send findings to the LLM for validation and enrichment.

        Processes in batches of 8 to stay within context limits.
        Falls back to the deterministic finding on any LLM failure.

        Parameters
        ----------
        findings:
            Preliminary deterministic findings.
        ctx:
            Pipeline context (provides job_id and gw for LLM calls).

        Returns
        -------
        list[RationalizationFinding]
            Enriched findings with ``llm_recommendation`` and
            ``llm_migration_notes`` populated.
        """
        BATCH = 8
        batches = [findings[i:i+BATCH] for i in range(0, len(findings), BATCH)]

        for batch_idx, batch in enumerate(batches, 1):
            # Build a concise payload for the LLM
            payload = [
                {
                    "job_name":            f.job_name,
                    "preliminary_decision":f.decision.value,
                    "confidence":          f.confidence,
                    "is_pass_through":     f.is_pass_through,
                    "has_no_downstream":   f.has_no_downstream,
                    "is_shadowed":         f.is_shadowed,
                    "similarity_score":    f.similarity_score,
                    "nearest_duplicate":   f.nearest_duplicate,
                    "signals": [
                        {"type": s.signal_type, "confidence": s.confidence,
                         "evidence": s.supporting_evidence[:2]}
                        for s in f.obsolescence_signals
                    ],
                    "downstream_count":    len(f.downstream_consumers),
                    "upstream_count":      len(f.upstream_dependencies),
                }
                for f in batch
            ]

            try:
                user_prompt = build_rationalization_prompt(json.dumps(payload, indent=2))
                llm_results = self._llm_json(RATIONALIZATION_ENRICHMENT_SYSTEM, user_prompt, ctx)

                if isinstance(llm_results, list) and len(llm_results) == len(batch):
                    for finding, llm in zip(batch, llm_results):
                        # Apply LLM decision override if provided
                        validated = llm.get("validated_decision", finding.decision.value)
                        try:
                            finding.decision = RationalizationDecision(validated)
                        except ValueError:
                            pass  # keep original if LLM returns invalid value

                        finding.llm_recommendation = llm.get("rationale", "")
                        finding.llm_migration_notes = llm.get("migration_notes", "")
                        finding.migration_wave = int(llm.get("migration_wave", finding.migration_wave))

                        # Apply confidence adjustment (clamped to 0-100)
                        adj = int(llm.get("confidence_adjustment", 0))
                        finding.confidence = max(0, min(100, finding.confidence + adj))

                        # Update rationale to prefer LLM version if richer
                        if finding.llm_recommendation and len(finding.llm_recommendation) > len(finding.rationale):
                            finding.rationale = finding.llm_recommendation

                    self.obs.log_app(
                        f"  LLM batch {batch_idx}/{len(batches)}: {len(batch)} findings enriched",
                        level="INFO", job_id=ctx.job_id, agent=self.name,
                    )
                else:
                    self.obs.log_app(
                        f"  LLM batch {batch_idx}: length mismatch — keeping deterministic",
                        level="WARNING", job_id=ctx.job_id, agent=self.name,
                    )

            except Exception as exc:
                self.obs.log_error(
                    f"LLM enrichment batch {batch_idx} failed: {exc}",
                    exc=exc, job_id=ctx.job_id, agent=self.name,
                )
                # Non-fatal: deterministic findings are still valid

        return findings

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Summary compilation
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    @staticmethod
    def _compile_summary(
        findings:         list[RationalizationFinding],
        duplicate_groups: list[DuplicateGroup],
    ) -> RationalizationSummary:
        """
        Compile a portfolio-level summary from individual findings.

        Parameters
        ----------
        findings:
            Per-job findings.
        duplicate_groups:
            Duplicate clusters.

        Returns
        -------
        RationalizationSummary
        """
        from collections import Counter
        counts = Counter(f.decision for f in findings)

        total        = len(findings)
        non_migrate  = total - counts[RationalizationDecision.MIGRATE]
        rat_rate     = (non_migrate / total * 100) if total > 0 else 0.0
        total_saving = sum(f.estimated_saving_days for f in findings)

        # Migration waves
        waves: dict[str, list[str]] = defaultdict(list)
        for f in findings:
            waves[str(f.migration_wave)].append(f.job_name)

        return RationalizationSummary(
            total_jobs           = total,
            migrate_count        = counts[RationalizationDecision.MIGRATE],
            consolidate_count    = counts[RationalizationDecision.CONSOLIDATE],
            deprecate_count      = counts[RationalizationDecision.DEPRECATE],
            eliminate_count      = counts[RationalizationDecision.ELIMINATE],
            duplicate_groups     = [
                {
                    "group_id":     g.group_id,
                    "primary":      g.primary_job,
                    "duplicates":   g.duplicate_jobs,
                    "type":         g.duplicate_type.value,
                    "similarity":   g.similarity_score,
                    "saving_days":  g.consolidation_saving_days,
                    "evidence":     g.evidence,
                }
                for g in duplicate_groups
            ],
            total_saving_days    = total_saving,
            rationalization_rate = round(rat_rate, 1),
            migration_waves      = dict(waves),
            findings             = [f.to_dict() for f in findings],
        )

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Output writers
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    def _write_outputs(
        self,
        findings:         list[RationalizationFinding],
        summary:          RationalizationSummary,
        duplicate_groups: list[DuplicateGroup],
        out_dir:          Path,
    ) -> list[str]:
        """Write all rationalization output files."""
        written: list[str] = []

        # 1. JSON summary
        p = out_dir / "rationalization_summary.json"
        p.write_text(json.dumps(summary.to_dict(), indent=2, default=str), encoding="utf-8")
        written.append(str(p))

        # 2. Detailed findings JSON
        p2 = out_dir / "rationalization_findings.json"
        p2.write_text(json.dumps([f.to_dict() for f in findings], indent=2, default=str), encoding="utf-8")
        written.append(str(p2))

        # 3. HTML dashboard
        html_path = out_dir / "rationalization_report.html"
        html_path.write_text(self._build_html(findings, summary, duplicate_groups), encoding="utf-8")
        written.append(str(html_path))

        # 4. Excel workbook
        try:
            xl_path = self._write_excel(findings, summary, duplicate_groups, out_dir)
            written.append(str(xl_path))
        except ImportError:
            self.obs.log_app("openpyxl not installed — skipping Excel output",
                             level="WARNING", agent=self.name)

        return written

    def _build_html(
        self,
        findings:         list[RationalizationFinding],
        summary:          RationalizationSummary,
        duplicate_groups: list[DuplicateGroup],
    ) -> str:
        """Build the rationalization HTML dashboard."""
        dec_css = {
            "Migrate":     'style="background:#1a472a;color:#69db7c"',
            "Consolidate": 'style="background:#1e3a5f;color:#74c0fc"',
            "Deprecate":   'style="background:#4a3800;color:#ffd43b"',
            "Eliminate":   'style="background:#5a1a1a;color:#ff6b6b"',
        }

        rows = ""
        for f in findings:
            dc = f.decision.value
            sig_list = ", ".join(s.signal_type for s in f.obsolescence_signals[:3])
            dup_info = f"{f.nearest_duplicate} ({f.similarity_score:.2f})" if f.nearest_duplicate else "—"
            rows += (
                f"<tr>"
                f'<td class="mono">{f.job_name}</td>'
                f'<td><span class="badge" {dec_css.get(dc,"")}>{dc}</span></td>'
                f"<td>{f.confidence}%</td>"
                f"<td>Wave {f.migration_wave}</td>"
                f"<td>{dup_info}</td>"
                f"<td><small>{sig_list}</small></td>"
                f"<td>{f.estimated_saving_days}d</td>"
                f"<td><small>{(f.llm_recommendation or f.rationale)[:140]}</small></td>"
                f"</tr>"
            )

        dup_rows = ""
        for g in duplicate_groups:
            dup_rows += (
                f"<tr>"
                f'<td class="mono">{g.primary_job}</td>'
                f'<td class="mono">{", ".join(g.duplicate_jobs)}</td>'
                f"<td>{g.duplicate_type.value}</td>"
                f"<td>{g.similarity_score:.2f}</td>"
                f"<td>{g.consolidation_saving_days}d</td>"
                f"<td><small>{'; '.join(g.evidence[:2])}</small></td>"
                f"</tr>"
            )

        return f"""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"/>
<title>ETL Rationalization Report</title>
<style>
:root{{--bg:#0d1117;--s:#161b22;--b:#30363d;--t:#e6edf3;--m:#8b949e;--a:#58a6ff;}}
*{{box-sizing:border-box;margin:0;padding:0;}}
body{{font-family:'Segoe UI',sans-serif;background:var(--bg);color:var(--t);padding:2rem;font-size:13px;}}
h1{{font-size:1.5rem;color:var(--a);margin-bottom:.3rem;}}
h2{{font-size:1.1rem;color:var(--a);margin:1.5rem 0 .5rem;}}
.meta{{color:var(--m);font-size:.78rem;margin-bottom:1.2rem;}}
.stats{{display:flex;gap:.8rem;flex-wrap:wrap;margin-bottom:1.2rem;}}
.stat{{background:var(--s);border:1px solid var(--b);border-radius:8px;padding:.7rem 1rem;min-width:110px;}}
.sv{{font-size:1.7rem;font-weight:700;color:var(--a);}}.sl{{font-size:.68rem;color:var(--m);text-transform:uppercase;}}
.saving{{color:#69db7c;font-weight:700;}}
input{{width:100%;padding:.5rem .8rem;margin-bottom:.8rem;background:var(--s);border:1px solid var(--b);border-radius:6px;color:var(--t);font-size:.82rem;}}
table{{width:100%;border-collapse:collapse;margin-bottom:2rem;}}
th{{background:var(--s);color:var(--m);font-weight:600;padding:.5rem .7rem;text-align:left;border-bottom:2px solid var(--b);cursor:pointer;font-size:.75rem;white-space:nowrap;}}
th:hover{{color:var(--a);}}
td{{padding:.45rem .7rem;border-bottom:1px solid var(--b);vertical-align:top;}}
tr:hover td{{background:rgba(88,166,255,.05);}}
.badge{{display:inline-block;padding:.15rem .5rem;border-radius:4px;font-size:.7rem;font-weight:700;}}
.mono{{font-family:monospace;font-size:.7rem;color:var(--m);}}
</style></head><body>
<h1>ETL Rationalization Report</h1>
<p class="meta">
  Total: {summary.total_jobs} jobs |
  Migrate: {summary.migrate_count} |
  Consolidate: {summary.consolidate_count} |
  Deprecate: {summary.deprecate_count} |
  Eliminate: {summary.eliminate_count} |
  Rationalization rate: {summary.rationalization_rate}% |
  <span class="saving">Estimated saving: {summary.total_saving_days} person-days</span>
</p>
<div class="stats">
  <div class="stat"><div class="sv">{summary.migrate_count}</div><div class="sl">Migrate</div></div>
  <div class="stat"><div class="sv">{summary.consolidate_count}</div><div class="sl">Consolidate</div></div>
  <div class="stat"><div class="sv">{summary.deprecate_count}</div><div class="sl">Deprecate</div></div>
  <div class="stat"><div class="sv">{summary.eliminate_count}</div><div class="sl">Eliminate</div></div>
  <div class="stat"><div class="sv saving">{summary.total_saving_days}d</div><div class="sl">Saving</div></div>
</div>

<h2>Job Rationalization Findings</h2>
<input type="text" id="q" placeholder="Search jobs, decisions, signals..."/>
<table id="t">
<thead><tr>
  <th onclick="s(0)">Job</th><th onclick="s(1)">Decision</th>
  <th onclick="s(2)">Conf</th><th onclick="s(3)">Wave</th>
  <th onclick="s(4)">Nearest Duplicate</th><th>Signals</th>
  <th onclick="s(6)">Saving</th><th>Rationale</th>
</tr></thead>
<tbody>{rows}</tbody></table>

<h2>Duplicate Groups ({len(duplicate_groups)})</h2>
<table>
<thead><tr>
  <th>Primary Job</th><th>Duplicates</th><th>Type</th>
  <th>Similarity</th><th>Saving</th><th>Evidence</th>
</tr></thead>
<tbody>{dup_rows}</tbody></table>

<script>
document.getElementById('q').addEventListener('input',function(){{
  const q=this.value.toLowerCase();
  document.querySelectorAll('#t tbody tr').forEach(r=>{{
    r.style.display=r.textContent.toLowerCase().includes(q)?'':'none';
  }});
}});
function s(c){{
  const tb=document.querySelector('#t tbody');
  [...tb.rows].sort((a,b)=>a.cells[c].textContent.localeCompare(b.cells[c].textContent))
    .forEach(r=>tb.appendChild(r));
}}
</script></body></html>"""

    def _write_excel(
        self,
        findings:         list[RationalizationFinding],
        summary:          RationalizationSummary,
        duplicate_groups: list[DuplicateGroup],
        out_dir:          Path,
    ) -> Path:
        """Write a 4-sheet Excel rationalization workbook."""
        import openpyxl
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter

        wb  = openpyxl.Workbook()
        hf  = PatternFill("solid", fgColor="1F3864")
        hft = Font(color="FFFFFF", bold=True, size=10)
        wrap = Alignment(wrap_text=True, vertical="top")

        DEC_COLORS = {
            "Migrate":     ("1a472a", "69db7c"),
            "Consolidate": ("1e3a5f", "74c0fc"),
            "Deprecate":   ("4a3800", "ffd43b"),
            "Eliminate":   ("5a1a1a", "ff6b6b"),
        }

        def hdr(ws, r, c, v):
            cell = ws.cell(r, c, v)
            cell.fill = hf; cell.font = hft
            cell.alignment = Alignment(wrap_text=True, vertical="center", horizontal="center")

        def dec_style(decision: str):
            bg, fg = DEC_COLORS.get(decision, ("FFFFFF","000000"))
            return PatternFill("solid", fgColor=bg), Font(color=fg, bold=True, size=9)

        # ── Sheet 1: Rationalization Findings ─────────────────────────
        ws1 = wb.active; ws1.title = "Rationalization Findings"
        cols1 = ["Job Name","Decision","Confidence","Wave","Nearest Duplicate",
                 "Similarity","Is Pass-Through","Has No Downstream","Is Shadowed",
                 "Signals","Saving (days)","Downstream","Upstream","Rationale","Migration Notes"]
        for c, v in enumerate(cols1, 1): hdr(ws1, 1, c, v)

        for ri, f in enumerate(findings, 2):
            dc = f.decision.value
            fill, fnt = dec_style(dc)
            sigs = "; ".join(f"{s.signal_type}({s.confidence}%)" for s in f.obsolescence_signals)
            vals = [
                f.job_name, dc, f.confidence, f.migration_wave,
                f.nearest_duplicate or "—", round(f.similarity_score, 3),
                "✓" if f.is_pass_through else "",
                "✓" if f.has_no_downstream else "",
                "✓" if f.is_shadowed else "",
                sigs, f.estimated_saving_days,
                ", ".join(f.downstream_consumers[:5]),
                ", ".join(f.upstream_dependencies[:5]),
                (f.llm_recommendation or f.rationale)[:400],
                f.llm_migration_notes[:300],
            ]
            for c, v in enumerate(vals, 1):
                cell = ws1.cell(ri, c, v); cell.alignment = wrap
                if c == 2: cell.fill = fill; cell.font = fnt

        ws1.freeze_panes = "A2"
        for col in ws1.columns:
            ws1.column_dimensions[get_column_letter(col[0].column)].width = min(
                max(len(str(c.value or "")) for c in col)+3, 60)

        # ── Sheet 2: Duplicate Groups ─────────────────────────────────
        ws2 = wb.create_sheet("Duplicate Groups")
        cols2 = ["Group ID","Primary Job","Duplicate Jobs","Type","Similarity","Saving (days)","Evidence"]
        for c, v in enumerate(cols2, 1): hdr(ws2, 1, c, v)
        for ri, g in enumerate(duplicate_groups, 2):
            vals = [g.group_id, g.primary_job, ", ".join(g.duplicate_jobs),
                    g.duplicate_type.value, round(g.similarity_score, 3),
                    g.consolidation_saving_days, "; ".join(g.evidence[:3])]
            for c, v in enumerate(vals, 1):
                ws2.cell(ri, c, v).alignment = wrap

        # ── Sheet 3: Portfolio Summary ────────────────────────────────
        ws3 = wb.create_sheet("Portfolio Summary")
        summary_data = [
            ("Total Jobs", summary.total_jobs),
            ("Migrate",    summary.migrate_count),
            ("Consolidate",summary.consolidate_count),
            ("Deprecate",  summary.deprecate_count),
            ("Eliminate",  summary.eliminate_count),
            ("Rationalization Rate (%)", summary.rationalization_rate),
            ("Total Saving (days)", summary.total_saving_days),
            ("Duplicate Groups", len(duplicate_groups)),
        ]
        ws3["A1"] = "Portfolio Rationalization Summary"; ws3["A1"].font = Font(bold=True, size=13)
        for ri, (k, v) in enumerate(summary_data, 3):
            ws3.cell(ri, 1, k).font = Font(bold=True)
            ws3.cell(ri, 2, v)

        # ── Sheet 4: Migration Waves ──────────────────────────────────
        ws4 = wb.create_sheet("Migration Waves")
        wave_labels = {
            "1": "Wave 1 — Foundation (Simple, no upstreams)",
            "2": "Wave 2 — Core (Medium/Complex)",
            "3": "Wave 3 — Late (Very Complex or many deps)",
            "4": "Wave 4 — Decommission (Eliminate/Deprecate)",
        }
        for c, v in enumerate(["Wave","Label","Jobs"], 1): hdr(ws4, 1, c, v)
        ri = 2
        for wave_num in ["1","2","3","4"]:
            wave_jobs = summary.migration_waves.get(wave_num, [])
            ws4.cell(ri, 1, int(wave_num))
            ws4.cell(ri, 2, wave_labels.get(wave_num,""))
            ws4.cell(ri, 3, ", ".join(wave_jobs)).alignment = wrap
            ri += 1

        path = out_dir / "rationalization_inventory.xlsx"
        wb.save(str(path))
        return path

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"jobs": len(ctx.parsed_jobs)}

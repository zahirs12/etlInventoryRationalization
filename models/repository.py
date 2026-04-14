"""
SQLite Persistence Layer
========================
Stores everything from the analysis pipeline into a structured SQLite database:

  ┌────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
  │   analysis_runs│     │      jobs        │     │      patterns       │
  │────────────────│1───<│──────────────────│1───<│─────────────────────│
  │ run_id (PK)    │     │ job_id (PK)      │     │ pattern_id (PK)     │
  │ source_tech    │     │ run_id (FK)      │     │ job_id (FK)         │
  │ source_dir     │     │ job_name         │     │ pattern_name        │
  │ started_at     │     │ file_path        │     │ pattern_category    │
  │ completed_at   │     │ file_size_kb     │     │ source_type         │
  │ status         │     │ stage_count      │     │ source_pattern      │
  │ total_patterns │     │ has_custom_code  │     │ target_pattern      │
  │ total_jobs     │     │ has_sequences    │     │ description         │
  │ total_effort   │     │ has_cdc          │     │ keywords_json       │
  └────────────────┘     │ has_scd          │     │ confidence_score    │
                         │ has_streaming    │     │ complexity          │
                         │ source_tables    │     │ dependencies_json   │
                         │ target_tables    │     │ ecf_json            │
                         │ embedded_sql_cnt │     │ migration_notes     │
                         │ parameter_sets   │     │ migration_priority  │
                         └──────┬───────────┘     │ migration_effort_days│
                                │                 │ reuse_potential     │
                         ┌──────▼───────────┐     │ pyspark_skeleton    │
                         │  job_complexity  │     │ databricks_features │
                         │──────────────────│     │ testing_approach    │
                         │ job_id (FK, PK)  │     │ regulatory_flags    │
                         │ tier             │     │ prompt_version      │
                         │ tier_numeric     │     └─────────────────────┘
                         │ score            │
                         │ confidence       │
                         │ rationale        │
                         │ dimension_scores │
                         │ upgrade_triggers │
                         │ downgrade_blockers│
                         │ num_steps        │
                         │ num_sources      │
                         │ num_targets      │
                         │ num_joins        │
                         │ num_lookups      │
                         │ has_ebcdic       │
                         │ has_xml          │
                         │ has_stored_procs │
                         │ has_external_svc │
                         │ has_sla_reqs     │
                         └──────────────────┘
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator, Optional

from models.complexity import ComplexityResult, ComplexityTier

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

DDL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS analysis_runs (
    run_id          TEXT PRIMARY KEY,
    source_tech     TEXT NOT NULL,
    source_dir      TEXT NOT NULL,
    output_dir      TEXT NOT NULL,
    started_at      TEXT NOT NULL,
    completed_at    TEXT,
    status          TEXT NOT NULL DEFAULT 'RUNNING',
    total_jobs      INTEGER DEFAULT 0,
    total_patterns  INTEGER DEFAULT 0,
    total_effort_days INTEGER DEFAULT 0,
    lakebridge_used INTEGER DEFAULT 0,   -- boolean
    notes           TEXT,
    created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS jobs (
    job_id              TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES analysis_runs(run_id),
    job_name            TEXT NOT NULL,
    file_path           TEXT,
    file_size_kb        INTEGER DEFAULT 0,
    source_tech         TEXT,
    stage_count         INTEGER DEFAULT 0,
    has_custom_code     INTEGER DEFAULT 0,
    has_sequences       INTEGER DEFAULT 0,
    has_cdc             INTEGER DEFAULT 0,
    has_scd             INTEGER DEFAULT 0,
    has_streaming       INTEGER DEFAULT 0,
    source_tables_json  TEXT,
    target_tables_json  TEXT,
    embedded_sql_count  INTEGER DEFAULT 0,
    parameter_sets_json TEXT,
    stage_types_json    TEXT,
    raw_source_excerpt  TEXT,
    created_at          TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS job_complexity (
    job_id              TEXT PRIMARY KEY REFERENCES jobs(job_id),
    run_id              TEXT NOT NULL REFERENCES analysis_runs(run_id),
    tier                TEXT NOT NULL,      -- Simple | Medium | Complex | Very Complex
    tier_numeric        INTEGER NOT NULL,   -- 1 | 2 | 3 | 4
    score               INTEGER NOT NULL,   -- 0–100
    confidence          INTEGER NOT NULL,   -- 0–100
    rationale           TEXT,
    dimension_scores_json TEXT,
    upgrade_triggers_json TEXT,
    downgrade_blockers_json TEXT,
    -- Raw signal values for querying / reporting
    num_transformation_steps INTEGER DEFAULT 0,
    num_processing_steps     INTEGER DEFAULT 0,
    num_source_objects       INTEGER DEFAULT 1,
    num_target_objects       INTEGER DEFAULT 1,
    num_joins                INTEGER DEFAULT 0,
    num_lookups              INTEGER DEFAULT 0,
    has_multi_table_joins    INTEGER DEFAULT 0,
    has_ebcdic_sources       INTEGER DEFAULT 0,
    has_xml_sources          INTEGER DEFAULT 0,
    has_derivations          INTEGER DEFAULT 0,
    has_conditional_routing  INTEGER DEFAULT 0,
    has_aggregations         INTEGER DEFAULT 0,
    has_stored_proc_calls    INTEGER DEFAULT 0,
    has_external_svc_calls   INTEGER DEFAULT 0,
    has_advanced_cond_logic  INTEGER DEFAULT 0,
    has_stateful_window      INTEGER DEFAULT 0,
    has_complex_biz_rules    INTEGER DEFAULT 0,
    has_shared_components    INTEGER DEFAULT 0,
    has_enterprise_frameworks INTEGER DEFAULT 0,
    has_external_procedures  INTEGER DEFAULT 0,
    has_external_scripts     INTEGER DEFAULT 0,
    has_performance_sla      INTEGER DEFAULT 0,
    has_pre_post_scripts     INTEGER DEFAULT 0,
    has_business_logic_scripts INTEGER DEFAULT 0,
    has_complex_orchestration INTEGER DEFAULT 0,
    created_at              TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS patterns (
    pattern_id          TEXT PRIMARY KEY,
    job_id              TEXT NOT NULL REFERENCES jobs(job_id),
    run_id              TEXT NOT NULL REFERENCES analysis_runs(run_id),
    -- Core classification (from PatternClassifierAgent)
    pattern_name        TEXT NOT NULL,
    pattern_category    TEXT,
    source_type         TEXT,
    source_pattern      TEXT,
    target_pattern      TEXT,
    description         TEXT,
    keywords_json       TEXT,
    confidence_score    INTEGER DEFAULT 0,
    complexity          TEXT,          -- Low | Medium | High (pattern-level, not job-level)
    dependencies_json   TEXT,
    ecf_json            TEXT,          -- estimated_complexity_factors
    migration_notes     TEXT,
    -- Enrichment (from EnrichmentAgent)
    migration_priority  TEXT,          -- Critical | High | Medium | Low
    migration_effort_days INTEGER DEFAULT 0,
    reuse_potential     TEXT,          -- High | Medium | Low
    pyspark_skeleton    TEXT,
    databricks_features_json TEXT,
    testing_approach    TEXT,
    regulatory_flags_json TEXT,
    -- Metadata
    prompt_version      TEXT,
    created_at          TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Convenience views
CREATE VIEW IF NOT EXISTS v_job_summary AS
SELECT
    j.run_id,
    j.job_name,
    j.file_path,
    j.stage_count,
    jc.tier                         AS complexity_tier,
    jc.tier_numeric,
    jc.score                        AS complexity_score,
    jc.confidence                   AS complexity_confidence,
    jc.num_transformation_steps,
    jc.num_joins,
    jc.num_lookups,
    jc.has_cdc                      AS has_cdc,
    jc.has_stored_proc_calls        AS has_stored_procs,
    COUNT(p.pattern_id)             AS pattern_count,
    SUM(p.migration_effort_days)    AS total_effort_days,
    GROUP_CONCAT(DISTINCT p.migration_priority) AS priorities
FROM jobs j
LEFT JOIN job_complexity jc USING (job_id)
LEFT JOIN patterns p USING (job_id)
GROUP BY j.job_id;

CREATE VIEW IF NOT EXISTS v_complexity_distribution AS
SELECT
    run_id,
    tier,
    COUNT(*)                        AS job_count,
    AVG(score)                      AS avg_score,
    AVG(num_transformation_steps)   AS avg_steps,
    SUM(CASE WHEN has_cdc THEN 1 ELSE 0 END) AS cdc_count,
    SUM(CASE WHEN has_stored_proc_calls THEN 1 ELSE 0 END) AS stored_proc_count
FROM job_complexity
GROUP BY run_id, tier
ORDER BY tier_numeric;

CREATE VIEW IF NOT EXISTS v_migration_pipeline AS
SELECT
    p.run_id,
    j.job_name,
    jc.tier                         AS job_complexity,
    p.pattern_name,
    p.pattern_category,
    p.migration_priority,
    p.migration_effort_days,
    p.target_pattern,
    p.reuse_potential,
    p.regulatory_flags_json,
    p.databricks_features_json
FROM patterns p
JOIN jobs j USING (job_id)
LEFT JOIN job_complexity jc USING (job_id)
ORDER BY
    CASE p.migration_priority
        WHEN 'Critical' THEN 1
        WHEN 'High' THEN 2
        WHEN 'Medium' THEN 3
        WHEN 'Low' THEN 4
        ELSE 5
    END,
    jc.tier_numeric DESC;

CREATE INDEX IF NOT EXISTS idx_patterns_job_id ON patterns(job_id);
CREATE INDEX IF NOT EXISTS idx_patterns_run_id ON patterns(run_id);
CREATE INDEX IF NOT EXISTS idx_jobs_run_id ON jobs(run_id);
CREATE INDEX IF NOT EXISTS idx_complexity_tier ON job_complexity(tier, tier_numeric);
CREATE INDEX IF NOT EXISTS idx_patterns_priority ON patterns(migration_priority);
"""


# ---------------------------------------------------------------------------
# Repository
# ---------------------------------------------------------------------------

class AnalysisRepository:
    """
    SQLite-backed repository for all analysis pipeline data.
    Thread-safe via WAL mode. All writes are transactional.
    """

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self._init_db()

    def _init_db(self) -> None:
        with self._conn() as conn:
            conn.executescript(DDL)
        logger.info(f"Database initialised: {self.db_path}")

    @contextmanager
    def _conn(self) -> Generator[sqlite3.Connection, None, None]:
        conn = sqlite3.connect(str(self.db_path), timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Analysis runs
    # ------------------------------------------------------------------

    def create_run(
        self, run_id: str, source_tech: str, source_dir: str,
        output_dir: str, lakebridge_used: bool = False,
    ) -> None:
        with self._conn() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO analysis_runs
                  (run_id, source_tech, source_dir, output_dir, started_at,
                   status, lakebridge_used)
                VALUES (?, ?, ?, ?, ?, 'RUNNING', ?)
            """, (run_id, source_tech, source_dir, output_dir,
                  datetime.now(timezone.utc).isoformat(), int(lakebridge_used)))

    def complete_run(self, run_id: str, status: str = "DONE") -> None:
        with self._conn() as conn:
            conn.execute("""
                UPDATE analysis_runs
                SET completed_at = ?,
                    status = ?,
                    total_jobs = (SELECT COUNT(*) FROM jobs WHERE run_id = ?),
                    total_patterns = (SELECT COUNT(*) FROM patterns WHERE run_id = ?),
                    total_effort_days = (
                        SELECT COALESCE(SUM(migration_effort_days), 0)
                        FROM patterns WHERE run_id = ?
                    )
                WHERE run_id = ?
            """, (datetime.now(timezone.utc).isoformat(), status,
                  run_id, run_id, run_id, run_id))

    def get_run(self, run_id: str) -> Optional[dict]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM analysis_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return dict(row) if row else None

    def list_runs(self, limit: int = 50) -> list[dict]:
        """Return recent analysis runs ordered by start time (newest first)."""
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM analysis_runs ORDER BY started_at DESC LIMIT ?",
                (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Jobs
    # ------------------------------------------------------------------

    def upsert_job(self, run_id: str, job) -> str:
        """
        Insert or update a ``ParsedJob`` record.  Returns the job_id.

        Accepts either a ``ParsedJob`` dataclass (from the pipeline) or a
        plain dict (from serialised context).  Field names are normalised to
        the current ``ParsedJob`` schema.
        """
        import hashlib

        # Support both ParsedJob dataclass and plain dict
        def _get(attr, default=None):
            if isinstance(job, dict):
                return job.get(attr, default)
            return getattr(job, attr, default)

        job_name = _get("job_name") or _get("name") or "unknown"
        job_id   = hashlib.md5(f"{run_id}:{job_name}".encode()).hexdigest()

        with self._conn() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO jobs (
                    job_id, run_id, job_name, file_path, file_size_kb,
                    source_tech, stage_count, has_custom_code, has_sequences,
                    has_cdc, has_scd, has_streaming,
                    source_tables_json, target_tables_json,
                    embedded_sql_count, parameter_sets_json,
                    stage_types_json, raw_source_excerpt
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                job_id,
                run_id,
                job_name,
                _get("file_path", ""),
                _get("file_size_kb", 0),
                _get("source_tech", ""),
                _get("component_count") or _get("stage_count", 0),
                int(bool(_get("has_custom_code", False))),
                0,   # has_sequences — not in ParsedJob; default 0
                int(bool(_get("has_cdc",          False))),
                int(bool(_get("has_scd",          False))),
                int(bool(_get("has_streaming",    False))),
                json.dumps(_get("source_objects") or _get("source_tables", [])),
                json.dumps(_get("target_objects") or _get("target_tables", [])),
                len(_get("sql_snippets") or _get("embedded_sql", [])),
                json.dumps(_get("parameters")     or _get("parameter_sets", [])),
                json.dumps(list((_get("component_types") or {}).keys())),
                (_get("raw_excerpt") or _get("raw_source", ""))[:2000],
            ))
        return job_id

    def get_job(self, job_id: str) -> Optional[dict]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_jobs_for_run(self, run_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE run_id = ?", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Complexity
    # ------------------------------------------------------------------


    def get_patterns_for_report(self, run_id: str) -> list[dict]:
        """Retrieve all patterns for a run, ordered by confidence descending."""
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM patterns WHERE run_id = ? "
                "ORDER BY confidence_score DESC",
                (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def upsert_complexity(
        self, job_id: str, run_id: str, result
    ) -> None:
        """
        Insert or update a complexity result.

        Accepts either a ``ComplexityResult`` dataclass (from the scoring
        engine directly) or a plain ``dict`` (from ``result.to_dict()``
        stored in ``ctx.complexity_results``).

        Parameters
        ----------
        job_id:
            Job primary key.
        run_id:
            Run foreign key.
        result:
            ``ComplexityResult`` dataclass **or** dict from ``.to_dict()``.
        """
        # Normalise: support both ComplexityResult dataclass and plain dict
        if isinstance(result, dict):
            # ctx.complexity_results stores result.to_dict() output
            tier_val    = result.get("tier", "Simple")
            tier_num    = result.get("tier_numeric", 1)
            score       = result.get("score", 0)
            confidence  = result.get("confidence", 0)
            rationale   = result.get("rationale", "")
            dim_scores  = result.get("dimension_scores", {})
            upgrades    = result.get("upgrade_triggers", [])
            downgrades  = result.get("downgrade_blockers", [])
            # Signal fields are not stored separately in the dict path;
            # use zeros so the row is still written (signals readable from score)
            sig = None
        else:
            # ComplexityResult dataclass (from direct engine.score() call)
            tier_val    = result.tier.value
            tier_num    = result.tier_numeric
            score       = result.score
            confidence  = result.confidence
            rationale   = result.rationale
            dim_scores  = result.dimension_scores
            upgrades    = result.upgrade_triggers
            downgrades  = result.downgrade_blockers
            sig         = result.signals

        def _sig(attr, default=0):
            """Safely read a signal field, returning default when sig is None."""
            if sig is None:
                return default
            val = getattr(sig, attr, default)
            return int(val) if isinstance(val, bool) else val

        with self._conn() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO job_complexity (
                    job_id, run_id, tier, tier_numeric, score, confidence,
                    rationale, dimension_scores_json, upgrade_triggers_json,
                    downgrade_blockers_json,
                    num_transformation_steps, num_processing_steps,
                    num_source_objects, num_target_objects,
                    num_joins, num_lookups, has_multi_table_joins,
                    has_ebcdic_sources, has_xml_sources,
                    has_derivations, has_conditional_routing,
                    has_aggregations, has_stored_proc_calls,
                    has_external_svc_calls, has_advanced_cond_logic,
                    has_stateful_window, has_complex_biz_rules,
                    has_shared_components, has_enterprise_frameworks,
                    has_external_procedures, has_external_scripts,
                    has_performance_sla, has_pre_post_scripts,
                    has_business_logic_scripts, has_complex_orchestration
                ) VALUES (
                    ?,?,?,?,?,?,?,?,?,?,
                    ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                )
            """, (
                job_id, run_id, tier_val, tier_num,
                score, confidence, rationale,
                json.dumps(dim_scores),
                json.dumps(upgrades),
                json.dumps(downgrades),
                _sig("num_transformation_steps"),
                _sig("num_processing_steps"),
                _sig("num_source_objects", 1),
                _sig("num_target_objects", 1),
                _sig("num_joins"),
                _sig("num_lookups"),
                _sig("has_multi_table_joins"),
                _sig("has_ebcdic_sources"),
                _sig("has_xml_sources"),
                _sig("has_derivations_calculations"),
                _sig("has_conditional_routing"),
                _sig("has_aggregations"),
                _sig("has_stored_proc_calls"),
                _sig("has_external_service_calls"),
                _sig("has_advanced_conditional_logic"),
                _sig("has_stateful_window_processing"),
                _sig("has_complex_business_rules"),
                _sig("has_shared_job_components"),
                _sig("uses_enterprise_frameworks"),
                _sig("has_external_procedures"),
                _sig("has_external_scripts"),
                _sig("has_performance_sla_requirements"),
                _sig("has_pre_post_job_scripts"),
                _sig("has_business_logic_scripts"),
                _sig("has_complex_orchestration"),
            ))

    def get_complexity(self, job_id: str) -> Optional[dict]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM job_complexity WHERE job_id = ?", (job_id,)
            ).fetchone()
            return dict(row) if row else None

    # ------------------------------------------------------------------
    # Patterns
    # ------------------------------------------------------------------

    def upsert_patterns(
        self, job_id: str, run_id: str, patterns: list[dict]
    ) -> None:
        import hashlib
        with self._conn() as conn:
            for i, p in enumerate(patterns):
                pattern_id = hashlib.md5(
                    f"{job_id}:{p.get('pattern_name','')}:{i}".encode()
                ).hexdigest()

                conn.execute("""
                    INSERT OR REPLACE INTO patterns (
                        pattern_id, job_id, run_id,
                        pattern_name, pattern_category, source_type,
                        source_pattern, target_pattern, description,
                        keywords_json, confidence_score, complexity,
                        dependencies_json, ecf_json, migration_notes,
                        migration_priority, migration_effort_days,
                        reuse_potential, pyspark_skeleton,
                        databricks_features_json, testing_approach,
                        regulatory_flags_json, prompt_version
                    ) VALUES (
                        ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                    )
                """, (
                    pattern_id, job_id, run_id,
                    p.get("pattern_name", ""),
                    p.get("pattern_category", ""),
                    p.get("source_type", ""),
                    p.get("source_pattern", ""),
                    p.get("target_pattern", ""),
                    p.get("description", ""),
                    json.dumps(p.get("keywords", [])),
                    p.get("confidence_score", 0),
                    p.get("complexity", ""),
                    json.dumps(p.get("dependencies", [])),
                    json.dumps(p.get("estimated_complexity_factors", {})),
                    p.get("migration_notes", ""),
                    p.get("migration_priority", ""),
                    p.get("migration_effort_days", 0),
                    p.get("reuse_potential", ""),
                    p.get("pyspark_skeleton", ""),
                    json.dumps(p.get("databricks_features", [])),
                    p.get("testing_approach", ""),
                    json.dumps(p.get("regulatory_flags", [])),
                    p.get("_prompt_version", ""),
                ))

    def get_patterns_for_job(self, job_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM patterns WHERE job_id = ?", (job_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_patterns_for_run(self, run_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM patterns WHERE run_id = ?", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Reporting queries
    # ------------------------------------------------------------------

    def get_job_summary(self, run_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM v_job_summary WHERE run_id = ?", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_complexity_distribution(self, run_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM v_complexity_distribution WHERE run_id = ?", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_migration_pipeline(self, run_id: str) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM v_migration_pipeline WHERE run_id = ?", (run_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_run_stats(self, run_id: str) -> dict:
        with self._conn() as conn:
            row = conn.execute("""
                SELECT
                    ar.run_id, ar.source_tech, ar.status, ar.started_at,
                    ar.completed_at, ar.total_jobs, ar.total_patterns,
                    ar.total_effort_days,
                    COUNT(DISTINCT CASE WHEN jc.tier = 'Simple' THEN jc.job_id END) AS simple_count,
                    COUNT(DISTINCT CASE WHEN jc.tier = 'Medium' THEN jc.job_id END) AS medium_count,
                    COUNT(DISTINCT CASE WHEN jc.tier = 'Complex' THEN jc.job_id END) AS complex_count,
                    COUNT(DISTINCT CASE WHEN jc.tier = 'Very Complex' THEN jc.job_id END) AS very_complex_count,
                    SUM(CASE WHEN p.migration_priority = 'Critical' THEN 1 ELSE 0 END) AS critical_patterns,
                    SUM(CASE WHEN p.regulatory_flags_json != '[]' THEN 1 ELSE 0 END) AS regulated_patterns
                FROM analysis_runs ar
                LEFT JOIN jobs j USING (run_id)
                LEFT JOIN job_complexity jc USING (job_id)
                LEFT JOIN patterns p USING (job_id)
                WHERE ar.run_id = ?
                GROUP BY ar.run_id
            """, (run_id,)).fetchone()
            return dict(row) if row else {}

    def export_full_run_json(self, run_id: str) -> dict:
        """Export everything for a run as a single nested dict (for JSON report)."""
        run = self.get_run(run_id)
        jobs = self.get_jobs_for_run(run_id)
        stats = self.get_run_stats(run_id)

        enriched_jobs = []
        for job in jobs:
            job_id = job["job_id"]
            enriched_jobs.append({
                **job,
                "complexity": self.get_complexity(job_id),
                "patterns":   self.get_patterns_for_job(job_id),
            })

        return {
            "run":       run,
            "stats":     stats,
            "jobs":      enriched_jobs,
            "distribution": self.get_complexity_distribution(run_id),
        }




    # ------------------------------------------------------------------
    # Rationalization findings
    # ------------------------------------------------------------------

    def upsert_rationalization(self, run_id: str, findings: list[dict]) -> None:
        """
        Persist rationalization findings for *run_id*.

        Creates the ``rationalization_findings`` table if it does not exist
        (DDL-on-demand so existing DBs are not broken by schema migration).

        Parameters
        ----------
        run_id:
            Pipeline run identifier.
        findings:
            List of ``RationalizationFinding.to_dict()`` objects.
        """
        with self._conn() as conn:
            # Create table on first use (idempotent)
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS rationalization_findings (
                    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id               TEXT NOT NULL,
                    job_name             TEXT NOT NULL,
                    decision             TEXT NOT NULL,
                    rationale            TEXT,
                    confidence           INTEGER DEFAULT 0,
                    duplicate_group_id   TEXT,
                    duplicate_type       TEXT,
                    similarity_score     REAL DEFAULT 0.0,
                    nearest_duplicate    TEXT,
                    is_pass_through      INTEGER DEFAULT 0,
                    has_no_downstream    INTEGER DEFAULT 0,
                    is_shadowed          INTEGER DEFAULT 0,
                    migration_wave       INTEGER DEFAULT 3,
                    estimated_saving_days INTEGER DEFAULT 0,
                    signals_json         TEXT,
                    downstream_json      TEXT,
                    upstream_json        TEXT,
                    llm_recommendation   TEXT,
                    llm_migration_notes  TEXT,
                    created_at           TEXT NOT NULL DEFAULT (datetime(\'now\'))
                );
                CREATE INDEX IF NOT EXISTS idx_rat_run
                    ON rationalization_findings(run_id);
                CREATE INDEX IF NOT EXISTS idx_rat_decision
                    ON rationalization_findings(decision);
            """)

            for f in findings:
                conn.execute("""
                    INSERT OR REPLACE INTO rationalization_findings
                      (run_id, job_name, decision, rationale, confidence,
                       duplicate_group_id, duplicate_type, similarity_score,
                       nearest_duplicate, is_pass_through, has_no_downstream,
                       is_shadowed, migration_wave, estimated_saving_days,
                       signals_json, downstream_json, upstream_json,
                       llm_recommendation, llm_migration_notes)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    run_id,
                    f.get("job_name", ""),
                    f.get("decision", "Migrate"),
                    f.get("rationale", ""),
                    f.get("confidence", 0),
                    f.get("duplicate_group_id"),
                    f.get("duplicate_type"),
                    f.get("similarity_score", 0.0),
                    f.get("nearest_duplicate"),
                    int(f.get("is_pass_through", False)),
                    int(f.get("has_no_downstream", False)),
                    int(f.get("is_shadowed", False)),
                    f.get("migration_wave", 3),
                    f.get("estimated_saving_days", 0),
                    json.dumps(f.get("obsolescence_signals", [])),
                    json.dumps(f.get("downstream_consumers", [])),
                    json.dumps(f.get("upstream_dependencies", [])),
                    f.get("llm_recommendation", ""),
                    f.get("llm_migration_notes", ""),
                ))

    def get_rationalization_for_run(self, run_id: str) -> list[dict]:
        """Retrieve all rationalization findings for *run_id*."""
        with self._conn() as conn:
            try:
                rows = conn.execute(
                    "SELECT * FROM rationalization_findings WHERE run_id = ? "
                    "ORDER BY migration_wave, decision, job_name",
                    (run_id,)
                ).fetchall()
                return [dict(r) for r in rows]
            except Exception:
                return []   # table may not exist on older DBs

    def get_db_report(self, run_id: str) -> dict:
        """
        Generate a complete run report from SQLite data.

        Used by the ``cli.py report`` subcommand to produce reports from
        persisted data without re-running the pipeline.

        Returns
        -------
        dict
            Keys: ``run``, ``jobs``, ``patterns``, ``rationalization``,
            ``complexity_summary``.
        """
        run_info      = self.get_run(run_id)
        jobs          = self.get_jobs_for_run(run_id)
        patterns      = self.get_patterns_for_report(run_id)
        rationalization = self.get_rationalization_for_run(run_id)

        # Build complexity distribution
        tier_counts: dict[str, int] = {}
        for j in jobs:
            tier = j.get("complexity_tier", "Unknown")
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

        return {
            "run":              run_info,
            "jobs":             jobs,
            "patterns":         patterns,
            "rationalization":  rationalization,
            "complexity_summary": {
                "total_jobs":       len(jobs),
                "tier_distribution":tier_counts,
                "total_patterns":   len(patterns),
                "patterns_by_category": self._count_by(patterns, "pattern_category"),
                "rationalization_decisions": self._count_by(rationalization, "decision"),
            },
        }

    @staticmethod
    def _count_by(items: list[dict], key: str) -> dict:
        """Count items by a given key."""
        counts: dict[str, int] = {}
        for item in items:
            v = item.get(key, "Unknown")
            counts[v] = counts.get(v, 0) + 1
        return counts
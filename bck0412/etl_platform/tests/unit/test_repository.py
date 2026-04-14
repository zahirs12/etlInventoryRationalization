"""
tests/unit/test_repository.py
==============================
Unit tests for the SQLite persistence layer (AnalysisRepository).

These tests verify that the database is:
* Created on first use (file + schema initialised)
* Written to during pipeline execution (jobs, complexity, patterns, rationalization)
* Readable for report generation
* Idempotent on repeated runs (UPSERT behaviour)

Root cause being tested
-----------------------
``AnalysisRepository`` was an orphan module — defined but never instantiated
anywhere in the codebase.  These tests confirm that the wiring is correct and
that every persistence operation actually writes to disk.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def db_path(tmp_path) -> Path:
    """Return a path for a fresh SQLite database in a temp directory."""
    return tmp_path / "test_etl.db"


@pytest.fixture
def repo(db_path):
    """Create a fresh AnalysisRepository for each test."""
    from models.repository import AnalysisRepository
    return AnalysisRepository(db_path)


@pytest.fixture
def sample_job():
    """Return a minimal ParsedJob-like object for testing."""
    from core.models import ParsedJob
    return ParsedJob(
        job_name        = "JOB_ASSET_DEPRECIATION",
        file_path       = "/tmp/JOB_ASSET_DEPRECIATION.dsx",
        file_size_kb    = 12,
        source_tech     = "DataStage",
        component_count = 5,
        connection_count= 4,
        component_types = {"OracleConnectorPX": 2, "CTransformerStage": 1,
                           "LookupStage": 1, "AggregatorStage": 1},
        source_objects  = ["FINANCE.FIXED_ASSETS"],
        target_objects  = ["DWH.FACT_ASSET_DEPRECIATION"],
        parameters      = ["BATCH_DATE", "ENV"],
        sql_snippets    = ["SELECT asset_id, cost FROM FINANCE.FIXED_ASSETS"],
        expressions     = ["If Len(Trim(asset_id))=0 Then 'X' Else asset_id"],
        has_custom_code = True,
        has_cdc         = False,
        has_scd         = False,
        has_streaming   = False,
        has_aggregation = True,
        llm_context     = "=== DATASTAGE JOB: JOB_ASSET_DEPRECIATION ===",
        raw_excerpt     = "CDMSVersion \"7.0\"",
    )


@pytest.fixture
def sample_run_id() -> str:
    return "test_run_001"


# ══════════════════════════════════════════════════════════════════════════════
# Database creation
# ══════════════════════════════════════════════════════════════════════════════

class TestDatabaseCreation:

    def test_db_file_created_on_init(self, db_path):
        """AnalysisRepository.__init__() must create the .db file on disk."""
        from models.repository import AnalysisRepository
        assert not db_path.exists(), "DB should not exist before init"
        AnalysisRepository(db_path)
        assert db_path.exists(), "DB file must be created after init"

    def test_db_file_is_nonempty(self, db_path):
        """Created DB must contain the schema (non-zero bytes)."""
        from models.repository import AnalysisRepository
        AnalysisRepository(db_path)
        assert db_path.stat().st_size > 0

    def test_schema_idempotent_on_double_init(self, db_path):
        """Initialising the repo twice must not raise (CREATE TABLE IF NOT EXISTS)."""
        from models.repository import AnalysisRepository
        AnalysisRepository(db_path)
        AnalysisRepository(db_path)   # should not raise

    def test_analysis_runs_table_exists(self, repo, db_path):
        """analysis_runs table must exist after init."""
        import sqlite3
        with sqlite3.connect(str(db_path)) as conn:
            tables = {r[0] for r in
                      conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "analysis_runs" in tables

    def test_jobs_table_exists(self, repo, db_path):
        """jobs table must exist after init."""
        import sqlite3
        with sqlite3.connect(str(db_path)) as conn:
            tables = {r[0] for r in
                      conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "jobs" in tables

    def test_patterns_table_exists(self, repo, db_path):
        """patterns table must exist after init."""
        import sqlite3
        with sqlite3.connect(str(db_path)) as conn:
            tables = {r[0] for r in
                      conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "patterns" in tables


# ══════════════════════════════════════════════════════════════════════════════
# Analysis runs
# ══════════════════════════════════════════════════════════════════════════════

class TestAnalysisRuns:

    def test_create_run_writes_record(self, repo, sample_run_id):
        """create_run() must persist a row to analysis_runs."""
        repo.create_run(
            run_id      = sample_run_id,
            source_tech = "DataStage",
            source_dir  = "/tmp/exports",
            output_dir  = "/tmp/output",
        )
        run = repo.get_run(sample_run_id)
        assert run is not None
        assert run["run_id"]      == sample_run_id
        assert run["source_tech"] == "DataStage"
        assert run["status"]      == "RUNNING"

    def test_complete_run_updates_status(self, repo, sample_run_id):
        """complete_run() must set status and completed_at."""
        repo.create_run(sample_run_id, "DataStage", "/tmp", "/tmp")
        repo.complete_run(sample_run_id, status="DONE")
        run = repo.get_run(sample_run_id)
        assert run["status"]       == "DONE"
        assert run["completed_at"] is not None

    def test_list_runs_empty_before_any_run(self, repo):
        """list_runs() returns empty list on a fresh database."""
        assert repo.list_runs() == []

    def test_list_runs_returns_most_recent_first(self, repo):
        """list_runs() must return runs ordered by started_at descending."""
        repo.create_run("run_a", "DataStage", "/a", "/a")
        repo.create_run("run_b", "AbInitio",  "/b", "/b")
        runs = repo.list_runs()
        assert len(runs) == 2
        # run_b was created after run_a
        assert runs[0]["run_id"] == "run_b"

    def test_list_runs_limit_respected(self, repo):
        """list_runs(limit=1) must return at most 1 record."""
        for i in range(5):
            repo.create_run(f"run_{i}", "DataStage", "/t", "/t")
        runs = repo.list_runs(limit=1)
        assert len(runs) == 1

    def test_get_run_returns_none_for_unknown(self, repo):
        """get_run() must return None for a non-existent run_id."""
        assert repo.get_run("nonexistent_run") is None

    def test_create_run_is_idempotent(self, repo, sample_run_id):
        """INSERT OR REPLACE must not raise on duplicate run_id."""
        repo.create_run(sample_run_id, "DataStage", "/a", "/a")
        repo.create_run(sample_run_id, "DataStage", "/b", "/b")  # should not raise
        run = repo.get_run(sample_run_id)
        assert run is not None


# ══════════════════════════════════════════════════════════════════════════════
# Jobs
# ══════════════════════════════════════════════════════════════════════════════

class TestJobPersistence:

    def _setup_run(self, repo, run_id="run_001"):
        repo.create_run(run_id, "DataStage", "/tmp", "/tmp")
        return run_id

    def test_upsert_job_creates_record(self, repo, sample_job, db_path):
        """upsert_job() must write a row to the jobs table."""
        import sqlite3
        run_id = self._setup_run(repo)
        job_id = repo.upsert_job(run_id, sample_job)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        assert row is not None

    def test_upsert_job_returns_deterministic_id(self, repo, sample_job):
        """Same run_id + job_name must always produce the same job_id."""
        run_id = self._setup_run(repo)
        id1 = repo.upsert_job(run_id, sample_job)
        id2 = repo.upsert_job(run_id, sample_job)
        assert id1 == id2

    def test_upsert_job_stores_job_name(self, repo, sample_job, db_path):
        """job_name column must match ParsedJob.job_name."""
        import sqlite3
        run_id = self._setup_run(repo)
        job_id = repo.upsert_job(run_id, sample_job)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT job_name FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row[0] == "JOB_ASSET_DEPRECIATION"

    def test_upsert_job_stores_stage_count(self, repo, sample_job, db_path):
        """stage_count column must equal ParsedJob.component_count."""
        import sqlite3
        run_id = self._setup_run(repo)
        job_id = repo.upsert_job(run_id, sample_job)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT stage_count FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row[0] == 5

    def test_upsert_job_stores_boolean_flags(self, repo, sample_job, db_path):
        """Boolean flags (has_cdc, has_custom_code) must be stored correctly."""
        import sqlite3
        run_id = self._setup_run(repo)
        job_id = repo.upsert_job(run_id, sample_job)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT has_custom_code, has_cdc FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row[0] == 1   # has_custom_code is True
        assert row[1] == 0   # has_cdc is False

    def test_get_jobs_for_run_returns_all_jobs(self, repo, sample_job):
        """get_jobs_for_run() must return every job in the run."""
        from core.models import ParsedJob
        run_id = self._setup_run(repo)
        repo.upsert_job(run_id, sample_job)
        # Add a second job
        job2 = ParsedJob(
            job_name="JOB_CUSTOMER_ENRICH_LOAD",
            file_path="/tmp/J2.dsx", file_size_kb=8,
            source_tech="DataStage", component_count=6,
        )
        repo.upsert_job(run_id, job2)
        jobs = repo.get_jobs_for_run(run_id)
        assert len(jobs) == 2
        names = {j["job_name"] for j in jobs}
        assert "JOB_ASSET_DEPRECIATION" in names
        assert "JOB_CUSTOMER_ENRICH_LOAD" in names

    def test_jobs_isolated_between_runs(self, repo, sample_job):
        """Jobs from run A must not appear in run B's results."""
        from core.models import ParsedJob
        repo.create_run("run_a", "DataStage", "/a", "/a")
        repo.create_run("run_b", "DataStage", "/b", "/b")
        repo.upsert_job("run_a", sample_job)
        job2 = ParsedJob("JOB_OTHER", "/tmp/j2.dsx", 5, "DataStage")
        repo.upsert_job("run_b", job2)
        assert len(repo.get_jobs_for_run("run_a")) == 1
        assert len(repo.get_jobs_for_run("run_b")) == 1


# ══════════════════════════════════════════════════════════════════════════════
# Complexity results
# ══════════════════════════════════════════════════════════════════════════════

class TestComplexityPersistence:

    def _setup(self, repo, sample_job):
        repo.create_run("run_c", "DataStage", "/t", "/t")
        job_id = repo.upsert_job("run_c", sample_job)
        return job_id

    def _make_complexity_result(self):
        from models.complexity import ComplexityScoringEngine, ComplexitySignals
        engine  = ComplexityScoringEngine()
        signals = ComplexitySignals(
            num_transformation_steps=5,
            has_aggregations=True,
            has_custom_code=True,
        )
        return engine.score(signals)

    def test_upsert_complexity_writes_record_from_dataclass(self, repo, sample_job, db_path):
        """upsert_complexity() with a ComplexityResult dataclass must write a row."""
        import sqlite3
        job_id = self._setup(repo, sample_job)
        cr     = self._make_complexity_result()   # ComplexityResult dataclass
        repo.upsert_complexity(job_id, "run_c", cr)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT tier FROM job_complexity WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row is not None

    def test_upsert_complexity_writes_record_from_dict(self, repo, sample_job, db_path):
        """upsert_complexity() with a plain dict (from to_dict()) must write a row.

        This is the production code path: ctx.complexity_results stores
        result.to_dict() dicts, not raw ComplexityResult dataclasses.
        """
        import sqlite3
        job_id = self._setup(repo, sample_job)
        cr     = self._make_complexity_result()
        cr_dict = cr.to_dict()  # as stored in ctx.complexity_results
        repo.upsert_complexity(job_id, "run_c", cr_dict)
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT tier FROM job_complexity WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row is not None

    def test_complexity_tier_stored(self, repo, sample_job):
        """Complexity tier string must be persisted correctly (dict path)."""
        job_id = self._setup(repo, sample_job)
        cr     = self._make_complexity_result().to_dict()  # dict, as in production
        repo.upsert_complexity(job_id, "run_c", cr)
        import sqlite3
        db_path = repo.db_path
        with sqlite3.connect(str(db_path)) as conn:
            row = conn.execute(
                "SELECT tier FROM job_complexity WHERE job_id=?", (job_id,)
            ).fetchone()
        assert row[0] in ("Simple", "Medium", "Complex", "Very Complex")


# ══════════════════════════════════════════════════════════════════════════════
# Patterns
# ══════════════════════════════════════════════════════════════════════════════

class TestPatternPersistence:

    SAMPLE_PATTERNS = [
        {
            "pattern_name":    "Lookup Join with Aggregation",
            "pattern_category":"Transformation",
            "_job_name":       "JOB_ASSET_DEPRECIATION",
            "confidence_score":85,
            "complexity":      "Medium",
            "migration_notes": "Use Spark broadcast join.",
            "migration_effort_days": 5,
            "migration_priority": "High",
            "reuse_potential": "Medium",
            "pyspark_skeleton": "df.join(lookup_df, ...)",
            "databricks_features": ["Delta Lake", "PySpark"],
            "regulatory_flags": [],
            "_prompt_version": "3.1.0",
            "_provider": "openai",
        }
    ]

    def test_upsert_patterns_writes_records(self, repo, db_path):
        """upsert_patterns() must persist rows to the patterns table."""
        import sqlite3
        repo.create_run("run_p", "DataStage", "/t", "/t")
        repo.upsert_patterns("job_p001", "run_p", self.SAMPLE_PATTERNS)
        with sqlite3.connect(str(db_path)) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM patterns WHERE run_id='run_p'"
            ).fetchone()[0]
        assert count == 1

    def test_get_patterns_for_report_returns_list(self, repo):
        """get_patterns_for_report() must return a list (empty or not)."""
        repo.create_run("run_q", "DataStage", "/t", "/t")
        result = repo.get_patterns_for_report("run_q")  # empty run
        assert isinstance(result, list)

    def test_get_patterns_for_report_finds_persisted(self, repo):
        """get_patterns_for_report() must return patterns saved by upsert_patterns()."""
        repo.create_run("run_r", "DataStage", "/t", "/t")
        repo.upsert_patterns("job_r001", "run_r", self.SAMPLE_PATTERNS)
        pats = repo.get_patterns_for_report("run_r")
        assert len(pats) == 1
        assert pats[0]["pattern_name"] == "Lookup Join with Aggregation"

    def test_patterns_ordered_by_confidence_desc(self, repo):
        """Patterns must come back highest-confidence first."""
        repo.create_run("run_s", "DataStage", "/t", "/t")
        pats = [
            {**self.SAMPLE_PATTERNS[0], "pattern_name": "Low Conf",  "confidence_score": 60},
            {**self.SAMPLE_PATTERNS[0], "pattern_name": "High Conf", "confidence_score": 95},
        ]
        repo.upsert_patterns("job_s001", "run_s", pats)
        result = repo.get_patterns_for_report("run_s")
        assert result[0]["pattern_name"] == "High Conf"


# ══════════════════════════════════════════════════════════════════════════════
# Rationalization findings
# ══════════════════════════════════════════════════════════════════════════════

class TestRationalizationPersistence:

    SAMPLE_FINDINGS = [
        {
            "job_name":             "JOB_ASSET_DEPRECIATION",
            "decision":             "Migrate",
            "rationale":            "Unique active job with downstream consumers.",
            "confidence":           82,
            "duplicate_group_id":   None,
            "duplicate_type":       None,
            "similarity_score":     0.0,
            "nearest_duplicate":    None,
            "obsolescence_signals": [],
            "downstream_consumers": ["JOB_REPORT_AGG"],
            "upstream_dependencies":[],
            "is_pass_through":      False,
            "has_no_downstream":    False,
            "is_shadowed":          False,
            "migration_wave":       2,
            "estimated_saving_days":0,
            "llm_recommendation":   "Migrate as-is to PySpark on Databricks.",
            "llm_migration_notes":  "Replace AggregatorStage with groupBy().agg().",
        },
        {
            "job_name":             "JOB_COPY_ONLY",
            "decision":             "Eliminate",
            "rationale":            "Pass-through job — zero transformation stages.",
            "confidence":           90,
            "duplicate_group_id":   None,
            "duplicate_type":       None,
            "similarity_score":     0.0,
            "nearest_duplicate":    None,
            "obsolescence_signals": [{"signal_type": "pass_through", "confidence": 90}],
            "downstream_consumers": [],
            "upstream_dependencies":[],
            "is_pass_through":      True,
            "has_no_downstream":    True,
            "is_shadowed":          False,
            "migration_wave":       4,
            "estimated_saving_days":3,
            "llm_recommendation":   "Replace with Databricks Auto Loader.",
            "llm_migration_notes":  "Use COPY INTO or cloudFiles source.",
        },
    ]

    def test_upsert_rationalization_creates_table(self, repo, db_path):
        """upsert_rationalization() creates table if it doesn't exist."""
        import sqlite3
        repo.create_run("run_rat", "DataStage", "/t", "/t")
        repo.upsert_rationalization("run_rat", self.SAMPLE_FINDINGS)
        with sqlite3.connect(str(db_path)) as conn:
            tables = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        assert "rationalization_findings" in tables

    def test_upsert_rationalization_writes_correct_count(self, repo, db_path):
        """Both findings must be persisted."""
        import sqlite3
        repo.create_run("run_rat2", "DataStage", "/t", "/t")
        repo.upsert_rationalization("run_rat2", self.SAMPLE_FINDINGS)
        with sqlite3.connect(str(db_path)) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM rationalization_findings WHERE run_id='run_rat2'"
            ).fetchone()[0]
        assert count == 2

    def test_get_rationalization_returns_findings(self, repo):
        """get_rationalization_for_run() must return the persisted findings."""
        repo.create_run("run_rat3", "DataStage", "/t", "/t")
        repo.upsert_rationalization("run_rat3", self.SAMPLE_FINDINGS)
        findings = repo.get_rationalization_for_run("run_rat3")
        assert len(findings) == 2
        names = {f["job_name"] for f in findings}
        assert "JOB_ASSET_DEPRECIATION" in names
        assert "JOB_COPY_ONLY" in names

    def test_rationalization_decision_stored_correctly(self, repo):
        """Decision field must be persisted and retrievable."""
        repo.create_run("run_rat4", "DataStage", "/t", "/t")
        repo.upsert_rationalization("run_rat4", self.SAMPLE_FINDINGS)
        findings = repo.get_rationalization_for_run("run_rat4")
        decisions = {f["job_name"]: f["decision"] for f in findings}
        assert decisions["JOB_ASSET_DEPRECIATION"] == "Migrate"
        assert decisions["JOB_COPY_ONLY"]          == "Eliminate"

    def test_get_rationalization_empty_run_returns_list(self, repo):
        """Empty run returns empty list, not an exception."""
        repo.create_run("run_empty_rat", "DataStage", "/t", "/t")
        result = repo.get_rationalization_for_run("run_empty_rat")
        assert result == []


# ══════════════════════════════════════════════════════════════════════════════
# Full DB report
# ══════════════════════════════════════════════════════════════════════════════

class TestFullDBReport:

    def test_get_db_report_returns_all_sections(self, repo, sample_job):
        """get_db_report() must return run, jobs, patterns, rationalization, summary."""
        from models.complexity import ComplexityScoringEngine, ComplexitySignals

        run_id = "run_full"
        repo.create_run(run_id, "DataStage", "/tmp/exports", "/tmp/output")

        job_id = repo.upsert_job(run_id, sample_job)

        cr = ComplexityScoringEngine().score(ComplexitySignals(
            num_transformation_steps=5, has_aggregations=True
        ))
        repo.upsert_complexity(job_id, "run_c", cr)

        repo.upsert_patterns(job_id, run_id, [{
            "pattern_name":    "Agg ETL",
            "pattern_category":"Transformation",
            "_job_name":       "JOB_ASSET_DEPRECIATION",
            "confidence_score":80,
            "complexity":      "Medium",
            "migration_notes": "Rewrite as groupBy.",
            "migration_effort_days": 3,
            "migration_priority": "Medium",
            "reuse_potential": "High",
            "pyspark_skeleton": "df.groupBy(...)",
            "databricks_features": [],
            "regulatory_flags": [],
            "_prompt_version": "3.1.0",
            "_provider": "openai",
        }])

        repo.complete_run(run_id, status="DONE")
        report = repo.get_db_report(run_id)

        assert "run"             in report
        assert "jobs"            in report
        assert "patterns"        in report
        assert "rationalization" in report
        assert "complexity_summary" in report

    def test_get_db_report_jobs_count(self, repo, sample_job):
        """Report must show the correct number of jobs."""
        run_id = "run_count"
        repo.create_run(run_id, "DataStage", "/t", "/t")
        repo.upsert_job(run_id, sample_job)
        report = repo.get_db_report(run_id)
        assert len(report["jobs"]) == 1

    def test_get_db_report_unknown_run_returns_empty(self, repo):
        """Unknown run_id must return a dict with empty/None run key."""
        report = repo.get_db_report("does_not_exist")
        assert report["run"] is None or report["run"] == {}


# ══════════════════════════════════════════════════════════════════════════════
# Orchestrator wiring integration
# ══════════════════════════════════════════════════════════════════════════════

class TestOrchestratorDatabaseWiring:

    def test_orchestrator_has_repo_attribute(self, tmp_path):
        """Orchestrator must expose a .repo attribute after init."""
        from core.settings import Settings
        from llm.gateway import LLMGateway
        from observability.logger import ObservabilityManager
        from agents.orchestrator import Orchestrator
        from unittest.mock import MagicMock
        import tempfile

        log_dir = tmp_path / "logs"
        log_dir.mkdir()
        db_file = log_dir / "test.db"

        with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
            f.write(f"LLM_PROVIDER=openai\nOPENAI_API_KEY=test\n"
                    f"DB_PATH={db_file}\nLOG_DIR={log_dir}\n")
            env = Path(f.name)

        settings = Settings.load(env)
        env.unlink(missing_ok=True)

        obs = ObservabilityManager(str(log_dir), str(tmp_path / "output"),
                                   log_level="ERROR")
        gw  = MagicMock()
        gw.cfg.provider = "openai"
        gw._model_name  = MagicMock(return_value="gpt-4o")

        orch = Orchestrator(settings, gw, obs)
        assert hasattr(orch, "repo"), "Orchestrator must have a .repo attribute"
        assert orch.repo is not None

        obs.close()

    def test_db_file_created_when_orchestrator_inits(self, tmp_path, monkeypatch):
        """The SQLite DB file must exist on disk after Orchestrator.__init__()."""
        from core.settings import Settings
        from observability.logger import ObservabilityManager
        from agents.orchestrator import Orchestrator
        from unittest.mock import MagicMock

        log_dir = tmp_path / "logs"
        log_dir.mkdir()
        db_file = log_dir / "platform.db"

        # Use monkeypatch to override environment variables cleanly,
        # avoiding setdefault bleeding from other tests in the same process.
        monkeypatch.setenv("LLM_PROVIDER",   "openai")
        monkeypatch.setenv("OPENAI_API_KEY", "test")
        monkeypatch.setenv("DB_PATH",        str(db_file))
        monkeypatch.setenv("LOG_DIR",        str(log_dir))
        # Clear any cached value from previous test
        monkeypatch.delenv("AGENT_MAX_RETRIES", raising=False)

        settings = Settings.load(Path("/nonexistent/.env"))   # env file ignored; envvars used

        assert not db_file.exists(), "DB should not exist before Orchestrator init"

        obs = ObservabilityManager(str(log_dir), str(tmp_path / "output"),
                                   log_level="ERROR")
        gw  = MagicMock()
        gw.cfg.provider = "openai"
        gw._model_name  = MagicMock(return_value="gpt-4o")

        Orchestrator(settings, gw, obs)
        assert db_file.exists(), "DB file must exist after Orchestrator init"

        obs.close()

    def test_settings_has_db_path(self, tmp_path):
        """Settings must expose a db_path field with a sensible default."""
        from core.settings import Settings
        import tempfile

        with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
            f.write("LLM_PROVIDER=openai\nOPENAI_API_KEY=test\n")
            env = Path(f.name)

        settings = Settings.load(env)
        env.unlink(missing_ok=True)

        assert hasattr(settings, "db_path")
        assert settings.db_path.endswith(".db")

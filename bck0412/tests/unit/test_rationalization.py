"""
tests/unit/test_rationalization.py
====================================
Unit tests for the RationalizationAgent and its domain models.

Coverage
--------
* RationalizationFinding / DuplicateGroup / ObsolescenceSignal serialisation
* Phase 1 — Transformation fingerprinting (SHA-256)
* Phase 2 — Pairwise Jaccard similarity scoring
* Phase 3 — Duplicate group clustering (Union-Find)
* Phase 4 — Dependency graph construction
* Phase 5 — Obsolescence signal detection (all 6 signal types)
* Decision rules (Migrate / Consolidate / Deprecate / Eliminate)
* Summary compilation
* LLM enrichment (mocked)
* End-to-end agent pipeline run
* Output file writing (JSON, HTML, Excel)

Run:
    pytest tests/unit/test_rationalization.py -v
"""
from __future__ import annotations

import hashlib
import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# ── Fixtures: sample ParsedJob objects ────────────────────────────────────────

def _make_job(
    name: str,
    sources: list[str] = None,
    targets: list[str] = None,
    component_types: dict = None,
    component_count: int = 5,
    has_cdc: bool = False,
    has_streaming: bool = False,
    has_custom_code: bool = False,
    sql_snippets: list[str] = None,
    expressions: list[str] = None,
):
    """Factory for ParsedJob test fixtures."""
    from core.models import ParsedJob
    return ParsedJob(
        job_name        = name,
        file_path       = f"/tmp/{name}.dsx",
        file_size_kb    = 10,
        source_tech     = "DataStage",
        component_count = component_count,
        component_types = component_types or {"CTransformerStage": 2, "OracleConnectorPX": 1},
        source_objects  = sources  or ["schema.orders"],
        target_objects  = targets  or ["dwh.fact_orders"],
        has_cdc         = has_cdc,
        has_streaming   = has_streaming,
        has_custom_code = has_custom_code,
        sql_snippets    = sql_snippets or [],
        expressions     = expressions or [],
        llm_context     = f"=== DATASTAGE JOB: {name} ===",
        raw_excerpt     = f"DSX content for {name}",
    )


@pytest.fixture
def agent(tmp_path):
    """
    Create a RationalizationAgent with a fully configured mock LLM gateway.

    We use a plain MagicMock (not spec=LLMGateway) because cfg is an instance
    attribute set in __init__ and spec= only enforces class-level attributes.
    """
    from agents.rationalization_agent import RationalizationAgent
    from llm.gateway import LLMResponse
    from observability.logger import ObservabilityManager

    obs = ObservabilityManager(
        log_dir    = str(tmp_path / "logs"),
        output_dir = str(tmp_path / "output"),
        log_level  = "ERROR",
    )

    # Build a fully configured mock gateway (no spec= to avoid __init__ attr issues)
    gw          = MagicMock()
    gw.cfg      = MagicMock()
    gw.cfg.provider = "openai"
    gw._model_name  = MagicMock(return_value="gpt-4o")
    # Default: return an empty array so LLM enrichment is a no-op in most tests
    gw.complete = MagicMock(return_value=LLMResponse(
        text=json.dumps([]),
        input_tokens=10, output_tokens=20,
        model="gpt-4o", provider="openai",
    ))

    a = RationalizationAgent(gw, obs)
    yield a
    obs.close()


@pytest.fixture
def ctx(tmp_path):
    """Create a minimal PipelineContext."""
    from core.models import FileType, PipelineContext
    return PipelineContext(
        file_type  = FileType.DATASTAGE,
        input_dir  = str(tmp_path / "input"),
        output_dir = str(tmp_path / "output"),
    )


# ══════════════════════════════════════════════════════════════════════════════
# Domain model tests
# ══════════════════════════════════════════════════════════════════════════════

class TestRationalizationModels:

    def test_finding_to_dict_has_required_keys(self):
        from models.rationalization import (
            RationalizationDecision, RationalizationFinding
        )
        f = RationalizationFinding(
            job_name   = "test_job",
            decision   = RationalizationDecision.MIGRATE,
            rationale  = "Unique job, active consumers.",
            confidence = 82,
        )
        d = f.to_dict()
        for key in ("job_name", "decision", "rationale", "confidence",
                    "duplicate_group_id", "duplicate_type", "similarity_score",
                    "obsolescence_signals", "downstream_consumers",
                    "upstream_dependencies", "is_pass_through",
                    "has_no_downstream", "migration_wave", "estimated_saving_days"):
            assert key in d, f"Missing key: {key}"

    def test_finding_decision_serialised_as_string(self):
        from models.rationalization import RationalizationDecision, RationalizationFinding
        f = RationalizationFinding(
            job_name="j", decision=RationalizationDecision.ELIMINATE,
            rationale="empty", confidence=90,
        )
        assert f.to_dict()["decision"] == "Eliminate"

    def test_duplicate_group_serialisation(self):
        from models.rationalization import DuplicateGroup, DuplicateType
        g = DuplicateGroup(
            group_id   = "abc",
            jobs       = ["job_a", "job_b"],
            primary_job= "job_a",
            duplicate_jobs = ["job_b"],
            duplicate_type = DuplicateType.STRUCTURAL,
            similarity_score = 0.92,
            evidence   = ["Same target table: orders"],
        )
        assert g.primary_job == "job_a"
        assert g.duplicate_type.value == "Structural"

    def test_summary_to_dict_keys(self):
        from models.rationalization import RationalizationSummary
        s = RationalizationSummary(
            total_jobs=10, migrate_count=6, consolidate_count=2,
            deprecate_count=1, eliminate_count=1,
            duplicate_groups=[], total_saving_days=15,
            rationalization_rate=40.0, migration_waves={}, findings=[],
        )
        d = s.to_dict()
        for k in ("total_jobs","migrate_count","consolidate_count",
                  "deprecate_count","eliminate_count","rationalization_rate",
                  "total_saving_days","migration_waves"):
            assert k in d


# ══════════════════════════════════════════════════════════════════════════════
# Phase 1 — Fingerprinting
# ══════════════════════════════════════════════════════════════════════════════

class TestFingerprinting:

    def test_identical_jobs_produce_same_fingerprint(self, agent):
        j1 = _make_job("job_a", sources=["schema.src"], targets=["dwh.tgt"],
                       component_types={"CTransformerStage": 2})
        j2 = _make_job("job_b", sources=["schema.src"], targets=["dwh.tgt"],
                       component_types={"CTransformerStage": 2})
        fps = agent._compute_fingerprints([j1, j2])
        assert fps["job_a"] == fps["job_b"]

    def test_different_stages_produce_different_fingerprints(self, agent):
        j1 = _make_job("job_a", component_types={"CTransformerStage": 2})
        j2 = _make_job("job_b", component_types={"AggregatorStage": 1, "JoinStage": 1})
        fps = agent._compute_fingerprints([j1, j2])
        assert fps["job_a"] != fps["job_b"]

    def test_fingerprint_is_16_chars(self, agent):
        j = _make_job("job_x")
        fps = agent._compute_fingerprints([j])
        assert len(fps["job_x"]) == 16

    def test_fingerprint_ignores_job_name(self, agent):
        j1 = _make_job("alpha", sources=["s1"], targets=["t1"],
                       component_types={"JoinStage": 1})
        j2 = _make_job("beta",  sources=["s1"], targets=["t1"],
                       component_types={"JoinStage": 1})
        fps = agent._compute_fingerprints([j1, j2])
        assert fps["alpha"] == fps["beta"]

    def test_fingerprint_normalises_case_and_schema(self, agent):
        """Tables in different schemas but same base name should match."""
        j1 = _make_job("job_a", sources=["SCHEMA_A.orders"], targets=["DWH.FACT_ORDERS"])
        j2 = _make_job("job_b", sources=["schema_b.orders"], targets=["dwh.fact_orders"])
        fps = agent._compute_fingerprints([j1, j2])
        assert fps["job_a"] == fps["job_b"]


# ══════════════════════════════════════════════════════════════════════════════
# Phase 2 — Jaccard similarity
# ══════════════════════════════════════════════════════════════════════════════

class TestJaccardSimilarity:

    def test_identical_jobs_score_1(self, agent):
        j1 = _make_job("a", sources=["s1"], targets=["t1"],
                       component_types={"JoinStage":1})
        j2 = _make_job("b", sources=["s1"], targets=["t1"],
                       component_types={"JoinStage":1})
        score = agent._jaccard_score(j1, j2)
        assert score.combined_score == 1.0

    def test_disjoint_jobs_score_0(self, agent):
        j1 = _make_job("a", sources=["s1"], targets=["t1"],
                       component_types={"JoinStage":1})
        j2 = _make_job("b", sources=["s2"], targets=["t2"],
                       component_types={"AggregatorStage":1})
        score = agent._jaccard_score(j1, j2)
        assert score.combined_score == 0.0

    def test_partial_overlap_in_range(self, agent):
        j1 = _make_job("a", sources=["s1","s2"], targets=["t1","t2"],
                       component_types={"JoinStage":1,"SortStage":1})
        j2 = _make_job("b", sources=["s1","s3"], targets=["t1","t3"],
                       component_types={"JoinStage":1,"FilterStage":1})
        score = agent._jaccard_score(j1, j2)
        assert 0.0 < score.combined_score < 1.0

    def test_weights_sum_to_one(self, agent):
        """Verify weights: source 0.35 + target 0.35 + stage_type 0.30 = 1.0"""
        j1 = _make_job("a", sources=["s"], targets=["t"],
                       component_types={"X":1})
        j2 = _make_job("b", sources=["s"], targets=["t"],
                       component_types={"X":1})
        score = agent._jaccard_score(j1, j2)
        # All three Jaccards are 1.0 → combined must be 1.0
        expected = 0.35*1.0 + 0.35*1.0 + 0.30*1.0
        assert abs(score.combined_score - expected) < 0.001

    def test_matrix_only_includes_above_threshold_pairs(self, agent):
        jobs = [
            _make_job("high_sim_a", sources=["s1"], targets=["t1"]),
            _make_job("high_sim_b", sources=["s1"], targets=["t1"]),
            _make_job("unique",     sources=["sZ"], targets=["tZ"]),
        ]
        matrix = agent._compute_similarity_matrix(jobs)
        assert len(matrix) >= 1
        # The unique job pair should not appear
        unique_pairs = [k for k in matrix if "unique" in k]
        assert len(unique_pairs) == 0

    def test_empty_sets_both_empty_is_max(self, agent):
        """Two jobs with no tables/stages → both empty → Jaccard = 1.0"""
        score = agent._jaccard(set(), set())
        assert score == 1.0

    def test_one_empty_set_is_zero(self, agent):
        score = agent._jaccard({"a"}, set())
        assert score == 0.0


# ══════════════════════════════════════════════════════════════════════════════
# Phase 3 — Duplicate clustering
# ══════════════════════════════════════════════════════════════════════════════

class TestDuplicateClustering:

    def test_exact_duplicate_forms_group(self, agent):
        j1 = _make_job("job_a", sources=["s1"], targets=["t1"],
                       component_types={"CTransformerStage":2})
        j2 = _make_job("job_b", sources=["s1"], targets=["t1"],
                       component_types={"CTransformerStage":2})
        fps    = agent._compute_fingerprints([j1, j2])
        matrix = agent._compute_similarity_matrix([j1, j2])
        groups = agent._cluster_duplicates([j1, j2], matrix, fps)
        assert len(groups) == 1
        assert set(groups[0].jobs) == {"job_a", "job_b"}

    def test_primary_is_highest_component_count(self, agent):
        j1 = _make_job("small", sources=["s1"], targets=["t1"],
                       component_types={"CTransformerStage":1}, component_count=3)
        j2 = _make_job("large", sources=["s1"], targets=["t1"],
                       component_types={"CTransformerStage":1}, component_count=10)
        fps    = agent._compute_fingerprints([j1, j2])
        matrix = agent._compute_similarity_matrix([j1, j2])
        groups = agent._cluster_duplicates([j1, j2], matrix, fps)
        assert groups[0].primary_job == "large"
        assert "small" in groups[0].duplicate_jobs

    def test_unique_jobs_form_no_groups(self, agent):
        j1 = _make_job("unique_a", sources=["sA"], targets=["tA"])
        j2 = _make_job("unique_b", sources=["sB"], targets=["tB"])
        fps    = agent._compute_fingerprints([j1, j2])
        matrix = agent._compute_similarity_matrix([j1, j2])
        groups = agent._cluster_duplicates([j1, j2], matrix, fps)
        assert len(groups) == 0

    def test_three_way_duplicate_cluster(self, agent):
        jobs = [
            _make_job(f"dup_{i}", sources=["src.orders"], targets=["dwh.fact"],
                      component_types={"CTransformerStage":2})
            for i in range(3)
        ]
        fps    = agent._compute_fingerprints(jobs)
        matrix = agent._compute_similarity_matrix(jobs)
        groups = agent._cluster_duplicates(jobs, matrix, fps)
        assert len(groups) == 1
        assert len(groups[0].jobs) == 3

    def test_consolidation_saving_days_calculated(self, agent):
        j1 = _make_job("primary", sources=["s"], targets=["t"],
                       component_types={"X":1}, component_count=10)
        j2 = _make_job("dup1",    sources=["s"], targets=["t"],
                       component_types={"X":1}, component_count=5)
        j3 = _make_job("dup2",    sources=["s"], targets=["t"],
                       component_types={"X":1}, component_count=5)
        fps    = agent._compute_fingerprints([j1, j2, j3])
        matrix = agent._compute_similarity_matrix([j1, j2, j3])
        groups = agent._cluster_duplicates([j1, j2, j3], matrix, fps)
        # 2 duplicates × 3 days = 6 days
        assert groups[0].consolidation_saving_days == 6


# ══════════════════════════════════════════════════════════════════════════════
# Phase 4 — Dependency graph
# ══════════════════════════════════════════════════════════════════════════════

class TestDependencyGraph:

    def test_linear_chain_detected(self, agent):
        """job_a writes to stg.t → job_b reads stg.t → job_c reads dwh.t"""
        j_a = _make_job("job_a", sources=["raw.orders"], targets=["stg.orders"])
        j_b = _make_job("job_b", sources=["stg.orders"], targets=["dwh.fact_orders"])
        j_c = _make_job("job_c", sources=["dwh.fact_orders"], targets=["rpt.summary"])
        graph = agent._build_dependency_graph([j_a, j_b, j_c])
        assert "job_b" in graph["downstream"]["job_a"]
        assert "job_c" in graph["downstream"]["job_b"]

    def test_orphan_target_has_no_downstream(self, agent):
        j1 = _make_job("job_leaf", sources=["stg.t"], targets=["rpt.final"])
        j2 = _make_job("job_other", sources=["raw.x"], targets=["stg.y"])
        graph = agent._build_dependency_graph([j1, j2])
        assert "job_leaf"  in graph["no_downstream"]
        assert "job_other" in graph["no_downstream"]

    def test_upstream_populated(self, agent):
        j_producer = _make_job("producer", sources=["raw.s"], targets=["stg.t"])
        j_consumer = _make_job("consumer", sources=["stg.t"], targets=["dwh.f"])
        graph = agent._build_dependency_graph([j_producer, j_consumer])
        assert "producer" in graph["upstream"]["consumer"]

    def test_self_loop_not_created(self, agent):
        """A job whose target == source should not have self as downstream."""
        j = _make_job("self_ref", sources=["stg.t"], targets=["stg.t"])
        graph = agent._build_dependency_graph([j])
        assert "self_ref" not in graph["downstream"]["self_ref"]


# ══════════════════════════════════════════════════════════════════════════════
# Phase 5 — Obsolescence signals
# ══════════════════════════════════════════════════════════════════════════════

class TestObsolescenceSignals:

    def _signals_for(self, agent, jobs, duplicate_groups=None):
        dep  = agent._build_dependency_graph(jobs)
        return agent._detect_obsolescence(jobs, dep, duplicate_groups or [])

    def test_no_downstream_signal(self, agent):
        j = _make_job("orphan", sources=["src.t"], targets=["rpt.t"])
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("orphan", [])]
        assert "no_downstream" in types

    def test_pass_through_signal_zero_transforms(self, agent):
        """All stages are connector types → pass_through signal."""
        j = _make_job("copy_job",
                      component_types={"OracleConnectorPX": 2},
                      component_count=2)
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("copy_job", [])]
        assert "pass_through" in types

    def test_pass_through_confidence_is_high(self, agent):
        j = _make_job("pure_copy", component_types={"OracleConnectorPX": 2},
                      component_count=2)
        sigs = self._signals_for(agent, [j])
        pt_sigs = [s for s in sigs.get("pure_copy",[]) if s.signal_type=="pass_through"]
        assert pt_sigs[0].confidence >= 85

    def test_shadowed_signal_for_non_primary_duplicate(self, agent):
        from models.rationalization import DuplicateGroup, DuplicateType
        j1 = _make_job("primary_v2", component_count=10)
        j2 = _make_job("shadow_v1",  component_count=5)
        grp = DuplicateGroup(
            group_id="g1", jobs=["primary_v2","shadow_v1"],
            primary_job="primary_v2", duplicate_jobs=["shadow_v1"],
            duplicate_type=DuplicateType.STRUCTURAL, similarity_score=0.90,
        )
        sigs = self._signals_for(agent, [j1, j2], [grp])
        types = [s.signal_type for s in sigs.get("shadow_v1", [])]
        assert "shadowed" in types

    def test_shadowed_not_applied_to_primary(self, agent):
        from models.rationalization import DuplicateGroup, DuplicateType
        j1 = _make_job("primary",    component_count=10)
        j2 = _make_job("duplicate",  component_count=5)
        grp = DuplicateGroup(
            group_id="g2", jobs=["primary","duplicate"],
            primary_job="primary", duplicate_jobs=["duplicate"],
            duplicate_type=DuplicateType.NEAR_DUPLICATE, similarity_score=0.85,
        )
        sigs = self._signals_for(agent, [j1, j2], [grp])
        types = [s.signal_type for s in sigs.get("primary", [])]
        assert "shadowed" not in types

    def test_empty_job_signal(self, agent):
        j = _make_job("empty_job", component_count=1, sql_snippets=[], expressions=[])
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("empty_job", [])]
        assert "empty" in types

    def test_naming_pattern_OLD(self, agent):
        j = _make_job("LOAD_CUSTOMER_OLD")
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("LOAD_CUSTOMER_OLD", [])]
        assert "naming_pattern" in types

    def test_naming_pattern_BAK(self, agent):
        j = _make_job("ETL_ORDERS_BAK")
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("ETL_ORDERS_BAK", [])]
        assert "naming_pattern" in types

    def test_naming_pattern_copy(self, agent):
        j = _make_job("FACT_LOAD_COPY")
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("FACT_LOAD_COPY", [])]
        assert "naming_pattern" in types

    def test_naming_pattern_TEST(self, agent):
        j = _make_job("ORDER_ETL_TEST")
        sigs = self._signals_for(agent, [j])
        types = [s.signal_type for s in sigs.get("ORDER_ETL_TEST", [])]
        assert "naming_pattern" in types

    def test_superseded_signal_lower_version(self, agent):
        j_v1 = _make_job("CUST_LOAD_V1")
        j_v2 = _make_job("CUST_LOAD_V2")
        sigs  = self._signals_for(agent, [j_v1, j_v2])
        types_v1 = [s.signal_type for s in sigs.get("CUST_LOAD_V1", [])]
        types_v2 = [s.signal_type for s in sigs.get("CUST_LOAD_V2", [])]
        assert "superseded" in types_v1
        assert "superseded" not in types_v2

    def test_active_complex_job_gets_no_signals(self, agent):
        """Producer job with active downstream should get no obsolescence signals."""
        j_producer = _make_job("active_etl",
                               sources=["raw.orders"], targets=["stg.orders"],
                               component_count=12, has_custom_code=True)
        j_consumer = _make_job("downstream_job",
                               sources=["stg.orders"], targets=["dwh.fact"])
        sigs = self._signals_for(agent, [j_producer, j_consumer])
        # Producer has a consumer so no_downstream should NOT fire
        producer_sigs = [s for s in sigs.get("active_etl",[])
                         if s.signal_type == "no_downstream"]
        assert len(producer_sigs) == 0


# ══════════════════════════════════════════════════════════════════════════════
# Decision rules
# ══════════════════════════════════════════════════════════════════════════════

class TestDecisionRules:

    def _run_decide(self, agent, job, signals, grp=None, is_primary=False, is_dup=False,
                    dep_graph=None, cr=None):
        if dep_graph is None:
            dep_graph = {"downstream":{}, "upstream":{}, "no_downstream":set()}
        return agent._decide(job, signals, grp, is_primary, is_dup, dep_graph, cr or {})

    def test_eliminate_for_pass_through(self, agent):
        from models.rationalization import ObsolescenceSignal
        j = _make_job("pure_copy")
        sig = ObsolescenceSignal("pure_copy","pass_through","Pure copy",90,["All connectors"])
        decision, conf, _ = self._run_decide(agent, j, [sig])
        assert decision.value == "Eliminate"
        assert conf >= 85

    def test_eliminate_for_empty_job(self, agent):
        from models.rationalization import ObsolescenceSignal
        j = _make_job("empty_j", component_count=1)
        sig = ObsolescenceSignal("empty_j","empty","Empty job",92,["< 2 stages"])
        decision, conf, _ = self._run_decide(agent, j, [sig])
        assert decision.value == "Eliminate"

    def test_eliminate_for_old_naming(self, agent):
        from models.rationalization import ObsolescenceSignal
        j = _make_job("ETL_JOB_OLD")
        sig = ObsolescenceSignal("ETL_JOB_OLD","naming_pattern","_OLD suffix",80,["_OLD$"])
        decision, _, _ = self._run_decide(agent, j, [sig])
        assert decision.value == "Eliminate"

    def test_consolidate_for_non_primary_duplicate(self, agent):
        from models.rationalization import DuplicateGroup, DuplicateType
        grp = DuplicateGroup(
            group_id="g", jobs=["primary","dup"],
            primary_job="primary", duplicate_jobs=["dup"],
            duplicate_type=DuplicateType.STRUCTURAL, similarity_score=0.92,
        )
        j = _make_job("dup")
        decision, conf, _ = self._run_decide(agent, j, [], grp=grp, is_dup=True)
        assert decision.value == "Consolidate"
        assert conf >= 75

    def test_deprecate_for_no_downstream_plus_signal(self, agent):
        from models.rationalization import ObsolescenceSignal
        j = _make_job("dangling_job")
        sig = ObsolescenceSignal("dangling_job","no_downstream","No consumers",75,[])
        decision, conf, _ = self._run_decide(agent, j, [sig])
        assert decision.value == "Deprecate"
        assert conf >= 60

    def test_migrate_for_unique_active_job(self, agent):
        j = _make_job("active_unique", component_count=15, has_custom_code=True)
        dep = {"downstream": {"active_unique": ["consumer1"]},
               "upstream":   {"active_unique": []},
               "no_downstream": set()}
        decision, conf, _ = self._run_decide(agent, j, [], dep_graph=dep,
                                             cr={"tier": "Complex"})
        assert decision.value == "Migrate"
        assert conf >= 75

    def test_migrate_not_eliminate_without_signal(self, agent):
        """A job with no signals and no duplicates should default to Migrate."""
        j = _make_job("normal_job", component_count=8)
        decision, _, _ = self._run_decide(agent, j, [])
        assert decision.value == "Migrate"


# ══════════════════════════════════════════════════════════════════════════════
# Migration wave assignment
# ══════════════════════════════════════════════════════════════════════════════

class TestMigrationWaveAssignment:

    def test_eliminate_always_wave_4(self, agent):
        from models.rationalization import RationalizationDecision
        wave = agent._assign_wave(RationalizationDecision.ELIMINATE, {}, {}, "j")
        assert wave == 4

    def test_deprecate_wave_3(self, agent):
        from models.rationalization import RationalizationDecision
        wave = agent._assign_wave(RationalizationDecision.DEPRECATE, {}, {}, "j")
        assert wave == 3

    def test_consolidate_wave_2(self, agent):
        from models.rationalization import RationalizationDecision
        wave = agent._assign_wave(RationalizationDecision.CONSOLIDATE, {}, {}, "j")
        assert wave == 2

    def test_migrate_simple_no_upstream_wave_1(self, agent):
        from models.rationalization import RationalizationDecision
        dep = {"upstream": {"j": []}, "downstream": {"j": ["consumer"]}}
        wave = agent._assign_wave(
            RationalizationDecision.MIGRATE,
            {"tier": "Simple"}, dep, "j"
        )
        assert wave == 1

    def test_migrate_complex_wave_2(self, agent):
        from models.rationalization import RationalizationDecision
        dep = {"upstream": {"j": ["upstream_job"]}, "downstream": {"j": []}}
        wave = agent._assign_wave(
            RationalizationDecision.MIGRATE,
            {"tier": "Complex"}, dep, "j"
        )
        assert wave == 2


# ══════════════════════════════════════════════════════════════════════════════
# Summary compilation
# ══════════════════════════════════════════════════════════════════════════════

class TestSummaryCompilation:

    def _make_finding(self, name, decision_str, wave=2):
        from models.rationalization import RationalizationDecision, RationalizationFinding
        return RationalizationFinding(
            job_name=name,
            decision=RationalizationDecision(decision_str),
            rationale="test", confidence=80,
            migration_wave=wave, estimated_saving_days=3,
        )

    def test_counts_correct(self, agent):
        findings = [
            self._make_finding("a", "Migrate"),
            self._make_finding("b", "Migrate"),
            self._make_finding("c", "Consolidate"),
            self._make_finding("d", "Deprecate"),
            self._make_finding("e", "Eliminate"),
        ]
        summary = agent._compile_summary(findings, [])
        assert summary.total_jobs       == 5
        assert summary.migrate_count    == 2
        assert summary.consolidate_count== 1
        assert summary.deprecate_count  == 1
        assert summary.eliminate_count  == 1

    def test_rationalization_rate_calculation(self, agent):
        findings = [
            self._make_finding("a", "Migrate"),
            self._make_finding("b", "Consolidate"),
            self._make_finding("c", "Eliminate"),
            self._make_finding("d", "Eliminate"),
        ]
        summary = agent._compile_summary(findings, [])
        # 3 non-migrate out of 4 = 75%
        assert abs(summary.rationalization_rate - 75.0) < 0.5

    def test_migration_waves_populated(self, agent):
        findings = [
            self._make_finding("a", "Migrate", wave=1),
            self._make_finding("b", "Migrate", wave=2),
            self._make_finding("c", "Eliminate", wave=4),
        ]
        summary = agent._compile_summary(findings, [])
        assert "a" in summary.migration_waves.get("1", [])
        assert "b" in summary.migration_waves.get("2", [])
        assert "c" in summary.migration_waves.get("4", [])

    def test_total_saving_days_summed(self, agent):
        findings = [
            self._make_finding("a", "Eliminate"),
            self._make_finding("b", "Consolidate"),
            self._make_finding("c", "Migrate"),
        ]
        summary = agent._compile_summary(findings, [])
        assert summary.total_saving_days == 9   # 3 findings × 3 days each


# ══════════════════════════════════════════════════════════════════════════════
# Output file writing
# ══════════════════════════════════════════════════════════════════════════════

class TestOutputWriting:

    def _make_summary_and_findings(self):
        from models.rationalization import (
            RationalizationDecision, RationalizationFinding, RationalizationSummary
        )
        findings = [
            RationalizationFinding("job_a", RationalizationDecision.MIGRATE,
                                   "Unique active job.", 82, migration_wave=1),
            RationalizationFinding("job_b", RationalizationDecision.ELIMINATE,
                                   "Pass-through job.", 90,
                                   is_pass_through=True, migration_wave=4,
                                   estimated_saving_days=3),
        ]
        summary = RationalizationSummary(
            total_jobs=2, migrate_count=1, consolidate_count=0,
            deprecate_count=0, eliminate_count=1,
            duplicate_groups=[], total_saving_days=3,
            rationalization_rate=50.0, migration_waves={"1":["job_a"],"4":["job_b"]},
            findings=[f.to_dict() for f in findings],
        )
        return findings, summary

    def test_json_summary_written(self, agent, tmp_path):
        findings, summary = self._make_summary_and_findings()
        out = tmp_path / "output"
        out.mkdir(exist_ok=True)
        written = agent._write_outputs(findings, summary, [], out)
        json_files = [w for w in written if w.endswith(".json")]
        assert any("rationalization_summary" in w for w in json_files)
        # Verify valid JSON
        for jf in json_files:
            data = json.loads(Path(jf).read_text())
            assert data  # non-empty

    def test_findings_json_written(self, agent, tmp_path):
        findings, summary = self._make_summary_and_findings()
        out = tmp_path / "output"; out.mkdir(exist_ok=True)
        written = agent._write_outputs(findings, summary, [], out)
        # Use specific filename to avoid matching "findings" key in summary.json
        findings_path = next(
            (w for w in written if w.endswith("rationalization_findings.json")), None
        )
        assert findings_path is not None, f"findings.json not in: {written}"
        data = json.loads(Path(findings_path).read_text())
        assert isinstance(data, list), f"Expected list, got {type(data)}"
        assert len(data) == 2
        assert data[0]["job_name"] in ("job_a", "job_b")

    def test_html_report_written(self, agent, tmp_path):
        findings, summary = self._make_summary_and_findings()
        out = tmp_path / "output"; out.mkdir(exist_ok=True)
        written = agent._write_outputs(findings, summary, [], out)
        html_files = [w for w in written if w.endswith(".html")]
        assert html_files
        content = Path(html_files[0]).read_text()
        assert "Rationalization" in content
        assert "job_a" in content
        assert "job_b" in content

    def test_html_contains_all_decisions(self, agent, tmp_path):
        from models.rationalization import (
            RationalizationDecision, RationalizationFinding, RationalizationSummary
        )
        findings = [
            RationalizationFinding(f"job_{d}", RationalizationDecision(d),
                                   "test", 80)
            for d in ["Migrate","Consolidate","Deprecate","Eliminate"]
        ]
        summary = RationalizationSummary(4,1,1,1,1,[],0,75.0,{},
                                         [f.to_dict() for f in findings])
        out = tmp_path / "output"; out.mkdir(exist_ok=True)
        written = agent._write_outputs(findings, summary, [], out)
        html = Path(next(w for w in written if w.endswith(".html"))).read_text()
        for d in ["Migrate","Consolidate","Deprecate","Eliminate"]:
            assert d in html


# ══════════════════════════════════════════════════════════════════════════════
# LLM enrichment (mocked)
# ══════════════════════════════════════════════════════════════════════════════

class TestLLMEnrichment:

    def _make_finding(self, name):
        from models.rationalization import RationalizationDecision, RationalizationFinding
        return RationalizationFinding(
            job_name=name, decision=RationalizationDecision.MIGRATE,
            rationale="Deterministic rationale.", confidence=70,
        )

    def test_llm_updates_decision(self, agent, ctx, tmp_path):
        from llm.gateway import LLMResponse
        from models.rationalization import RationalizationDecision
        ctx.output_dir = str(tmp_path / "output")

        finding = self._make_finding("test_job")
        agent.gw.complete.return_value = LLMResponse(
            text=json.dumps([{
                "job_name": "test_job",
                "validated_decision": "Consolidate",
                "rationale": "LLM says: merge with partner.",
                "migration_notes": "Engineer: merge into X.",
                "migration_wave": 2,
                "confidence_adjustment": 10,
                "consolidation_target": "partner_job",
            }]),
            input_tokens=50, output_tokens=30, model="gpt-4o", provider="openai",
        )
        enriched = agent._enrich_with_llm([finding], ctx)
        assert enriched[0].decision == RationalizationDecision.CONSOLIDATE
        assert "merge" in enriched[0].rationale.lower()
        assert enriched[0].confidence == 80  # 70 + 10

    def test_llm_failure_keeps_deterministic(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        finding = self._make_finding("safe_job")
        agent.gw.complete.side_effect = RuntimeError("API timeout")
        enriched = agent._enrich_with_llm([finding], ctx)
        # Should keep original decision — no exception raised
        from models.rationalization import RationalizationDecision
        assert enriched[0].decision == RationalizationDecision.MIGRATE

    def test_llm_invalid_json_falls_back(self, agent, ctx, tmp_path):
        from llm.gateway import LLMResponse
        ctx.output_dir = str(tmp_path / "output")
        finding = self._make_finding("fallback_job")
        agent.gw.complete.return_value = LLMResponse(
            text="not json at all !!!",
            input_tokens=5, output_tokens=5, model="gpt-4o", provider="openai",
        )
        enriched = agent._enrich_with_llm([finding], ctx)
        from models.rationalization import RationalizationDecision
        assert enriched[0].decision == RationalizationDecision.MIGRATE

    def test_llm_rationale_replaces_if_richer(self, agent, ctx, tmp_path):
        from llm.gateway import LLMResponse
        ctx.output_dir = str(tmp_path / "output")
        finding = self._make_finding("enrich_job")
        long_rationale = "A" * 200  # longer than deterministic
        agent.gw.complete.return_value = LLMResponse(
            text=json.dumps([{
                "job_name": "enrich_job",
                "validated_decision": "Migrate",
                "rationale": long_rationale,
                "migration_notes": "details",
                "migration_wave": 1,
                "confidence_adjustment": 0,
                "consolidation_target": None,
            }]),
            input_tokens=20, output_tokens=40, model="gpt-4o", provider="openai",
        )
        enriched = agent._enrich_with_llm([finding], ctx)
        assert enriched[0].rationale == long_rationale


# ══════════════════════════════════════════════════════════════════════════════
# Full end-to-end agent run
# ══════════════════════════════════════════════════════════════════════════════

class TestRationalizationAgentEndToEnd:

    def _build_portfolio(self):
        """
        Build a realistic 8-job portfolio with various rationalization signals.

        Job naming avoids _V[0-9]+ suffix on duplicate pairs to prevent the naming-pattern
        signal from firing before the consolidate rule (those are tested
        separately in TestObsolescenceSignals).
        """
        return [
            # Active unique jobs — should be MIGRATE
            _make_job("CDC_ORDERS",     sources=["raw.orders"],  targets=["stg.orders"],
                      component_types={"ChangeCapture":1,"CTransformerStage":3},
                      component_count=8, has_cdc=True),
            _make_job("SCD_CUSTOMER",   sources=["stg.customer"],targets=["dwh.dim_customer"],
                      component_types={"SCDStage":1,"LookupStage":2},
                      component_count=6),
            # Near-duplicate pair (same sources+targets, same stage types) — lower → CONSOLIDATE
            _make_job("LOAD_FACT_ORIG", sources=["stg.orders"],  targets=["dwh.fact_orders"],
                      component_types={"CTransformerStage":2},   component_count=5),
            _make_job("LOAD_FACT_NEW",  sources=["stg.orders"],  targets=["dwh.fact_orders"],
                      component_types={"CTransformerStage":2},   component_count=8),
            # Pass-through (all connectors, zero transforms) — ELIMINATE
            _make_job("COPY_JOB",       sources=["raw.x"],       targets=["stg.x"],
                      component_types={"OracleConnectorPX":2},   component_count=2),
            # Old naming pattern — ELIMINATE
            _make_job("ETL_ORDERS_OLD", sources=["raw.o"],       targets=["stg.o"],
                      component_types={"CTransformerStage":1},   component_count=3),
            # Versioned pair — V1 superseded — ELIMINATE (naming + superseded signals)
            _make_job("CUST_LOAD_V1",   sources=["raw.cust"],    targets=["stg.cust"],
                      component_types={"JoinStage":1},           component_count=4),
            _make_job("CUST_LOAD_V2",   sources=["raw.cust"],    targets=["stg.cust_v2"],
                      component_types={"JoinStage":1,"SortStage":1}, component_count=5),
        ]

    def test_agent_populates_rationalization_results(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        assert isinstance(ctx.rationalization_results, dict)
        assert "findings" in ctx.rationalization_results
        assert "summary"  in ctx.rationalization_results

    def test_findings_count_matches_job_count(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        assert len(ctx.rationalization_results["findings"]) == len(ctx.parsed_jobs)

    def test_pass_through_job_eliminated(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        findings_map = {
            f["job_name"]: f for f in ctx.rationalization_results["findings"]
        }
        assert findings_map["COPY_JOB"]["decision"] == "Eliminate"

    def test_old_suffix_job_eliminated(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        findings_map = {
            f["job_name"]: f for f in ctx.rationalization_results["findings"]
        }
        assert findings_map["ETL_ORDERS_OLD"]["decision"] == "Eliminate"

    def test_v1_superseded_by_v2(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        findings_map = {
            f["job_name"]: f for f in ctx.rationalization_results["findings"]
        }
        # V1 should be Eliminate (superseded)
        assert findings_map["CUST_LOAD_V1"]["decision"] == "Eliminate"

    def test_duplicate_pair_consolidate_decision(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        findings_map = {
            f["job_name"]: f for f in ctx.rationalization_results["findings"]
        }
        # LOAD_FACT_ORIG (lower component_count=5) should be Consolidate into NEW
        v1 = findings_map["LOAD_FACT_ORIG"]
        v2 = findings_map["LOAD_FACT_NEW"]
        assert v1["decision"] == "Consolidate"
        assert v2["decision"] != "Consolidate"   # primary stays as Migrate

    def test_active_cdc_job_migrated(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        findings_map = {
            f["job_name"]: f for f in ctx.rationalization_results["findings"]
        }
        assert findings_map["CDC_ORDERS"]["decision"] == "Migrate"

    def test_summary_rationalization_rate_nonzero(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        rate = ctx.rationalization_results["summary"]["rationalization_rate"]
        assert rate > 0

    def test_output_files_written(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        result = agent._execute(ctx)
        written = result.get("files_written", [])
        assert any("rationalization_summary.json" in w for w in written)
        assert any("rationalization_findings.json" in w for w in written)
        assert any("rationalization_report.html" in w for w in written)

    def test_empty_portfolio_skipped(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = []
        result = agent._execute(ctx)
        assert result.get("skipped") is True

    def test_agent_run_via_run_method(self, agent, ctx, tmp_path):
        """Test via the BaseAgent.run() entry point (includes observability wiring)."""
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent.run(ctx)
        assert len(ctx.agent_results) == 1
        assert ctx.agent_results[0].agent_name == "RationalizationAgent"

    def test_output_json_is_valid(self, agent, ctx, tmp_path):
        ctx.output_dir = str(tmp_path / "output")
        (tmp_path / "output").mkdir(exist_ok=True)
        ctx.parsed_jobs = self._build_portfolio()
        agent._execute(ctx)
        out_dir = tmp_path / "output" / ctx.run_id
        summary_data = json.loads((out_dir/"rationalization_summary.json").read_text())
        assert summary_data["total_jobs"] == len(ctx.parsed_jobs)
        findings_data = json.loads((out_dir/"rationalization_findings.json").read_text())
        assert len(findings_data) == len(ctx.parsed_jobs)


# ══════════════════════════════════════════════════════════════════════════════
# Orchestrator integration
# ══════════════════════════════════════════════════════════════════════════════

class TestOrchestratorIntegration:

    def test_rationalization_agent_in_pipeline(self):
        """Verify RationalizationAgent is wired into the orchestrator between
        ComplexityScorerAgent and EnrichmentAgent."""
        from agents.orchestrator import Orchestrator
        from agents.rationalization_agent import RationalizationAgent
        from agents.complexity_agent import ComplexityScorerAgent
        from agents.enrichment_agent import EnrichmentAgent

        obs = MagicMock()
        gw  = MagicMock()
        gw.cfg.provider = "openai"
        gw._model_name  = MagicMock(return_value="gpt-4o")

        from core.settings import Settings
        with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
            f.write("LLM_PROVIDER=openai\nOPENAI_API_KEY=test\n")
            env = Path(f.name)
        settings = Settings.load(env)
        env.unlink(missing_ok=True)

        orch = Orchestrator(settings, gw, obs)
        agent_names = [type(a).__name__ for a in orch._agents]

        assert "RationalizationAgent" in agent_names

        # Verify position: between ComplexityScorerAgent and EnrichmentAgent
        rat_idx = agent_names.index("RationalizationAgent")
        cmp_idx = agent_names.index("ComplexityScorerAgent")
        enr_idx = agent_names.index("EnrichmentAgent")
        assert cmp_idx < rat_idx < enr_idx

    def test_pipeline_context_has_field(self):
        """PipelineContext must expose rationalization_results."""
        from core.models import PipelineContext
        ctx = PipelineContext()
        assert hasattr(ctx, "rationalization_results")
        assert isinstance(ctx.rationalization_results, dict)

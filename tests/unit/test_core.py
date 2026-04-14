"""
tests/unit/test_core.py
=======================
Unit tests for core modules: settings, models, observability, complexity scorer.
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))


# ── Settings tests ────────────────────────────────────────────────────────

class TestSettings:

    @pytest.fixture(autouse=True)
    def _isolate_env(self, monkeypatch):
        """Remove any env vars set by other fixtures so tests are isolated."""
        for key in ("LLM_PROVIDER","ANTHROPIC_API_KEY","AGENT_MAX_RETRIES",
                    "LOG_DIR","OPENAI_API_KEY"):
            monkeypatch.delenv(key, raising=False)

    def test_load_from_env_file(self, tmp_path):
        from core.settings import Settings
        env = tmp_path / ".env"
        env.write_text("LLM_PROVIDER=anthropic\nANTHROPIC_API_KEY=sk-ant-test\n")
        s = Settings.load(env)
        assert s.llm.provider == "anthropic"
        assert s.llm.anthropic_api_key == "sk-ant-test"

    def test_defaults_when_env_missing(self, tmp_path):
        from core.settings import Settings
        s = Settings.load(tmp_path / "nonexistent.env")
        assert s.llm.provider == "openai"   # default

    def test_invalid_provider_raises(self, tmp_path):
        from core.settings import Settings
        env = tmp_path / ".env"
        env.write_text("LLM_PROVIDER=invalid_xyz\n")
        with pytest.raises(ValueError, match="Unsupported"):
            Settings.load(env)

    def test_frozen_after_load(self, tmp_path):
        from core.settings import Settings
        s = Settings.load(tmp_path / "nonexistent.env")
        with pytest.raises((AttributeError, TypeError)):
            s.debug = True   # type: ignore[misc]

    def test_agent_settings_defaults(self, tmp_path):
        from core.settings import Settings
        s = Settings.load(tmp_path / "nonexistent.env")
        assert s.agent.max_retries == 3
        assert s.agent.confidence_threshold == 0.90


# ── Models tests ──────────────────────────────────────────────────────────

class TestModels:

    def test_parsed_job_to_dict(self):
        from core.models import ParsedJob
        job = ParsedJob(job_name="test", file_path="/tmp/t.dsx",
                        file_size_kb=10, source_tech="DataStage",
                        component_count=5)
        d = job.to_dict()
        assert d["job_name"] == "test"
        assert d["component_count"] == 5

    def test_agent_result_to_dict(self):
        from core.models import AgentResult, AgentStatus
        r = AgentResult(
            agent_name="TestAgent", job_id="j1",
            status=AgentStatus.SUCCESS, started_at="t0",
            completed_at="t1", duration_ms=100,
            output={"patterns": 3},
        )
        d = r.to_dict()
        assert d["status"] == "success"
        assert d["output"]["patterns"] == 3

    def test_pipeline_context_defaults(self):
        from core.models import PipelineContext, FileType
        ctx = PipelineContext()
        assert ctx.file_type == FileType.DATASTAGE
        assert ctx.file_paths == []
        assert ctx.errors    == []

    def test_llm_call_to_dict(self):
        from core.models import LLMCall
        call = LLMCall(provider="openai", model="gpt-4o",
                       input_tokens=100, output_tokens=50,
                       success=True)
        d = call.to_dict()
        assert d["provider"] == "openai"
        assert d["success"]  is True


# ── Observability tests ───────────────────────────────────────────────────

class TestObservabilityManager:

    @pytest.fixture
    def tmp_obs(self, tmp_path):
        from observability.logger import ObservabilityManager
        obs = ObservabilityManager(
            log_dir=str(tmp_path / "logs"),
            output_dir=str(tmp_path / "output"),
            log_level="DEBUG",
            log_prompt_preview=True,
        )
        yield obs, tmp_path
        obs.close()

    def test_log_files_created(self, tmp_obs):
        obs, tmp_path = tmp_obs
        for name in ("app","agent_trace","llm_calls","errors","audit"):
            assert (tmp_path / "logs" / f"{name}.log").exists()

    def test_log_app_writes_valid_json(self, tmp_obs):
        obs, tmp_path = tmp_obs
        obs.log_app("hello world", level="INFO", job_id="j1")
        lines = (tmp_path / "logs" / "app.log").read_text().strip().split("\n")
        # Find the line with our message (skip startup events)
        msgs = [json.loads(l) for l in lines]
        found = [m for m in msgs if m.get("message") == "hello world"]
        assert found, "Message not found in app.log"
        assert found[0]["job_id"] == "j1"

    def test_log_error_writes_traceback(self, tmp_obs):
        obs, tmp_path = tmp_obs
        obs.log_error("boom", exc=ValueError("test error"), job_id="j2")
        content = (tmp_path / "logs" / "errors.log").read_text()
        assert "boom" in content
        assert "ValueError" in content

    def test_log_llm_call(self, tmp_obs):
        from core.models import LLMCall
        obs, tmp_path = tmp_obs
        call = LLMCall(provider="anthropic", model="claude-3", job_id="j3",
                       input_tokens=500, output_tokens=200, success=True)
        obs.log_llm_call(call)
        content = (tmp_path / "logs" / "llm_calls.log").read_text()
        assert "anthropic" in content

    def test_agent_span_success(self, tmp_obs, tmp_path):
        from core.models import PipelineContext
        obs, tmp_path = tmp_obs
        ctx = PipelineContext(output_dir=str(tmp_path / "output"))
        with obs.agent_span(ctx, "TestAgent") as span:
            span.output["x"] = 42
        assert len(ctx.agent_results) == 1
        assert ctx.agent_results[0].status.value == "success"
        assert ctx.agent_results[0].output["x"] == 42

    def test_agent_span_failure_records_error(self, tmp_obs, tmp_path):
        from core.models import PipelineContext
        obs, tmp_path = tmp_obs
        ctx = PipelineContext(output_dir=str(tmp_path / "output"))
        with pytest.raises(RuntimeError):
            with obs.agent_span(ctx, "FailAgent"):
                raise RuntimeError("deliberate")
        assert ctx.agent_results[0].status.value == "failed"

    def test_write_agent_output_json(self, tmp_obs, tmp_path):
        from core.models import AgentResult, AgentStatus, PipelineContext
        obs, tmp_path = tmp_obs
        ctx = PipelineContext(output_dir=str(tmp_path / "output"))
        r = AgentResult("MyAgent","j99",AgentStatus.SUCCESS,"t0","t1",50,
                        output={"count":7})
        path = obs.write_agent_output(r, ctx)
        assert path.exists()
        d = json.loads(path.read_text())
        assert d["output"]["count"] == 7

    def test_prompt_preview_disabled(self, tmp_path):
        from observability.logger import ObservabilityManager
        obs = ObservabilityManager(str(tmp_path/"logs"), str(tmp_path/"out"),
                                   log_prompt_preview=False)
        preview = obs.prompt_preview("secret content here")
        assert "secret" not in preview
        obs.close()

    def test_hash_prompt_deterministic(self, tmp_obs):
        from observability.logger import ObservabilityManager
        obs, _ = tmp_obs
        h1 = ObservabilityManager.hash_prompt("same input")
        h2 = ObservabilityManager.hash_prompt("same input")
        assert h1 == h2 and len(h1) == 16

    def test_audit_log_has_system_start(self, tmp_obs, tmp_path):
        obs, tmp_path = tmp_obs
        content = (tmp_path / "logs" / "audit.log").read_text()
        assert "system_start" in content


# ── Complexity scorer tests ───────────────────────────────────────────────

class TestComplexityScorer:

    @pytest.fixture
    def scorer(self):
        from models.complexity import ComplexityScoringEngine
        return ComplexityScoringEngine()

    def _sig(self, **kw):
        from models.complexity import ComplexitySignals
        return ComplexitySignals(**kw)

    def test_simple_tier(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=3,
                                   num_processing_steps=3))
        assert r.tier.value == "Simple"
        assert r.tier_numeric == 1

    def test_medium_tier(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=7,
                                   has_derivations_calculations=True))
        assert r.tier_numeric >= 2

    def test_complex_from_cdc(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=5, has_cdc=True))
        assert r.tier_numeric >= 3

    def test_very_complex_from_streaming(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=30, has_streaming=True))
        assert r.tier.value == "Very Complex"

    def test_score_in_range(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=15,
                                   has_multi_table_joins=True, num_joins=5))
        assert 0 <= r.score <= 100

    def test_upgrade_triggers_populated(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=25,
                                   has_stored_proc_calls=True, has_cdc=True))
        assert len(r.upgrade_triggers) > 0

    def test_to_dict_has_required_keys(self, scorer):
        r = scorer.score(self._sig(num_transformation_steps=10))
        d = r.to_dict()
        for k in ("tier","tier_numeric","score","confidence","rationale"):
            assert k in d


# ── Log viewer tests ──────────────────────────────────────────────────────

class TestLogViewer:

    @pytest.fixture
    def log_dir_with_data(self, tmp_path):
        from observability.logger import ObservabilityManager
        obs = ObservabilityManager(
            str(tmp_path/"logs"), str(tmp_path/"out"), log_level="DEBUG"
        )
        obs.log_app("event 1", level="INFO",  job_id="j1")
        obs.log_app("event 2", level="ERROR", job_id="j2")
        obs.log_app("event 3", level="DEBUG", job_id="j1")
        obs.close()
        return tmp_path / "logs"

    def test_load_stream(self, log_dir_with_data):
        from observability.log_viewer import load_stream
        records = load_stream(log_dir_with_data, "app")
        assert len(records) >= 3

    def test_filter_by_level(self, log_dir_with_data):
        from observability.log_viewer import load_stream, apply_filters
        recs = apply_filters(load_stream(log_dir_with_data,"app"), level="ERROR")
        assert all(r.get("level")=="ERROR" for r in recs)

    def test_filter_by_kv(self, log_dir_with_data):
        from observability.log_viewer import load_stream, apply_filters
        recs = apply_filters(load_stream(log_dir_with_data,"app"), filter_kv="job_id=j1")
        assert all(r.get("job_id")=="j1" for r in recs)

    def test_tail(self, log_dir_with_data):
        from observability.log_viewer import load_stream, apply_filters
        recs = apply_filters(load_stream(log_dir_with_data,"app"), tail=2)
        assert len(recs) <= 2

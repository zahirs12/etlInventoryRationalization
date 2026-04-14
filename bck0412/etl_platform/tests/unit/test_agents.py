"""
tests/unit/test_agents.py
==========================
Unit tests for all pipeline agents.

The LLM gateway is mocked so these tests run without API credentials.
Every test verifies that the agent:
1. Reads from ``PipelineContext`` correctly.
2. Writes results back to ``PipelineContext``.
3. Writes a JSON output file to ``output/<run_id>/<AgentName>.json``.
"""
from __future__ import annotations

import json
import sys
import tempfile
import textwrap
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# Re-use parser samples
from tests.unit.test_parsers import (
    SAMPLE_AIRFLOW, SAMPLE_ABINITIO, SAMPLE_BEAM, SAMPLE_DSX
)

SAMPLE_PATTERNS = [
    {
        "pattern_name":    "Lookup Join with Aggregation",
        "pattern_category":"Transformation",
        "source_type":     "DataStage",
        "source_pattern":  "LookupStage + JoinStage + AggregatorStage",
        "target_pattern":  "Spark broadcast join + groupBy",
        "description":     "Enriches records and aggregates by region.",
        "keywords":        ["lookup","join","aggregation"],
        "confidence_score":85,
        "complexity":      "Medium",
        "dependencies":    ["source_table:orders"],
        "estimated_complexity_factors": {
            "num_stages_components":5,"num_joins_transforms":2,
            "num_conditional_branches":1,"has_custom_code":True,
            "parallelism_level":"Medium",
        },
        "migration_notes":"Pre-sort required before aggregation.",
        "_job_name":"customer_load",
    }
]


@pytest.fixture
def tmp_dirs(tmp_path):
    inp     = tmp_path / "input";   inp.mkdir()
    out     = tmp_path / "output";  out.mkdir()
    log_dir = tmp_path / "logs";    log_dir.mkdir()
    (inp / "customer_load.dsx").write_text(SAMPLE_DSX)
    return inp, out, log_dir


@pytest.fixture
def obs(tmp_dirs):
    _, out, log_dir = tmp_dirs
    from observability.logger import ObservabilityManager
    mgr = ObservabilityManager(str(log_dir), str(out), log_level="ERROR")
    yield mgr
    mgr.close()


@pytest.fixture
def settings(tmp_dirs):
    _, _, log_dir = tmp_dirs
    from core.settings import Settings
    with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
        f.write(f"LLM_PROVIDER=openai\nOPENAI_API_KEY=test\nLOG_DIR={log_dir}\nAGENT_MAX_RETRIES=1\n")
        env = Path(f.name)
    s = Settings.load(env)
    env.unlink(missing_ok=True)
    return s


@pytest.fixture
def mock_gw(settings, obs):
    from llm.gateway import LLMGateway, LLMResponse
    gw = LLMGateway(settings.llm, obs)
    gw.complete = MagicMock(return_value=LLMResponse(
        text=json.dumps(SAMPLE_PATTERNS),
        input_tokens=100, output_tokens=200, model="gpt-4o", provider="openai",
    ))
    return gw


@pytest.fixture
def ctx(tmp_dirs, settings):
    inp, out, _ = tmp_dirs
    from core.models import FileType, PipelineContext
    return PipelineContext(
        file_type  = FileType.DATASTAGE,
        input_dir  = str(inp),
        output_dir = str(out),
    )


class TestIngestorAgent:

    def test_discovers_dsx(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        assert len(ctx.file_paths) == 1
        assert ctx.file_paths[0].endswith(".dsx")

    def test_raises_on_missing_dir(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        ctx.input_dir = "/nonexistent/xyz"
        with pytest.raises(FileNotFoundError):
            IngestorAgent(mock_gw, obs)._execute(ctx)

    def test_writes_json_output(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.ingestor_agent import IngestorAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        f = out / ctx.run_id / "IngestorAgent.json"
        assert f.exists()
        d = json.loads(f.read_text())
        assert d["output"]["file_count"] == 1


class TestAnalyzerAgent:

    def _ingest(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        IngestorAgent(mock_gw, obs).run(ctx)

    def test_parses_dsx(self, mock_gw, obs, ctx):
        from agents.analyzer_agent import AnalyzerAgent
        self._ingest(mock_gw, obs, ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        assert len(ctx.parsed_jobs) == 1
        assert ctx.parsed_jobs[0].job_name == "customer_load"

    def test_writes_json_output(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.analyzer_agent import AnalyzerAgent
        self._ingest(mock_gw, obs, ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        assert (out / ctx.run_id / "AnalyzerAgent.json").exists()

    def test_writes_native_inventory(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.analyzer_agent import AnalyzerAgent
        self._ingest(mock_gw, obs, ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        assert (out / ctx.run_id / "native_inventory.json").exists()


class TestPatternClassifierAgent:

    def _setup(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        from agents.analyzer_agent import AnalyzerAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)

    def test_classifies_patterns(self, mock_gw, obs, ctx):
        from agents.classifier_agent import PatternClassifierAgent
        self._setup(mock_gw, obs, ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)
        assert len(ctx.classified_patterns) >= 1

    def test_patterns_stamped_with_job_name(self, mock_gw, obs, ctx):
        from agents.classifier_agent import PatternClassifierAgent
        self._setup(mock_gw, obs, ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)
        for p in ctx.classified_patterns:
            assert "_job_name" in p

    def test_writes_json_output(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.classifier_agent import PatternClassifierAgent
        self._setup(mock_gw, obs, ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)
        assert (out / ctx.run_id / "PatternClassifierAgent.json").exists()


class TestComplexityScorerAgent:

    def _setup(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        from agents.analyzer_agent import AnalyzerAgent
        from agents.classifier_agent import PatternClassifierAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)

    def test_scores_all_jobs(self, mock_gw, obs, ctx):
        from agents.complexity_agent import ComplexityScorerAgent
        self._setup(mock_gw, obs, ctx)
        ComplexityScorerAgent(mock_gw, obs).run(ctx)
        assert "customer_load" in ctx.complexity_results

    def test_stamps_patterns_with_tier(self, mock_gw, obs, ctx):
        from agents.complexity_agent import ComplexityScorerAgent
        self._setup(mock_gw, obs, ctx)
        ComplexityScorerAgent(mock_gw, obs).run(ctx)
        tiers = {"Simple","Medium","Complex","Very Complex"}
        for p in ctx.classified_patterns:
            if "_complexity_tier" in p:
                assert p["_complexity_tier"] in tiers


class TestEnrichmentAgent:

    def _setup(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        from agents.analyzer_agent import AnalyzerAgent
        from agents.classifier_agent import PatternClassifierAgent
        from agents.complexity_agent import ComplexityScorerAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)
        ComplexityScorerAgent(mock_gw, obs).run(ctx)

    def test_enriches_patterns(self, mock_gw, obs, ctx):
        from agents.enrichment_agent import EnrichmentAgent
        self._setup(mock_gw, obs, ctx)
        EnrichmentAgent(mock_gw, obs).run(ctx)
        assert len(ctx.enriched_patterns) >= 1


class TestReportAgent:

    def _full_pipeline(self, mock_gw, obs, ctx):
        from agents.ingestor_agent import IngestorAgent
        from agents.analyzer_agent import AnalyzerAgent
        from agents.classifier_agent import PatternClassifierAgent
        from agents.complexity_agent import ComplexityScorerAgent
        from agents.enrichment_agent import EnrichmentAgent
        IngestorAgent(mock_gw, obs).run(ctx)
        AnalyzerAgent(mock_gw, obs).run(ctx)
        PatternClassifierAgent(mock_gw, obs).run(ctx)
        ComplexityScorerAgent(mock_gw, obs).run(ctx)
        EnrichmentAgent(mock_gw, obs).run(ctx)

    def test_writes_inventory_json(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.report_agent import ReportAgent
        self._full_pipeline(mock_gw, obs, ctx)
        ReportAgent(mock_gw, obs).run(ctx)
        inv = out / ctx.run_id / "inventory.json"
        assert inv.exists()
        assert isinstance(json.loads(inv.read_text()), list)

    def test_writes_html(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.report_agent import ReportAgent
        self._full_pipeline(mock_gw, obs, ctx)
        ReportAgent(mock_gw, obs).run(ctx)
        html = out / ctx.run_id / "inventory.html"
        assert html.exists()
        assert "ETL Inventory" in html.read_text()

    def test_writes_complexity_summary(self, mock_gw, obs, ctx, tmp_dirs):
        _, out, _ = tmp_dirs
        from agents.report_agent import ReportAgent
        self._full_pipeline(mock_gw, obs, ctx)
        ReportAgent(mock_gw, obs).run(ctx)
        assert (out / ctx.run_id / "complexity_summary.json").exists()


class TestOrchestrator:

    def test_full_pipeline_end_to_end(self, mock_gw, obs, settings, tmp_dirs):
        inp, out, _ = tmp_dirs
        from agents.orchestrator import Orchestrator
        orch = Orchestrator(settings, mock_gw, obs)
        ctx  = orch.run(str(inp), file_type="DataStage", output_dir=str(out))
        assert len(ctx.enriched_patterns) >= 1 or len(ctx.classified_patterns) >= 1
        assert (out / ctx.run_id / "pipeline_summary.json").exists()

    def test_all_agent_jsons_written(self, mock_gw, obs, settings, tmp_dirs):
        inp, out, _ = tmp_dirs
        from agents.orchestrator import Orchestrator
        ctx = Orchestrator(settings, mock_gw, obs).run(str(inp), output_dir=str(out))
        for agent in ["IngestorAgent","AnalyzerAgent","PatternClassifierAgent",
                      "ComplexityScorerAgent","EnrichmentAgent","ReportAgent"]:
            assert (out / ctx.run_id / f"{agent}.json").exists(), f"Missing {agent}.json"

    def test_pipeline_summary_written(self, mock_gw, obs, settings, tmp_dirs):
        inp, out, _ = tmp_dirs
        from agents.orchestrator import Orchestrator
        ctx     = Orchestrator(settings, mock_gw, obs).run(str(inp), output_dir=str(out))
        summary = json.loads((out / ctx.run_id / "pipeline_summary.json").read_text())
        assert summary["run_id"] == ctx.run_id
        assert len(summary["agent_results"]) >= 1


class TestCLIArgs:

    def test_parse_analyze(self):
        from cli import _build_parser
        args = _build_parser().parse_args([
            "analyze","--file-type","DataStage","--input-dir","/tmp/x"
        ])
        assert args.file_type == "DataStage"
        assert args.input_dir == "/tmp/x"

    def test_parse_analyze_with_provider(self):
        from cli import _build_parser
        args = _build_parser().parse_args([
            "analyze","--file-type","AbInitio","--input-dir","/tmp","--provider","anthropic"
        ])
        assert args.provider == "anthropic"

    def test_parse_status(self):
        from cli import _build_parser
        args = _build_parser().parse_args(["status","--run-id","abc12"])
        assert args.run_id == "abc12"

    def test_parse_logs(self):
        from cli import _build_parser
        args = _build_parser().parse_args(["logs","--stream","errors","--tail","20"])
        assert args.stream == "errors"
        assert args.tail   == 20

    def test_info_runs_without_error(self, capsys):
        from cli import cmd_info, _build_parser
        args = _build_parser().parse_args(["info"])
        rc   = cmd_info(args)
        out  = capsys.readouterr().out
        assert "DataStage" in out
        assert rc == 0

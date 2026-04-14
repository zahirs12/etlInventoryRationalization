"""
tests/unit/test_parsers.py
==========================
Unit tests for all four ETL parsers.

Tests are self-contained — no LLM calls, no file system side effects beyond
the temporary directories provided by pytest's ``tmp_path`` fixture.
"""
from __future__ import annotations

import sys
import textwrap
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# ── Fixtures ──────────────────────────────────────────────────────────────

SAMPLE_DSX = textwrap.dedent("""
<?xml version="1.0" encoding="UTF-8"?>
<DSExport>
  <Job name="customer_load" type="DSD.Job">
    <Stage name="SRC_CUST"  type="OracleConnectorPX"/>
    <Stage name="XFORM"     type="CTransformerStage">
      <Expression derivation="If Len(Trim(name))=0 Then 'X' Else name"/>
    </Stage>
    <Stage name="LKP_ACC"   type="LookupStage"/>
    <Stage name="JOIN_ORD"  type="JoinStage"/>
    <Stage name="AGG"       type="AggregatorStage"/>
    <Stage name="TGT_DWH"   type="OracleConnectorPX">
      <SQLStatement>SELECT a.id, b.name FROM orders a JOIN accounts b ON a.id=b.id</SQLStatement>
    </Stage>
    <Link name="L1" sourceStage="SRC_CUST" targetStage="XFORM"/>
    <Link name="L2" sourceStage="XFORM"    targetStage="LKP_ACC"/>
    <Link name="L3" sourceStage="LKP_ACC"  targetStage="JOIN_ORD"/>
    <Link name="L4" sourceStage="JOIN_ORD" targetStage="AGG"/>
    <Link name="L5" sourceStage="AGG"      targetStage="TGT_DWH"/>
    <DSParameter name="BATCH_DATE"/>
    <DSParameter name="ENV"/>
  </Job>
</DSExport>
""").strip()

SAMPLE_ABINITIO = textwrap.dedent("""
HEADER
PHASE: phase_0
BEGIN reformat "clean_customer"
{
    INPUT "in_cust" { ... }
    OUTPUT "out_cust" { ... }
    $BATCH_DATE = parameter
}
BEGIN join "join_orders"
{
    INPUT "left" { ... }
    INPUT "right" { ... }
}
BEGIN rollup "agg_by_region"
{
    group by REGION
}
BEGIN run_sql "load_dwh"
{
    sql = "INSERT INTO dwh.fact_orders SELECT * FROM stage"
}
BEGIN filter_by_expression "active_only"
{
    EXPR "STATUS = 'A'"
}
""").strip()

SAMPLE_BEAM = textwrap.dedent("""
import apache_beam as beam
from apache_beam.io import ReadFromBigQuery, WriteToBigQuery

class ParseFn(beam.DoFn):
    def process(self, element):
        yield element

def run():
    with beam.Pipeline() as p:
        data = (
            p
            | 'Read'    >> ReadFromBigQuery(query='SELECT * FROM raw.orders')
            | 'Parse'   >> beam.ParDo(ParseFn())
            | 'Filter'  >> beam.Filter(lambda r: r['status'] == 'A')
            | 'Group'   >> beam.GroupByKey()
            | 'Combine' >> beam.CombinePerKey(sum)
            | 'Write'   >> WriteToBigQuery('proj:ds.output')
        )
""").strip()

SAMPLE_AIRFLOW = textwrap.dedent("""
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime

with DAG('orders_pipeline', schedule_interval='@daily',
         start_date=datetime(2024,1,1),
         on_failure_callback=alert) as dag:

    wait = ExternalTaskSensor(task_id='wait_upstream', external_dag_id='upstream')
    branch = BranchPythonOperator(task_id='branch', python_callable=decide)
    extract = BigQueryInsertJobOperator(task_id='extract',
              configuration={'query':{'query':'SELECT * FROM raw.orders'}})
    transform = PythonOperator(task_id='transform', python_callable=transform_fn)
    load = BashOperator(task_id='load', bash_command='bq load target.table /tmp/out.csv')

    wait >> branch >> extract >> transform >> load
""").strip()


# ── DataStage parser tests ────────────────────────────────────────────────

class TestDataStageParser:

    @pytest.fixture
    def dsx_file(self, tmp_path) -> Path:
        f = tmp_path / "customer_load.dsx"
        f.write_text(SAMPLE_DSX)
        return f

    def test_parses_stage_count(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job is not None
        assert job.component_count == 6

    def test_parses_link_count(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job.connection_count == 5

    def test_job_name_from_xml(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job.job_name == "customer_load"

    def test_sql_extraction(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert len(job.sql_snippets) >= 1
        assert "JOIN" in job.sql_snippets[0].upper()

    def test_expression_with_derivation_attribute(self, dsx_file):
        """Expressions stored as derivation= attribute (not elem.text) must be captured."""
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert len(job.expressions) >= 1
        assert "If" in job.expressions[0]

    def test_parameter_extraction(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert "BATCH_DATE" in job.parameters

    def test_flags_custom_code(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job.has_custom_code is True   # CTransformerStage present

    def test_flags_aggregation(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job.has_aggregation is True   # AggregatorStage present

    def test_source_tech_label(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        assert job.source_tech == "DataStage"

    def test_llm_context_contains_sections(self, dsx_file):
        from parsers.datastage_parser import DataStageParser
        job = DataStageParser().parse(dsx_file)
        ctx = job.llm_context
        assert "STAGE INVENTORY" in ctx
        assert "SQL METRICS"     in ctx
        assert "FLAGS"           in ctx

    def test_regex_fallback_on_malformed_xml(self, tmp_path):
        from parsers.datastage_parser import DataStageParser
        bad = tmp_path / "bad.dsx"
        bad.write_text('type="CTransformerStage" name="XFORM" type="JoinStage" name="JOIN"')
        job = DataStageParser().parse(bad)
        assert job is not None   # should not raise

    def test_empty_file_returns_none(self, tmp_path):
        from parsers.datastage_parser import DataStageParser
        f = tmp_path / "empty.dsx"
        f.write_text("")
        assert DataStageParser().parse(f) is None

    def test_sql_join_count(self, dsx_file):
        from parsers.datastage_parser import DataStageParser, _SQLAnalyzer
        ana = _SQLAnalyzer()
        m   = ana.analyze(["SELECT a FROM t1 JOIN t2 ON t1.id=t2.id LEFT JOIN t3 ON t2.x=t3.x"])
        assert m["join_count"] == 2

    def test_sql_window_function(self, dsx_file):
        from parsers.datastage_parser import _SQLAnalyzer
        m = _SQLAnalyzer().analyze(
            ["SELECT ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary) rn FROM emp"]
        )
        assert m["has_window_functions"] is True

    def test_sql_cte(self, dsx_file):
        from parsers.datastage_parser import _SQLAnalyzer
        m = _SQLAnalyzer().analyze(["WITH cte AS (SELECT id FROM t) SELECT * FROM cte"])
        assert m["has_cte"] is True

    def test_expr_if_else(self):
        from parsers.datastage_parser import _ExpressionAnalyzer
        m = _ExpressionAnalyzer().analyze(["If status=1 Then 'A' Else 'B'"])
        assert m["has_if_else"] is True

    def test_expr_string_function(self):
        from parsers.datastage_parser import _ExpressionAnalyzer
        m = _ExpressionAnalyzer().analyze(["Trim(Upcase(customer_name))"])
        assert m["has_string_functions"] is True


# ── AbInitio parser tests ─────────────────────────────────────────────────

class TestAbInitioParser:

    @pytest.fixture
    def mp_file(self, tmp_path) -> Path:
        f = tmp_path / "orders.mp"
        f.write_text(SAMPLE_ABINITIO)
        return f

    def test_component_count(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert job.component_count >= 4

    def test_component_types_populated(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert "reformat" in job.component_types
        assert "rollup" in job.component_types

    def test_sql_extraction(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert len(job.sql_snippets) >= 1
        assert "INSERT" in job.sql_snippets[0].upper()

    def test_parameter_extraction(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert "BATCH_DATE" in job.parameters

    def test_aggregation_flag(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert job.has_aggregation is True

    def test_conditional_flag(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert job.has_conditional is True   # filter_by_expression

    def test_source_tech(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert job.source_tech == "AbInitio"

    def test_llm_context_has_components(self, mp_file):
        from parsers.abinitio_parser import AbInitioParser
        job = AbInitioParser().parse(mp_file)
        assert "COMPONENT INVENTORY" in job.llm_context

    def test_empty_file_returns_none(self, tmp_path):
        from parsers.abinitio_parser import AbInitioParser
        f = tmp_path / "empty.mp"
        f.write_text("")
        assert AbInitioParser().parse(f) is None


# ── Beam parser tests ─────────────────────────────────────────────────────

class TestBeamParser:

    @pytest.fixture
    def beam_file(self, tmp_path) -> Path:
        f = tmp_path / "orders_pipeline.py"
        f.write_text(SAMPLE_BEAM)
        return f

    def test_detects_beam_imports(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job is not None

    def test_transform_count(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job.component_count >= 3

    def test_source_connector(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert "ReadFromBigQuery" in job.source_objects

    def test_sink_connector(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert "WriteToBigQuery" in job.target_objects

    def test_custom_dofn_flag(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job.has_custom_code is True   # ParseFn DoFn subclass

    def test_aggregation_flag(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job.has_aggregation is True   # CombinePerKey + GroupByKey

    def test_conditional_flag(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job.has_conditional is True   # Filter

    def test_source_tech(self, beam_file):
        from parsers.beam_parser import BeamParser
        job = BeamParser().parse(beam_file)
        assert job.source_tech == "ApacheBeam"

    def test_non_beam_file_returns_none(self, tmp_path):
        from parsers.beam_parser import BeamParser
        f = tmp_path / "plain.py"
        f.write_text("def hello(): return 1")
        assert BeamParser().parse(f) is None


# ── Airflow parser tests ──────────────────────────────────────────────────

class TestAirflowParser:

    @pytest.fixture
    def dag_file(self, tmp_path) -> Path:
        f = tmp_path / "orders_pipeline.py"
        f.write_text(SAMPLE_AIRFLOW)
        return f

    def test_detects_airflow_imports(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job is not None

    def test_operator_count(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job.component_count >= 4

    def test_detects_python_operator(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert "PythonOperator" in job.component_types

    def test_branch_flag(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job.has_conditional is True   # BranchPythonOperator

    def test_error_handling_flag(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job.has_error_handling is True   # on_failure_callback

    def test_connection_count_from_arrows(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job.connection_count >= 3   # 4 >> operators

    def test_sensor_note(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert any("sensor" in n.lower() for n in job.tech_notes)

    def test_source_tech(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert job.source_tech == "ApacheAirflow"

    def test_llm_context_structure(self, dag_file):
        from parsers.airflow_parser import AirflowParser
        job = AirflowParser().parse(dag_file)
        assert "OPERATOR INVENTORY" in job.llm_context
        assert "FLAGS" in job.llm_context

    def test_non_airflow_returns_none(self, tmp_path):
        from parsers.airflow_parser import AirflowParser
        f = tmp_path / "plain.py"
        f.write_text("x = 1 + 1")
        assert AirflowParser().parse(f) is None


# ── ParserRegistry tests ──────────────────────────────────────────────────

class TestParserRegistry:

    def test_default_registry_has_four_parsers(self):
        from parsers.base_parser import ParserRegistry
        from core.models import FileType
        reg = ParserRegistry.default()
        for ft in FileType:
            assert reg.get(ft) is not None

    def test_dispatch_dsx(self, tmp_path):
        from parsers.base_parser import ParserRegistry
        from core.models import FileType
        f = tmp_path / "test.dsx"
        f.write_text(SAMPLE_DSX)
        reg = ParserRegistry.default()
        job = reg.parse(f, FileType.DATASTAGE)
        assert job is not None
        assert job.source_tech == "DataStage"

    def test_dispatch_mp(self, tmp_path):
        from parsers.base_parser import ParserRegistry
        from core.models import FileType
        f = tmp_path / "test.mp"
        f.write_text(SAMPLE_ABINITIO)
        reg = ParserRegistry.default()
        job = reg.parse(f, FileType.ABINITIO)
        assert job is not None
        assert job.source_tech == "AbInitio"

    def test_python_autodetect_beam(self, tmp_path):
        from parsers.base_parser import ParserRegistry
        from core.models import FileType
        f = tmp_path / "pipeline.py"
        f.write_text(SAMPLE_BEAM)
        reg = ParserRegistry.default()
        # Beam auto-detected from imports regardless of declared type
        job = reg.parse(f, FileType.BEAM)
        assert job is not None
        assert job.source_tech == "ApacheBeam"

    def test_python_autodetect_airflow(self, tmp_path):
        from parsers.base_parser import ParserRegistry
        from core.models import FileType
        f = tmp_path / "dag.py"
        f.write_text(SAMPLE_AIRFLOW)
        reg = ParserRegistry.default()
        job = reg.parse(f, FileType.AIRFLOW)
        assert job is not None
        assert job.source_tech == "ApacheAirflow"

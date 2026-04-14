# ETL Modernization Analyzer

[![CI](https://github.com/your-org/etl-modernization-analyzer/actions/workflows/ci.yml/badge.svg)](https://github.com/your-org/etl-modernization-analyzer/actions)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

AI-powered inventory and migration intelligence platform for legacy ETL workloads.

Converts **DataStage**, **Ab Initio**, **Apache Beam**, and **Apache Airflow** jobs
into structured migration plans targeting **Databricks Lakehouse**.

---

## Architecture

```
CLI (cli.py)
    │
    ▼
Orchestrator  ──────────────────────────────────────────────────────────────┐
    │                                                                        │
    ├─ IngestorAgent        (no LLM)  discover source files                 │
    ├─ AnalyzerAgent        (no LLM)  deterministic parsing via parsers/    │
    ├─ PatternClassifierAgent (LLM)   detect design patterns                │
    ├─ ComplexityScorerAgent(no LLM)  4-tier scoring (Simple→Very Complex)  │
    ├─ EnrichmentAgent       (LLM)    effort, priority, PySpark skeletons   │
    └─ ReportAgent           (1 LLM)  Excel, HTML, JSON, Markdown           │
                                                                             │
Parsers (deterministic, no LLM)                                             │
    ├─ DataStageParser    DSX/XML → ET + SQL analyser + expression analyser │
    ├─ AbInitioParser     .mp/.phase → regex graph parser                   │
    ├─ BeamParser         .py → Python AST walker                           │
    └─ AirflowParser      .py/.dag → Python AST walker                     │
                                                                             │
Observability                                                                │
    ├─ logs/app.log            general events (INFO+)                        │
    ├─ logs/agent_trace.log    per-agent start/stop/duration                │
    ├─ logs/llm_calls.log      every LLM call (tokens, latency, hash)       │
    ├─ logs/errors.log         all exceptions with tracebacks                │
    └─ logs/audit.log          immutable append-only audit trail             │
                                                                             │
output/<run_id>/                                                             │
    ├─ <AgentName>.json        per-agent structured output                  │
    ├─ inventory.json          full enriched pattern list                    │
    ├─ inventory.xlsx          5-sheet Excel workbook                        │
    ├─ inventory.html          interactive dashboard                          │
    ├─ migration_plan.md       phased migration roadmap                      │
    └─ complexity_summary.json tier distribution                             │
                                                                             └
```

## Quick Start

```bash
# 1. Install
pip install -e ".[dev]"

# 2. Configure
cp .env.example .env
# Edit .env: set LLM_PROVIDER and your API key

# 3. Health check
./scripts/health_check.sh

# 4. Analyze
python cli.py analyze --file-type DataStage --input-dir ./exports

# 5. Check status
python cli.py status --run-id <run_id>
```

## LLM Providers

Switch provider with a single env var — zero code changes:

```env
LLM_PROVIDER=openai      # OPENAI_API_KEY=sk-proj-...
LLM_PROVIDER=anthropic   # ANTHROPIC_API_KEY=sk-ant-...
LLM_PROVIDER=gemini      # GEMINI_API_KEY=AIza...
LLM_PROVIDER=bedrock     # AWS credentials via env or instance role
```

Override at runtime:
```bash
python cli.py analyze --file-type DataStage --input-dir ./exports --provider anthropic
```

## Complexity Tiers

| Tier | Steps | Criteria |
|------|-------|---------|
| **Simple** | 3–4 | Basic field mapping, 1 source/target |
| **Medium** | 5–10 | Derivations, simple joins, basic scripts |
| **Complex** | 11–20 | CDC/SCD, stored procs, external calls |
| **Very Complex** | 21–50 | Streaming, stateful, enterprise frameworks |

Scored deterministically across 9 dimensions — **no LLM needed for complexity**.

## Development

```bash
make test          # full test suite with coverage
make lint          # ruff linter
make typecheck     # mypy
make docs          # Sphinx HTML docs → docs/_build/html/
make docker-build  # build Docker image
```

## Documentation

See [`EXECUTION.md`](EXECUTION.md) for the full operational runbook, including:
- Installation options
- Complete CLI reference
- Output file descriptions
- Docker usage
- Troubleshooting guide
- How to add new parsers and agents

# EXECUTION.md — ETL Modernization Analyzer Operational Runbook

> **Audience**: Engineers running the platform locally, in CI, or in production Docker.
> **Last updated**: 2026

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Installation](#2-installation)
3. [Configuration](#3-configuration)
4. [Running an Analysis](#4-running-an-analysis)
5. [CLI Reference](#5-cli-reference)
6. [Output Reference](#6-output-reference)
7. [Observability](#7-observability)
8. [Docker Usage](#8-docker-usage)
9. [Troubleshooting](#9-troubleshooting)
10. [Development Workflow](#10-development-workflow)
11. [Adding a New Parser](#11-adding-a-new-parser)
12. [Adding a New Agent](#12-adding-a-new-agent)

---

## 1. Prerequisites

| Requirement | Version | Notes |
|-------------|---------|-------|
| Python | ≥ 3.10 | `python --version` |
| pip | ≥ 23 | `pip --version` |
| LLM API key | — | At least one provider (see §3) |
| Docker | ≥ 24 | For containerised runs only |
| Docker Compose | ≥ 2.20 | For multi-service runs only |

---

## 2. Installation

### Local (recommended for development)

```bash
# Clone repository
git clone https://github.com/your-org/etl-modernization-analyzer.git
cd etl-modernization-analyzer

# Create and activate virtual environment
python -m venv .venv
# Windows:
.venv\Scripts\Activate.ps1
# macOS/Linux:
source .venv/bin/activate

# Install with dev dependencies
pip install -e ".[dev]"

# Verify installation
python cli.py info
```

### Minimal (production / CI)

```bash
pip install -e .
```

### With optional provider SDKs

```bash
pip install -e ".[gemini]"   # Google Gemini
pip install -e ".[bedrock]"  # AWS Bedrock
pip install -e ".[all]"      # Everything
```

---

## 3. Configuration

```bash
cp .env.example .env
```

Edit `.env` and set:

```env
# Choose your LLM provider
LLM_PROVIDER=openai          # or: anthropic | gemini | bedrock

# Set the matching API key
OPENAI_API_KEY=sk-proj-...   # for openai
ANTHROPIC_API_KEY=sk-ant-... # for anthropic
GEMINI_API_KEY=AIza...       # for gemini
# (Bedrock uses AWS_PROFILE or BEDROCK_ACCESS_KEY_ID/BEDROCK_SECRET_ACCESS_KEY)
```

All other settings have sensible defaults. See `.env.example` for the full list.

### Pre-flight health check

```bash
# Verify everything is ready before a production run
./scripts/health_check.sh

# Or check a specific provider
./scripts/health_check.sh --provider anthropic
```

---

## 4. Running an Analysis

### Quick start

```bash
python cli.py analyze \
  --file-type DataStage \
  --input-dir ./exports \
  --output-dir ./output
```

### Using the shell script wrapper (recommended for production)

```bash
# Includes pre-flight checks, LLM health check, and structured console output
./scripts/run_analysis.sh \
  --file-type DataStage \
  --input-dir ./exports
```

### Supported file types and extensions

| `--file-type` | Extensions | Parser |
|---------------|-----------|--------|
| `DataStage`   | `.dsx`, `.xml` | `DataStageParser` (ET + regex fallback) |
| `AbInitio`    | `.mp`, `.phase`, `.xfr`, `.plan` | `AbInitioParser` |
| `ApacheBeam`  | `.py` (import-detected) | `BeamParser` (AST) |
| `ApacheAirflow` | `.py`, `.dag` (import-detected) | `AirflowParser` (AST) |

### Overriding the LLM provider at runtime

```bash
# Uses Anthropic for this run regardless of .env
python cli.py analyze \
  --file-type DataStage \
  --input-dir ./exports \
  --provider anthropic
```

---

## 5. CLI Reference

```
python cli.py <subcommand> [options]
```

### `analyze` — run the pipeline

```
python cli.py analyze \
  --file-type  DataStage|AbInitio|ApacheBeam|ApacheAirflow  \
  --input-dir  <directory containing ETL source files>       \
  [--output-dir <output root directory>]                     \
  [--provider  openai|anthropic|gemini|bedrock]              \
  [--env       path/to/.env]
```

### `status` — check a run

```
python cli.py status --run-id <run_id> [--output-dir output]
```

### `logs` — inspect log streams

```
python cli.py logs \
  --stream   app|agent_trace|llm_calls|errors|audit  \
  [--tail    N]                                        \
  [--filter  key=value]                               \
  [--level   DEBUG|INFO|WARNING|ERROR]                \
  [--compact]                                          \
  [--stats]
```

### `runs` — list all runs

```
python cli.py runs [--output-dir output]
```

### `metrics` — aggregate KPIs

```
python cli.py metrics [--output-dir output] [--format table|json]
```

### `health` — LLM connectivity test

```
python cli.py health [--provider openai|anthropic|gemini|bedrock]
```

### `info` — platform information

```
python cli.py info
```

---

## 6. Output Reference

Every run writes to `output/<run_id>/`:

| File | Description |
|------|-------------|
| `pipeline_summary.json` | Full run summary with all agent results |
| `IngestorAgent.json` | Discovered file list |
| `AnalyzerAgent.json` | Per-file parse metrics |
| `native_inventory.json` | Structured inventory from parsers |
| `PatternClassifierAgent.json` | Raw LLM pattern classifications |
| `ComplexityScorerAgent.json` | 4-tier complexity scores per job |
| `EnrichmentAgent.json` | Enriched patterns with effort/priority |
| `ReportAgent.json` | Report generation metadata |
| `inventory.json` | Final enriched pattern list (machine-readable) |
| `inventory.xlsx` | 5-sheet Excel workbook (board-ready) |
| `inventory.html` | Interactive sortable HTML dashboard |
| `migration_plan.md` | LLM-generated phased migration roadmap |
| `complexity_summary.json` | Complexity tier distribution |

### Excel sheets

1. **Pattern Inventory** — all patterns colour-coded by complexity + priority
2. **Complexity by Job** — job-level tier, score, confidence, rationale
3. **Tier Distribution** — Simple/Medium/Complex/Very Complex counts + effort
4. **PySpark Skeletons** — one PySpark code sketch per pattern
5. **Migration Pipeline** — patterns sorted by priority × complexity

---

## 7. Observability

### Five log streams (all NDJSON — one JSON object per line)

| File | Purpose | Query with |
|------|---------|-----------|
| `logs/app.log` | General events (INFO+) | `jq .message logs/app.log` |
| `logs/agent_trace.log` | Agent start/stop/duration | `jq 'select(.event=="agent_end")' logs/agent_trace.log` |
| `logs/llm_calls.log` | Every LLM call (tokens, latency) | `jq .duration_ms logs/llm_calls.log` |
| `logs/errors.log` | All exceptions + tracebacks | `jq .message logs/errors.log` |
| `logs/audit.log` | Immutable audit trail | `jq .event logs/audit.log` |

### CLI log inspection

```bash
# Last 20 agent trace events
python cli.py logs --stream agent_trace --tail 20

# All errors from a specific run
python cli.py logs --stream errors --filter "job_id=abc123"

# LLM calls for PatternClassifierAgent
python cli.py logs --stream llm_calls --filter "agent_name=PatternClassifierAgent"

# Token usage summary
python cli.py metrics
```

### Aggregate metrics

```bash
python -m observability.metrics --format json
```

---

## 8. Docker Usage

### Single run

```bash
# Build
docker build -t etl-analyzer:latest .

# Run (mounts local directories)
docker run --rm \
  --env-file .env \
  -v $(pwd)/exports:/app/exports:ro \
  -v $(pwd)/output:/app/output \
  -v $(pwd)/logs:/app/logs \
  etl-analyzer:latest \
  analyze --file-type DataStage --input-dir /app/exports
```

### Docker Compose

```bash
# Default: DataStage analysis
docker compose up analyzer

# AbInitio with Anthropic provider
FILE_TYPE=AbInitio LLM_PROVIDER=anthropic docker compose up analyzer

# With Sphinx docs server (port 8888)
docker compose --profile docs up

# With ChromaDB vector store (future RAG)
docker compose --profile rag up
```

---

## 9. Troubleshooting

### `No supported ETL files found`
- Verify `--input-dir` points to the correct directory
- Check file extensions: `.dsx`/`.xml` (DataStage), `.mp`/`.phase` (AbInitio),
  `.py`/`.dag` (Beam/Airflow)
- `.py` files are auto-detected — they must have Beam or Airflow import statements

### `LLM provider call failed`
- Run `./scripts/health_check.sh` — it will identify the exact issue
- Verify the API key is set in `.env` and matches the chosen `LLM_PROVIDER`
- For Bedrock: verify `BEDROCK_REGION` is correct and IAM permissions are set
- For Gemini: verify `GEMINI_PROJECT_ID` is set and the Generative AI API is enabled

### `JSON parse error` in classification
- This is non-fatal — the agent logs the error and continues to the next job
- Check `logs/errors.log` for the raw LLM response
- Increase `OPENAI_MAX_TOKENS` if responses are being truncated

### `Pipeline aborted at IngestorAgent`
- Non-retryable — the input directory is missing or no files were found
- Use absolute paths when running in Docker

### Performance: slow analysis
- Each job requires one LLM call for classification and one per batch for enrichment
- For large portfolios (100+ jobs), consider batching by technology or complexity tier
- Set `AGENT_TASK_TIMEOUT_SECONDS=3600` for very large DSX files

---

## 10. Development Workflow

```bash
# Install with dev extras
make install

# Run tests
make test              # full suite with coverage
make test-unit         # unit tests only (fast)
make test-fast         # minimal smoke test

# Lint + format
make lint
make format

# Type check
make typecheck

# Build docs
make docs              # → docs/_build/html/index.html
make docs-serve        # live-reload on http://localhost:8888

# Clean
make clean
```

---

## 11. Adding a New Parser

1. Create `parsers/mytech_parser.py` extending `BaseParser`:

```python
from parsers.base_parser import BaseParser
from core.models import ParsedJob
from pathlib import Path

class MyTechParser(BaseParser):
    SUPPORTED_EXTENSIONS = {".myext"}
    SOURCE_TECH          = "MyTech"

    def parse(self, path: Path) -> ParsedJob | None:
        raw     = self._read(path)
        size_kb = self._size_kb(path)
        # ... parse raw content ...
        return ParsedJob(
            job_name    = path.stem,
            file_path   = str(path),
            file_size_kb= size_kb,
            source_tech = self.SOURCE_TECH,
            llm_context = "=== MYTECH JOB: ... ===\n...",
            raw_excerpt = raw[:2500],
        )
```

2. Register in `parsers/base_parser.py` → `ParserRegistry.default()`:

```python
from parsers.mytech_parser import MyTechParser
registry.register(FileType.MYTECH, MyTechParser())
```

3. Add `MYTECH = "MyTech"` to `core/models.py` → `FileType` enum.

4. Add `--file-type MyTech` to the CLI choices in `cli.py`.

5. Write tests in `tests/unit/test_parsers.py`.

---

## 12. Adding a New Agent

1. Create `agents/my_agent.py` extending `BaseAgent`:

```python
from agents.base import BaseAgent
from core.models import PipelineContext

class MyAgent(BaseAgent):
    name = "MyAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        # Read from ctx, do work, write back to ctx
        result = do_work(ctx.parsed_jobs)
        ctx.extra["my_result"] = result
        return {"processed": len(result)}

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"jobs": len(ctx.parsed_jobs)}
```

2. Insert into the pipeline in `agents/orchestrator.py`:

```python
from agents.my_agent import MyAgent

self._agents = [
    IngestorAgent(gw, obs),
    AnalyzerAgent(gw, obs),
    MyAgent(gw, obs),          # ← insert here
    PatternClassifierAgent(gw, obs),
    ...
]
```

3. Write tests in `tests/unit/test_agents.py`.

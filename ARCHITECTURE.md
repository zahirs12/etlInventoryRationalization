# ARCHITECTURE.md — ETL Modernization Analyzer

> **Living document.** Update alongside every significant structural change.
> Version-controlled in Git alongside source code.

| Attribute | Value |
|---|---|
| **Version** | 2.0 |
| **Status** | Current |
| **Last Updated** | April 2026 |

---

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Architectural Goals and Constraints](#2-architectural-goals-and-constraints)
3. [High-Level Architecture](#3-high-level-architecture)
4. [Module Structure](#4-module-structure)
5. [Agent Pipeline Design](#5-agent-pipeline-design)
6. [Parser Architecture](#6-parser-architecture)
7. [Database Architecture](#7-database-architecture)
8. [Observability Architecture](#8-observability-architecture)
9. [LLM Gateway Design](#9-llm-gateway-design)
10. [Data Flow](#10-data-flow)
11. [Key Design Decisions](#11-key-design-decisions)
12. [C4 Diagrams](#12-c4-diagrams)
13. [Testing Architecture](#13-testing-architecture)
14. [Deployment](#14-deployment)
15. [Known Limitations and Roadmap](#15-known-limitations-and-roadmap)

---

## 1. System Overview

The **ETL Modernization Analyzer** is a multi-agent AI platform that converts legacy ETL
portfolios into structured migration intelligence targeting **Databricks Lakehouse**.

### Pipeline at a Glance

```
ETL Source Files (.dsx / .mp / .py / .dag)
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Agent Pipeline (7 stages)                    │
│                                                                 │
│  1. IngestorAgent      — file discovery (no LLM)               │
│  2. AnalyzerAgent      — deterministic parsing (no LLM)        │
│  3. ClassifierAgent    — LLM pattern detection                  │
│  4. ComplexityAgent    — 4-tier scoring (no LLM)               │
│  5. RationalizationAgent — TIME framework (phases 1-5 no LLM)  │
│  6. EnrichmentAgent    — LLM effort/priority/skeletons          │
│  7. ReportAgent        — all output artefacts (1 LLM call)     │
│                                                                 │
└──────────────────────────┬──────────────────────────────────────┘
                           │ _persist_to_db()
                           ▼
              ┌────────────────────────┐
              │  SQLite Database       │
              │  logs/etl_platform.db  │
              │  analysis_runs         │
              │  jobs                  │
              │  job_complexity        │
              │  patterns              │
              │  rationalization_findings│
              └────────────────────────┘
                           │
              ┌────────────────────────┐
              │  Output Files          │
              │  output/<run_id>/      │
              │  *.json / *.xlsx       │
              │  *.html / *.md         │
              └────────────────────────┘
```

### Source System Support

| Technology | Extensions | Parser Strategy |
|---|---|---|
| IBM DataStage | `.dsx`, `.xml` | Format-detected: DSX text (proprietary) OR XML (XMI) |
| Ab Initio | `.mp`, `.phase`, `.xfr`, `.plan` | Regex block grammar |
| Apache Beam | `.py` (content-detected) | Python AST walker |
| Apache Airflow | `.py`, `.dag` (content-detected) | Python AST walker |

### LLM Provider Support

Switch provider with one environment variable — zero code changes:

```env
LLM_PROVIDER=openai      # GPT-4o
LLM_PROVIDER=anthropic   # Claude Sonnet
LLM_PROVIDER=gemini      # Gemini 1.5 Pro
LLM_PROVIDER=bedrock     # Anthropic on AWS Bedrock
```

---

## 2. Architectural Goals and Constraints

### Goals

| Goal | Rationale |
|---|---|
| **Determinism first** | Phases 1–5 of every analysis are deterministic. LLM is bounded, auditable enrichment only. Same input → same complexity score, every run. |
| **LLM as bounded enricher** | LLM calls produce patterns, effort estimates, and PySpark sketches — not structural facts. Structural facts come from parsers. |
| **Parser correctness** | DataStage `.dsx` files are NOT XML. Format detection must happen before any parse attempt. |
| **Database persistence** | Every run must survive process restart. `AnalysisRepository` is wired into `Orchestrator.__init__()`. |
| **Single mutable state** | `PipelineContext` threads through all agents — no agent needs to know about others. |
| **Provider agnosticism** | `LLMGateway` abstracts all four providers behind one `complete(system, user)` interface. |
| **Full auditability** | Five NDJSON log streams + SQLite history = complete audit trail. |

### Hard Constraints

- **No XML parsing of DSX files** — DataStage `.dsx` is proprietary text. Only `.xml` files use ElementTree.
- **API key isolation** — keys never stored in logs; only SHA-256 prompt hash written to `llm_calls.log`.
- **No side effects in parsers** — parsers are pure functions: `Path → ParsedJob | None`.
- **Python ≥ 3.10** — uses `from __future__ import annotations`, `match`-compatible types.
- **SQLite in WAL mode** — enables concurrent log viewer reads during live pipeline run.

---

## 3. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ETL Modernization Analyzer                           │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  CLI (cli.py) — analyze / status / logs / runs / report / metrics   │   │
│  └────────────────────────────────┬────────────────────────────────────┘   │
│                                   │                                         │
│  ┌────────────────────────────────▼────────────────────────────────────┐   │
│  │  Orchestrator (agents/orchestrator.py)                              │   │
│  │  ├─ Instantiates AnalysisRepository on __init__                     │   │
│  │  ├─ Calls create_run() before agents start                          │   │
│  │  ├─ Runs 7 agents sequentially with exponential back-off retry      │   │
│  │  └─ Calls _persist_to_db() after all agents complete                │   │
│  └──────┬──────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│  ┌──────▼──────┐  ┌──────────┐  ┌─────────────┐  ┌──────────────────────┐ │
│  │ Agent Layer │  │ Parser   │  │ LLM Gateway │  │  Persistence Layer   │ │
│  │             │  │ Layer    │  │             │  │                      │ │
│  │ 7 agents    │  │          │  │ OpenAI      │  │ SQLite               │ │
│  │ (individual │  │ DataStage│  │ Anthropic   │  │ ├─ analysis_runs     │ │
│  │  .py files) │  │ AbInitio │  │ Gemini      │  │ ├─ jobs              │ │
│  │             │  │ Beam     │  │ Bedrock     │  │ ├─ job_complexity    │ │
│  │             │  │ Airflow  │  │             │  │ ├─ patterns          │ │
│  └──────┬──────┘  └──────────┘  └─────────────┘  │ └─ rationalization  │ │
│         │                                          │    _findings        │ │
│  ┌──────▼──────────────────┐                      └──────────────────────┘ │
│  │  Observability          │                                               │
│  │  ├─ app.log             │                                               │
│  │  ├─ agent_trace.log     │                                               │
│  │  ├─ llm_calls.log       │                                               │
│  │  ├─ errors.log          │                                               │
│  │  └─ audit.log           │                                               │
│  └─────────────────────────┘                                               │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Module Structure

```
etl_platform/
│
├── agents/                         Seven individual agent files
│   ├── base.py                     Abstract BaseAgent (LLM helpers, agent_span, retry)
│   ├── ingestor_agent.py           File discovery (no LLM)
│   ├── analyzer_agent.py           Dispatches to ParserRegistry (no LLM)
│   ├── classifier_agent.py         LLM pattern classification
│   ├── complexity_agent.py         Deterministic 4-tier scoring (no LLM)
│   ├── rationalization_agent.py    TIME framework rationalization (phases 1-5 no LLM)
│   ├── enrichment_agent.py         LLM effort/priority/skeleton enrichment
│   ├── report_agent.py             HTML/Excel/JSON/Markdown outputs
│   └── orchestrator.py             Pipeline controller + DB persistence wiring
│
├── parsers/                        Five individual parser files
│   ├── base_parser.py              BaseParser ABC + ParserRegistry + auto-detection
│   ├── datastage_parser.py         DSX text parser + XML parser + regex fallback
│   ├── abinitio_parser.py          Ab Initio .mp/.phase block grammar parser
│   ├── beam_parser.py              Apache Beam Python AST walker
│   └── airflow_parser.py           Apache Airflow Python AST walker
│
├── core/
│   ├── models.py                   All domain models (ParsedJob, PipelineContext, etc.)
│   └── settings.py                 Typed frozen config from .env (includes db_path)
│
├── llm/
│   ├── gateway.py                  Provider-agnostic LLM client (lazy init)
│   └── health_check.py             Provider connectivity test
│
├── models/
│   ├── complexity.py               ComplexityScoringEngine (9 dimensions, 4 tiers)
│   ├── rationalization.py          RationalizationFinding, DuplicateGroup, etc.
│   └── repository.py               Thread-safe SQLite wrapper (5 tables)
│
├── observability/
│   ├── logger.py                   5 NDJSON log streams + agent_span() context mgr
│   ├── log_viewer.py               CLI log inspector (filter/tail/export/stats)
│   └── metrics.py                  Aggregate KPIs (tokens, cost, agent p50/p95)
│
├── prompts/
│   └── templates.py                All LLM prompts versioned (PROMPT_VERSION=3.1.0)
│
├── tests/
│   └── unit/
│       ├── test_parsers.py         47 parser tests (all four technologies)
│       ├── test_core.py            28 tests (settings, models, observability)
│       ├── test_agents.py          28 agent pipeline tests (mocked LLM)
│       ├── test_rationalization.py 75 rationalization tests
│       ├── test_datastage_dsx.py   50 DSX-specific parser tests (root cause fix)
│       └── test_repository.py      35 SQLite persistence tests (root cause fix)
│
├── cli.py                          CLI entry point (8 subcommands)
├── Makefile
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── EXECUTION.md
├── README.md
└── ARCHITECTURE.md                 ← This file
```

---

## 5. Agent Pipeline Design

### Sequential Pipeline with Retry

```
PipelineContext (shared mutable state)
        │
        ▼
IngestorAgent ──────────────────────────────── no LLM
  Discovers source files → ctx.file_paths
        │
        ▼
AnalyzerAgent ──────────────────────────────── no LLM
  ParserRegistry dispatches → ctx.parsed_jobs
  Writes native_inventory.json
        │
        ▼
PatternClassifierAgent ─────────────────────── LLM (1 call/job)
  Per-job pattern detection → ctx.classified_patterns
        │
        ▼
ComplexityScorerAgent ──────────────────────── no LLM
  9-dimension scoring → ctx.complexity_results
  Stamps patterns with complexity tier
        │
        ▼
RationalizationAgent ───────────────────────── phases 1-5 no LLM, phase 6 LLM
  Phase 1: SHA-256 fingerprinting
  Phase 2: Pairwise Jaccard similarity
  Phase 3: Union-Find duplicate clustering
  Phase 4: Dependency graph
  Phase 5: Obsolescence signal detection
  Phase 6: LLM validation (batches of 8)
  → ctx.rationalization_results
        │
        ▼
EnrichmentAgent ────────────────────────────── LLM (batches of 10)
  Adds effort/priority/skeletons → ctx.enriched_patterns
        │
        ▼
ReportAgent ────────────────────────────────── LLM (1 call: migration plan)
  Writes all output files
        │
        ▼
_persist_to_db() ──────────────────────────── SQLite writes
  Persists jobs, complexity, patterns, rationalization
  complete_run() → status=DONE
```

### Retry Policy

Each agent is wrapped in `_run_with_retry()` with exponential back-off:

```
Attempt 1 → fail → wait 2s
Attempt 2 → fail → wait 4s
Attempt 3 → fail → abort with ctx.errors entry
```

`FileNotFoundError` and `ValueError` from `IngestorAgent` abort immediately
(non-retryable configuration errors).

### Agent Contract (BaseAgent)

```python
class BaseAgent(ABC):
    def run(self, ctx: PipelineContext) -> PipelineContext:
        # Calls _execute() inside obs.agent_span() context manager
        # agent_span() emits agent_start/agent_end to agent_trace.log
        # Writes <AgentName>.json to output/<run_id>/

    @abstractmethod
    def _execute(self, ctx: PipelineContext) -> dict:
        # Subclass business logic
        # Reads from ctx, writes back to ctx, returns summary dict
```

---

## 6. Parser Architecture

### Format Detection (DataStage DSX)

This is the most critical fix in v2.0. The three-layer cascade:

```
parse(path: Path)
        │
        ▼
Read raw bytes → strip BOM
        │
        ▼
Inspect first 512 bytes
        │
   ┌────┴────┐
   │  <?xml  │ → YES → _try_xml() → ElementTree
   │  prefix?│         (fails → _parse_regex())
   └────┬────┘
        │ NO
        ▼
_parse_dsx_text()          ← Native DSX block grammar parser
  • CDMSVersion "7.0"        NO ElementTree involved
  • BEGIN DSJOB … END DSJOB
  • StageType { Identifier "…" }
  • DSLink { SourceStage "…" TargetStage "…" }
  • DSParameter { Identifier "…" }
  • TableName "…"
  • SQLStatement "…"
  • Derivation "…"
```

### Why DSX is NOT XML

Real DataStage `.dsx` files begin with:
```
CDMSVersion "7.0"
ExportDate "2024-01-15 09:30:00"
ServerName "DS_PROD_SVR"
BEGIN HEADER
    ServerVersion "11.7.1.0"
END HEADER
BEGIN DSJOB
    Identifier "JOB_ASSET_DEPRECIATION"
    ...
```

`ElementTree.fromstring()` receives `C` as the first character and fails
with `"syntax error: line 1, column 0"` immediately. This is the root cause
of all six "ET parse failed" lines in the error log.

The fix routes all `.dsx` files that don't start with `<?xml` to the native
DSX text parser, which never touches ElementTree.

### ParserRegistry

```python
registry = ParserRegistry.default()   # all four parsers registered
job      = registry.parse(path, FileType.DATASTAGE)
# → auto-detects format, calls correct parser, returns ParsedJob | None
```

### ParsedJob — Normalised Output

Every parser (DataStage, AbInitio, Beam, Airflow) produces one `ParsedJob`:

```python
@dataclass
class ParsedJob:
    job_name:          str
    file_path:         str
    file_size_kb:      int
    source_tech:       str
    component_count:   int           # stages/transforms/operators
    connection_count:  int           # links/edges/dependencies
    component_types:   dict          # type → count
    source_objects:    list[str]     # source tables/topics
    target_objects:    list[str]     # target tables/topics
    parameters:        list[str]
    sql_snippets:      list[str]
    expressions:       list[str]
    has_custom_code:   bool
    has_cdc:           bool
    has_scd:           bool
    has_streaming:     bool
    has_parallel:      bool
    has_conditional:   bool
    has_aggregation:   bool
    has_error_handling:bool
    has_external_calls:bool
    tech_notes:        list[str]
    llm_context:       str           # pre-formatted prompt block
    raw_excerpt:       str           # first 2500 chars of source
```

---

## 7. Database Architecture

### Schema

```sql
-- Run-level record (created BEFORE agents start)
analysis_runs (
    run_id          TEXT PRIMARY KEY,
    source_tech     TEXT,
    source_dir      TEXT,
    output_dir      TEXT,
    started_at      TEXT,
    completed_at    TEXT,
    status          TEXT DEFAULT 'RUNNING',
    total_jobs      INTEGER,
    total_patterns  INTEGER,
    total_effort_days INTEGER
)

-- One row per parsed job
jobs (
    job_id              TEXT PRIMARY KEY,
    run_id              TEXT REFERENCES analysis_runs,
    job_name            TEXT,
    file_path           TEXT,
    file_size_kb        INTEGER,
    source_tech         TEXT,
    stage_count         INTEGER,
    has_custom_code     INTEGER,   -- boolean
    has_cdc             INTEGER,
    has_scd             INTEGER,
    has_streaming       INTEGER,
    source_tables_json  TEXT,      -- JSON array
    target_tables_json  TEXT,
    stage_types_json    TEXT,
    raw_source_excerpt  TEXT
)

-- Complexity result per job
job_complexity (
    job_id          TEXT PRIMARY KEY REFERENCES jobs,
    tier            TEXT,          -- Simple/Medium/Complex/Very Complex
    tier_numeric    INTEGER,       -- 1/2/3/4
    score           INTEGER,
    confidence      INTEGER,
    rationale       TEXT,
    ...dimension_scores...
)

-- Classified + enriched patterns
patterns (
    pattern_id          TEXT PRIMARY KEY,
    job_id              TEXT REFERENCES jobs,
    run_id              TEXT,
    pattern_name        TEXT,
    pattern_category    TEXT,
    confidence_score    INTEGER,
    migration_notes     TEXT,
    pyspark_skeleton    TEXT,
    ...
)

-- Rationalization findings (DDL-on-demand)
rationalization_findings (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id              TEXT,
    job_name            TEXT,
    decision            TEXT,      -- Migrate/Consolidate/Deprecate/Eliminate
    rationale           TEXT,
    confidence          INTEGER,
    similarity_score    REAL,
    nearest_duplicate   TEXT,
    is_pass_through     INTEGER,
    has_no_downstream   INTEGER,
    migration_wave      INTEGER,
    estimated_saving_days INTEGER,
    signals_json        TEXT,
    llm_recommendation  TEXT,
    llm_migration_notes TEXT
)
```

### Connection Management

`AnalysisRepository` opens a new connection per operation (context manager pattern):

```python
@contextmanager
def _conn(self):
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
```

**WAL mode** is enabled via `PRAGMA journal_mode=WAL` at schema initialisation,
allowing concurrent reads from the log viewer CLI while the pipeline writes.

### Persistence Flow

```
Orchestrator.__init__()
    └── AnalysisRepository(db_path)  ← creates file + schema

Orchestrator.run()
    ├── repo.create_run(run_id, ...)  ← written BEFORE agents start
    ├── [run 7 agents]
    └── _persist_to_db(ctx)
        ├── for job in ctx.parsed_jobs:
        │   ├── repo.upsert_job(run_id, job)
        │   └── repo.upsert_complexity(job_id, run_id, cr)
        ├── for job_name, patterns in patterns_by_job.items():
        │   └── repo.upsert_patterns(job_id, run_id, patterns)
        ├── repo.upsert_rationalization(run_id, findings)
        └── repo.complete_run(run_id, status='DONE')
```

---

## 8. Observability Architecture

### Five Log Streams

All streams use **NDJSON format** — one JSON object per line:

```
logs/
├── app.log           General platform events (INFO+)
├── agent_trace.log   agent_start / agent_end events with duration
├── llm_calls.log     Every LLM call: provider, model, tokens, latency, hash
├── errors.log        All exceptions with Python tracebacks
└── audit.log         Immutable: system_start, agent_start, agent_end, pipeline_complete
```

### agent_span() Context Manager

Every agent execution is wrapped by `obs.agent_span()`:

```python
with obs.agent_span(ctx, "PatternClassifierAgent") as span:
    patterns = classify(ctx.parsed_jobs)
    span.output["patterns"] = patterns
```

On exit, `agent_span` automatically:
1. Records `duration_ms`
2. Writes `<AgentName>.json` to `output/<run_id>/`
3. Appends `AgentResult` to `ctx.agent_results`
4. Emits `agent_end` to `agent_trace.log` and `audit.log`

### Log Viewer CLI

```bash
python cli.py logs --stream agent_trace --tail 20
python cli.py logs --stream llm_calls  --filter "agent_name=PatternClassifierAgent"
python cli.py logs --stream errors
python cli.py logs --stats
```

---

## 9. LLM Gateway Design

### Provider-Agnostic Interface

```python
gw   = LLMGateway(settings.llm, obs)
resp = gw.complete(system=SYSTEM_PROMPT, user=user_prompt,
                   job_id=ctx.job_id, agent_name="MyAgent")
text = resp.text
```

### Lazy Client Initialisation

The provider SDK client is instantiated on the **first** `complete()` call:
- Avoids import errors for uninstalled provider SDKs
- Enables the platform to start without all four SDKs installed

### Prompt Safety

- Raw prompts are **never stored** in logs (only SHA-256 hash)
- `LOG_PROMPT_PREVIEW=true` enables first-250-char preview (disabled by default)
- API keys never appear in any log stream

---

## 10. Data Flow

### Single Analysis Run (Happy Path)

```
1. cli.py analyze --file-type DataStage --input-dir ./exports
        │
        ▼
2. Orchestrator.__init__()
   → AnalysisRepository(db_path)  DB file created + schema initialised

3. Orchestrator.run()
   → repo.create_run(run_id)      Row written to analysis_runs (status=RUNNING)

4. IngestorAgent
   → discovers .dsx files
   → ctx.file_paths = ["/path/JOB_ASSET_DEPRECIATION.dsx", ...]

5. AnalyzerAgent → ParserRegistry.parse(path, FileType.DATASTAGE)
   → DataStageParser.parse()
   → detect format: head starts with "CDMSVersion" → DSX text path
   → _parse_dsx_text(): regex extraction of stages, links, SQL, params
   → returns ParsedJob(job_name="JOB_ASSET_DEPRECIATION", component_count=5, ...)
   → ctx.parsed_jobs = [ParsedJob(...), ...]
   → writes native_inventory.json

6. PatternClassifierAgent
   → for each ParsedJob: LLM call with llm_context (not raw source)
   → ctx.classified_patterns = [{pattern_name: "...", confidence: 85, ...}, ...]

7. ComplexityScorerAgent
   → for each ParsedJob: 9-dimension score
   → tier="Medium", score=42, confidence=88
   → ctx.complexity_results = {"JOB_ASSET_DEPRECIATION": {tier: "Medium", ...}}

8. RationalizationAgent
   → Phases 1-5: fingerprint, Jaccard, Union-Find, dep graph, signals
   → Phase 6: LLM validation batch
   → ctx.rationalization_results = {findings: [...], summary: {...}}

9. EnrichmentAgent
   → batches of 10 patterns → LLM adds effort/priority/skeletons
   → ctx.enriched_patterns = [{..., migration_effort_days: 5, ...}, ...]

10. ReportAgent
    → writes inventory.json, inventory.xlsx, inventory.html
    → LLM call → migration_plan.md
    → writes rationalization_summary.json, rationalization_report.html

11. _persist_to_db(ctx)
    → upsert_job() × N jobs
    → upsert_complexity() × N jobs
    → upsert_patterns() × M patterns
    → upsert_rationalization() × N findings
    → complete_run(status="DONE")

12. obs.write_pipeline_summary(ctx)
    → output/<run_id>/pipeline_summary.json
```

---

## 11. Key Design Decisions

### ADR-01: DSX Format Detection Before Parse Attempt

**Context:** All six DataStage `.dsx` files in the error log failed with
`"ET parse failed … syntax error: line 1, column 0"` — meaning they were
all proprietary-text DSX files, not XML.

**Decision:** Inspect first 512 bytes of every DataStage file before
attempting any parse. Only files beginning with `<?xml` are passed to
ElementTree. All others go to the native DSX text parser.

**Consequence:** ET warnings eliminated for all real-world DSX files.
XML path still works for DataStage 11.7+ XMI exports.

---

### ADR-02: Repository Wired into Orchestrator, Not Agents

**Context:** `AnalysisRepository` was an orphaned module — defined but
never instantiated. Individual agents could not easily share a DB connection.

**Decision:** Instantiate one `AnalysisRepository` in `Orchestrator.__init__()`
and call `_persist_to_db()` once after all agents complete.

**Consequence:** Clean separation — agents write to `ctx`, orchestrator
persists `ctx` to DB. Agents remain DB-ignorant and easy to test in isolation.

---

### ADR-03: DDL-on-Demand for New Tables

**Context:** Adding `rationalization_findings` table would break existing
databases that lack the table.

**Decision:** `upsert_rationalization()` executes `CREATE TABLE IF NOT EXISTS`
inside its own transaction before any insert.

**Consequence:** Zero-migration upgrades — existing databases continue working;
the new table is silently created on first rationalization run.

---

### ADR-04: Determinism-First with LLM as Bounded Enricher

**Context:** LLM responses are non-deterministic; relying on them for
structural facts makes results unreproducible.

**Decision:** Phases 1–5 of the analysis pipeline use only deterministic
regex, AST, and graph algorithms. LLM is called only for:
- Pattern naming and description (classifier)
- Effort estimates and code sketches (enrichment)
- Rationalization decision validation (rationalization)
- Migration plan narrative (report)

**Consequence:** Identical input files always produce identical complexity
scores, fingerprints, and Jaccard scores. LLM output varies but is clearly
labelled as advisory, not structural.

---

## 12. C4 Diagrams

### Level 1 — System Context

```mermaid
C4Context
  title ETL Modernization Analyzer — System Context

  Person(migEng,   "Migration Engineer",  "Uploads ETL files; reads inventory reports")
  Person(techLead, "Technical Lead",      "Reviews rationalization decisions; approves waves")
  Person(platEng,  "Platform Engineer",   "Monitors logs, metrics, database")

  System(analyzer, "ETL Modernization Analyzer",
    "Parses legacy ETL, scores complexity, detects duplicates,\nproduces migration inventory targeting Databricks")

  System_Ext(llm,     "LLM Provider",    "OpenAI / Anthropic / Gemini / Bedrock")
  System_Ext(databricks, "Databricks",   "Target platform for migrated PySpark jobs")

  Rel(migEng,   analyzer,    "Runs CLI; reads Excel/HTML reports", "Local CLI")
  Rel(techLead, analyzer,    "Reviews migration_plan.md + rationalization", "File review")
  Rel(platEng,  analyzer,    "Monitors logs + SQLite DB", "CLI / File I/O")
  Rel(analyzer, llm,         "Pattern classification + enrichment", "HTTPS REST")
```

### Level 2 — Container

```mermaid
C4Container
  title ETL Modernization Analyzer — Container Diagram

  Person(user, "Migration Engineer")

  System_Boundary(platform, "ETL Modernization Analyzer") {
    Container(cli,     "CLI (cli.py)",         "Python",   "8 subcommands: analyze/report/logs/...")
    Container(orch,    "Orchestrator",          "Python",   "7-agent pipeline + DB persistence")
    Container(parsers, "Parser Layer",          "Python",   "4 technology parsers, no LLM")
    Container(agents,  "Agent Layer",           "Python",   "7 specialist agents")
    Container(llmgw,   "LLM Gateway",           "Python",   "Provider-agnostic, lazy init")
    Container(db,      "SQLite DB",             "sqlite3",  "logs/etl_platform.db")
    Container(logs,    "Log Files",             "NDJSON",   "5 structured streams in logs/")
    Container(output,  "Output Files",          "FS",       "output/<run_id>/*.json/*.xlsx/*.html")
  }

  System_Ext(llm, "LLM API")

  Rel(user,    cli,     "Runs commands",       "CLI")
  Rel(cli,     orch,    "Orchestrator.run()",  "Python call")
  Rel(orch,    parsers, "parse(path)",         "Python call")
  Rel(orch,    agents,  "agent.run(ctx)",      "Python call")
  Rel(agents,  llmgw,   "gw.complete()",       "Python call")
  Rel(llmgw,   llm,     "REST API call",       "HTTPS")
  Rel(orch,    db,      "upsert_*() calls",    "sqlite3")
  Rel(orch,    logs,    "NDJSON writes",       "File I/O")
  Rel(agents,  output,  "Write report files",  "File I/O")
```

---

## 13. Testing Architecture

### Test Pyramid

```
263 total tests

┌─────────────────────────────────────────────────────┐
│                   Unit Tests (263)                  │
│                                                     │
│  test_parsers.py          47  (all 4 technologies)  │
│  test_core.py             28  (settings, models)    │
│  test_agents.py           28  (pipeline, mocked LLM)│
│  test_rationalization.py  75  (TIME framework)      │
│  test_datastage_dsx.py    50  (DSX root cause fix)  │
│  test_repository.py       35  (SQLite persistence)  │
└─────────────────────────────────────────────────────┘
```

### Key Testing Patterns

**Parser tests** — use `tmp_path` fixture to write realistic DSX/MP/PY files and
assert on extracted `ParsedJob` fields.  No mocking required; parsers are pure functions.

**Agent tests** — `LLMGateway.complete` is replaced with `MagicMock` returning a
fixed `LLMResponse`.  All agents are tested end-to-end including file I/O.

**Repository tests** — use isolated `tmp_path` SQLite databases; assert on raw
`sqlite3.connect()` queries to verify the data is actually on disk.

**Rationalization tests** — test each of the 6 detection phases in isolation,
then test the full agent via `_execute()`.

### Running Tests

```bash
make test           # full suite + coverage report
make test-unit      # unit tests only (fastest)
pytest tests/unit/test_datastage_dsx.py   -v   # DSX parser only
pytest tests/unit/test_repository.py      -v   # DB persistence only
```

---

## 14. Deployment

### Local Development

```bash
pip install -e ".[dev]"
cp .env.example .env
# edit .env: set LLM_PROVIDER + API key

./scripts/health_check.sh           # pre-flight
python cli.py analyze --file-type DataStage --input-dir ./exports
python cli.py report                # read from SQLite
python cli.py logs --stream app --tail 20
```

### Docker

```bash
docker build -t etl-analyzer:latest .
docker run --rm --env-file .env \
  -v $(pwd)/exports:/app/exports:ro \
  -v $(pwd)/output:/app/output \
  -v $(pwd)/logs:/app/logs \
  etl-analyzer:latest \
  analyze --file-type DataStage --input-dir /app/exports
```

### Key Environment Variables

```env
LLM_PROVIDER=openai            # or: anthropic | gemini | bedrock
OPENAI_API_KEY=sk-proj-...
DB_PATH=logs/etl_platform.db   # SQLite database path
OUTPUT_DIR=output              # analysis output root
LOG_DIR=logs                   # NDJSON log files directory
LOG_LEVEL=INFO
AGENT_MAX_RETRIES=3
```

---

## 15. Known Limitations and Roadmap

| Limitation | Impact | Planned Fix |
|---|---|---|
| Parsers extract from static files only | Dynamic jobs (runtime params) not fully analysed | Add parameter resolution from `.env`/param file |
| LLM confidence self-reported | Pattern confidence may not reflect semantic accuracy | Add AST-level PySpark validation |
| No web UI | CLI-only in v1.0 | React frontend in v2.0 (see architecture reference) |
| Single SQLite file | Concurrent multi-user writes blocked | PostgreSQL backend option in v2.0 |
| Pattern library cold start | First few runs have lower confidence | Pre-load from client DataStage export analysis |

### Roadmap

```
v1.0 (current)          v2.0                    v3.0
────────────            ──────────              ──────────
DataStage DSX ✓         Web UI (React)          Multi-tenant
Ab Initio     ✓         GitHub PR creation      GCP Cloud Run
Beam/Airflow  ✓         ChromaDB RAG            VS Code Extension
SQLite persist ✓        Vertex AI              Direct Dataproc
5 log streams ✓         Fine-tuning pipeline    submission
DSX parser    ✓         PySpark validation
   (fixed)
DB wiring     ✓
   (fixed)
```

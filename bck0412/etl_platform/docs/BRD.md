# Business Requirements Document (BRD)
## ETL Modernization Analyzer Platform

| Attribute       | Value                                    |
|-----------------|------------------------------------------|
| **Document ID** | BRD-ETL-001                              |
| **Version**     | 2.0                                      |
| **Status**      | Approved                                 |
| **Owner**       | Data Engineering Practice                |
| **Last Updated**| April 2026                               |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Business Context and Problem Statement](#2-business-context-and-problem-statement)
3. [Stakeholders](#3-stakeholders)
4. [Business Objectives](#4-business-objectives)
5. [Scope](#5-scope)
6. [Functional Requirements](#6-functional-requirements)
7. [Non-Functional Requirements](#7-non-functional-requirements)
8. [Source System Coverage](#8-source-system-coverage)
9. [Migration Intelligence Output](#9-migration-intelligence-output)
10. [Rationalization Requirements](#10-rationalization-requirements)
11. [Persistence and Reporting Requirements](#11-persistence-and-reporting-requirements)
12. [Observability Requirements](#12-observability-requirements)
13. [Known Issues — Resolved](#13-known-issues--resolved)
14. [Acceptance Criteria](#14-acceptance-criteria)
15. [Glossary](#15-glossary)

---

## 1. Executive Summary

The **ETL Modernization Analyzer** is an AI-powered portfolio intelligence platform that
automates the discovery, analysis, classification, and rationalization of legacy ETL
workloads to support large-scale migration programmes to **Databricks Lakehouse**.

The platform replaces weeks of manual Excel inventory work with a single CLI command.
It produces board-ready Excel/HTML reports, a phased migration roadmap, complexity-tiered
inventory, and a rationalization decision for every job in the portfolio — identifying
which jobs to **Migrate**, **Consolidate**, **Deprecate**, or **Eliminate** before the
migration project begins.

### Business Value

| Metric                        | Typical Outcome                              |
|-------------------------------|----------------------------------------------|
| Portfolio inventory effort    | 3–6 weeks manual → < 1 hour automated        |
| Jobs rationalized (not migrated) | 25–40% of portfolio                       |
| Estimated person-day savings   | 15–50 days on a 100-job portfolio            |
| Migration planning accuracy    | Complexity-tiered with 9-dimension scoring   |
| Audit trail                    | Full SQLite persistence + 5 log streams      |

---

## 2. Business Context and Problem Statement

### 2.1 The Migration Challenge

Enterprise organisations running IBM DataStage, Ab Initio, Apache Beam, and Apache Airflow
face mounting pressure to migrate legacy ETL workloads to cloud-native platforms.
A typical Fortune-500 data warehouse contains 200–2,000 ETL jobs accumulated over 10–20 years.

### 2.2 Pain Points Addressed

| Pain Point | Current State | Target State |
|---|---|---|
| **Inventory effort** | Manual spreadsheets, weeks of analyst time | Automated scan in minutes |
| **Hidden duplicates** | Unknown — no cross-job analysis | Jaccard similarity + fingerprint detection |
| **Complexity guesswork** | Subjective T-shirt sizing | Deterministic 9-dimension scoring |
| **Obsolete jobs migrated** | All jobs migrated regardless of value | TIME-framework rationalization |
| **No audit trail** | Lost in email threads | Full SQLite persistence + log files |
| **Tool proliferation** | Separate tools for DataStage, Ab Initio, Airflow | Single CLI, four parsers |

### 2.3 DataStage DSX Parser Issue (Resolved)

**Root Cause Identified:** IBM DataStage `.dsx` export files use a **proprietary
block-based key-value text format** — NOT XML. Real DataStage exports begin with
`CDMSVersion "7.0"` and use `BEGIN DSJOB … END DSJOB` block delimiters.

Python's `xml.etree.ElementTree.fromstring()` fails immediately with
`"syntax error: line 1, column 0"` because it encounters `C` (the first character
of `CDMSVersion`) instead of `<`.

**Fix Applied:** Complete rewrite of `parsers/datastage_parser.py` with:
1. **Format detection layer** — inspects the first 512 bytes: `<?xml` prefix → XML path;
   everything else → DSX proprietary text path
2. **Native DSX text parser** — regex extraction for the block grammar (no XML involved)
3. **XML parser** — ElementTree for DataStage 11.7+ XMI exports only
4. **BOM handling** — UTF-8, UTF-16 BOM stripped before format detection
5. **Multi-encoding** — UTF-8 / Latin-1 / CP1252 attempted in order

### 2.4 SQLite Persistence Issue (Resolved)

**Root Cause Identified:** `models/repository.py` defined `AnalysisRepository` but it was
**never instantiated** anywhere — the module was completely orphaned.  No pipeline run
ever wrote a single row to the database.

**Fix Applied:**
- `AnalysisRepository` now instantiated in `Orchestrator.__init__()`
- `create_run()` called at pipeline start; `_persist_to_db()` called at completion
- `db_path` added to `Settings` (default: `logs/etl_platform.db`)
- `report` subcommand added to CLI — reads from SQLite without re-running the pipeline

---

## 3. Stakeholders

| Role | Name / Team | Interest |
|---|---|---|
| **Migration Engineer** | Data Engineering | Uses the tool daily; uploads ETL files; interprets inventory |
| **Technical Lead** | Architecture | Reviews migration plan, wave assignments, rationalization decisions |
| **Programme Manager** | Delivery | Uses effort estimates and complexity distribution for roadmap planning |
| **Data Owner** | Business / Domain | Approves deprecation and elimination decisions |
| **Platform Engineer** | Platform / DevOps | Monitors logs, dashboard, health; manages DB backups |

---

## 4. Business Objectives

| ID  | Objective | Measure of Success |
|-----|-----------|-------------------|
| BO-01 | Automate ETL portfolio inventory | Full inventory in < 10 minutes for 50-job portfolio |
| BO-02 | Detect duplicate and obsolete jobs | ≥ 90% precision on known duplicate pairs |
| BO-03 | Tier jobs by migration complexity | 4-tier scoring consistent with Lakebridge Analyzer |
| BO-04 | Produce board-ready migration artefacts | Excel + HTML + Markdown plan generated per run |
| BO-05 | Persist all analysis for audit | Every run readable from SQLite 30+ days later |
| BO-06 | Support four ETL source technologies | DataStage, Ab Initio, Beam, Airflow all parsed |
| BO-07 | Enable LLM provider switching | Zero code changes to switch OpenAI/Anthropic/Gemini/Bedrock |

---

## 5. Scope

### 5.1 In Scope

- Deterministic parsing of DataStage `.dsx`/`.xml`, Ab Initio `.mp`/`.phase`, Apache Beam
  `.py`, Apache Airflow `.py`/`.dag` files
- 4-tier complexity scoring aligned with Lakebridge Analyzer methodology
- LLM-powered pattern classification with 8,192-token context budget
- LLM-powered enrichment (effort estimates, PySpark skeletons, regulatory flags)
- Portfolio rationalization using Gartner TIME framework
- Duplicate detection via SHA-256 fingerprinting + Jaccard similarity
- SQLite persistence of all pipeline results
- 5-file structured NDJSON observability (app, agent_trace, llm_calls, errors, audit)
- CLI with analyze/status/logs/runs/report/metrics/health/info subcommands
- Excel workbook (5 sheets), interactive HTML dashboard, Markdown migration plan

### 5.2 Out of Scope (v1.0)

- Actual PySpark code generation (analysis only — not transpilation)
- GitHub PR creation (planned for v2.0)
- Web UI / React frontend (planned for v2.0)
- Multi-tenancy / JWT authentication
- GCP Dataproc job submission
- Real-time Kafka / streaming source support in parsers

---

## 6. Functional Requirements

### FR-01: Multi-Source File Discovery

**Priority:** Must Have

The system **shall** scan a specified input directory recursively and collect all files
with the following extensions:

| Extension         | Technology    |
|-------------------|---------------|
| `.dsx`, `.xml`    | DataStage     |
| `.mp`, `.phase`, `.xfr`, `.plan` | Ab Initio |
| `.py`             | Beam or Airflow (content-detected) |
| `.dag`            | Airflow       |
| `.sql`            | Generic SQL   |

The system shall raise a `ValueError` if no supported files are found.

---

### FR-02: Deterministic ETL Parsing (No LLM)

**Priority:** Must Have

The system **shall** parse each discovered file using a technology-specific,
fully deterministic parser that requires no LLM call.

#### FR-02a: DataStage Parser

The system **shall** detect the DataStage file format from the first 512 bytes:

- Files beginning with `<?xml` → ElementTree XML parse (DataStage 11.7+ XMI)
- All other `.dsx` files → proprietary block-grammar regex parser

The system **shall never** attempt `ElementTree.fromstring()` on a non-XML DSX file.

The system **shall** extract from each job:
- Job name (from `Identifier` line or file stem)
- Stage names and types (from stage-type keyword blocks)
- Link source/target pairs (`DSLink` blocks)
- Parameter names (`DSParameter` blocks)
- Table names (`TableName "..."` declarations)
- SQL statements (`SQLStatement "..."` blocks)
- Derivation expressions (`Derivation "..."` blocks)
- Boolean flags: `has_cdc`, `has_scd`, `has_streaming`, `has_aggregation`,
  `has_custom_code`, `has_conditional`, `has_error_handling`, `has_external_calls`

The system **shall** support UTF-8, Latin-1, and CP1252 encoded DSX files (DataStage
exports vary by server OS). UTF-8 and UTF-16 BOM bytes **shall** be stripped before
format detection.

#### FR-02b: Ab Initio Parser

The system **shall** extract from `.mp`/`.phase` files:
- Component names and types from `BEGIN <type> "<name>"` patterns
- SQL from `sql = "..."` blocks
- Parameters from `$VARNAME` references
- Boolean flags for parallel (gather/broadcast), CDC, streaming (MFS), aggregation (rollup)

#### FR-02c: Apache Beam Parser

The system **shall** use Python's `ast` module (not regex) to walk the pipeline file AST
and extract: transform types (ParDo, Filter, GroupByKey, etc.), DoFn class names,
I/O source/sink connectors, window strategies, runner configuration.

#### FR-02d: Apache Airflow Parser

The system **shall** use Python's `ast` module to extract: operator types, task IDs,
dependency edge count (`>>` operators), schedule expression, callback presence, XCom usage,
sensor patterns, and cross-DAG trigger usage.

---

### FR-03: Complexity Scoring (No LLM)

**Priority:** Must Have

The system **shall** score every parsed job across nine measurable dimensions and assign
a 4-tier complexity classification consistent with Lakebridge Analyzer thresholds:

| Tier          | Criteria (DataStage)                                    |
|---------------|---------------------------------------------------------|
| **Simple**    | ≤ 1 source, ≤ 1 target, < 2 expressions with 5+ funcs  |
| **Medium**    | > 1 source OR > 1 target OR joins ≥ 1 OR lookups 4–6   |
| **Complex**   | ≥ 3 Medium criteria OR components ≥ 20 OR CDC/SCD       |
| **Very Complex** | ≥ 3 Complex criteria OR components ≥ 50 OR streaming |

The system **shall** produce a deterministic complexity score for the same input file
across any number of runs.

---

### FR-04: LLM Pattern Classification

**Priority:** Must Have

The system **shall** classify design patterns in each parsed job using one LLM call per
job, using the pre-computed `llm_context` string (not raw source code) to reduce token
usage.

Each classified pattern **shall** include: `pattern_name`, `pattern_category`,
`source_pattern`, `target_pattern`, `confidence_score` (0–100), `complexity`, and
`migration_notes`.

---

### FR-05: LLM Enrichment

**Priority:** Must Have

The system **shall** enrich classified patterns in batches of 10 with: `migration_priority`,
`migration_effort_days`, `reuse_potential`, `pyspark_skeleton`, `databricks_features`,
`testing_approach`, and `regulatory_flags`.

---

### FR-06: Portfolio Rationalization

**Priority:** Must Have

The system **shall** analyse the entire parsed job portfolio as a whole and produce a
`RationalizationFinding` for every job using the Gartner TIME framework adapted for ETL:

| Decision    | Criteria                                              |
|-------------|-------------------------------------------------------|
| Migrate     | Unique logic, active downstream consumers             |
| Consolidate | Jaccard similarity ≥ 0.80 OR identical fingerprint    |
| Deprecate   | No downstream consumers + obsolescence signals        |
| Eliminate   | Pass-through / empty / deprecated naming / superseded |

Detection **shall** use six deterministic phases (no LLM required for phases 1–5):

1. SHA-256 transformation fingerprinting
2. Weighted Jaccard similarity (source 0.35 + target 0.35 + stage_type 0.30)
3. Union-Find duplicate clustering
4. Dependency graph construction (target→source table cross-referencing)
5. Obsolescence signal detection (6 signal types)
6. LLM validation and enrichment (batches of 8)

---

### FR-07: SQLite Persistence

**Priority:** Must Have

The system **shall** persist all pipeline results to an SQLite database at the path
configured by `DB_PATH` (default: `logs/etl_platform.db`).

The system **shall** persist:
- Every pipeline run (table: `analysis_runs`)
- Every parsed job (table: `jobs`)
- Complexity results per job (table: `job_complexity`)
- Classified and enriched patterns (table: `patterns`)
- Rationalization findings (table: `rationalization_findings`)

The database **shall** be initialised (schema created) when `Orchestrator.__init__()`
is called.  The `create_run()` record **shall** be written before agents start so the
run is visible even if the pipeline aborts.

The `complete_run()` record **shall** be written after all agents finish, setting
`status = 'DONE'` or `'DONE_WITH_ERRORS'` as appropriate.

---

### FR-08: Report Generation

**Priority:** Must Have

The system **shall** produce the following output files in `output/<run_id>/`:

| File | Format | Description |
|------|--------|-------------|
| `pipeline_summary.json` | JSON | Full agent result summary |
| `native_inventory.json` | JSON | Raw parser output per job |
| `inventory.json` | JSON | Full enriched pattern list |
| `inventory.xlsx` | Excel | 5-sheet workbook (board-ready) |
| `inventory.html` | HTML | Interactive sortable dashboard |
| `migration_plan.md` | Markdown | LLM-generated phased roadmap |
| `complexity_summary.json` | JSON | Tier distribution |
| `rationalization_summary.json` | JSON | Portfolio-level rationalization KPIs |
| `rationalization_findings.json` | JSON | Per-job rationalization decisions |
| `rationalization_report.html` | HTML | Interactive rationalization dashboard |
| `rationalization_inventory.xlsx` | Excel | 4-sheet rationalization workbook |

---

### FR-09: CLI Report from Database

**Priority:** Must Have

The system **shall** provide a `report` subcommand that reads from the SQLite database
and reproduces a formatted report without re-running the pipeline:

```bash
python cli.py report --run-id <run_id>
python cli.py report                    # uses latest run
python cli.py report --format json      # JSON output
```

---

### FR-10: Observability

**Priority:** Must Have

The system **shall** maintain five NDJSON log streams throughout every run:

| Stream           | Content                                   |
|------------------|-------------------------------------------|
| `app.log`        | General events (INFO+)                    |
| `agent_trace.log`| Per-agent start/stop/duration/status      |
| `llm_calls.log`  | Every LLM call with tokens, latency, hash |
| `errors.log`     | All exceptions with full tracebacks       |
| `audit.log`      | Immutable append-only audit trail         |

---

## 7. Non-Functional Requirements

| ID    | Category        | Requirement                                                         |
|-------|-----------------|---------------------------------------------------------------------|
| NF-01 | Performance     | Inventory of 50 DataStage DSX files completes in < 5 minutes       |
| NF-02 | Reliability     | Any single agent failure must not prevent other agents from running |
| NF-03 | Portability     | Runs on Python 3.10+ on Windows, macOS, Linux                      |
| NF-04 | Security        | API keys never appear in logs (SHA-256 prompt hash only)            |
| NF-05 | Determinism     | Same input files must produce identical complexity scores           |
| NF-06 | Persistence     | SQLite DB survives process restart; WAL mode enabled                |
| NF-07 | Testability     | ≥ 80% unit test coverage; all agents testable with mocked LLM      |
| NF-08 | Extensibility   | New parser added in < 2 hours by implementing `BaseParser`          |
| NF-09 | Auditability    | Every pipeline run traceable via `run_id` in DB + audit.log         |
| NF-10 | Encoding        | DSX parser handles UTF-8, Latin-1, CP1252, UTF-16 BOM              |

---

## 8. Source System Coverage

### Lakebridge Analyzer Alignment

The complexity scoring methodology is aligned with the
[Lakebridge Analyzer complexity scoring](https://databrickslabs.github.io/lakebridge/docs/assessment/analyzer/complexity_scoring/)
documentation.  DataStage-specific thresholds:

| Condition                                           | Tier Upgrade   |
|-----------------------------------------------------|----------------|
| Expressions with 5+ function calls: 2–4             | → Medium       |
| Number of sources > 1                               | → Medium       |
| Joins ≥ 1 OR lookups 4–6                            | → Medium       |
| Three Medium conditions met                         | → Complex      |
| Job components ≥ 20 OR CDC/SCD stages               | → Complex      |
| Three Complex conditions OR components ≥ 50         | → Very Complex |
| Lookups > 15 OR streaming connectors                | → Very Complex |

---

## 9. Migration Intelligence Output

### Excel Workbook Sheets

| Sheet | Content |
|---|---|
| **Pattern Inventory** | All patterns, colour-coded by complexity + priority |
| **Complexity by Job** | Job-level tier, score, confidence, rationale |
| **Tier Distribution** | Simple/Medium/Complex/Very Complex counts + effort days |
| **PySpark Skeletons** | One code sketch per pattern |
| **Migration Pipeline** | Patterns sorted by priority × complexity |

### Rationalization Workbook Sheets

| Sheet | Content |
|---|---|
| **Rationalization Findings** | All jobs with TIME decision, confidence, wave |
| **Duplicate Groups** | Detected duplicate clusters with similarity scores |
| **Portfolio Summary** | Counts by decision + total saving estimate |
| **Migration Waves** | Jobs grouped into 4 waves for sequencing |

---

## 10. Rationalization Requirements

### RR-01: Duplicate Detection Accuracy

The system **shall** use two complementary mechanisms:
- **Exact duplicates**: SHA-256 hash of normalised stage-type sequence + source/target tables
- **Near-duplicates**: weighted Jaccard similarity ≥ 0.80 threshold

### RR-02: Obsolescence Signal Types

The system **shall** detect six signal types:

| Signal Type     | Detection Rule                                                 |
|-----------------|----------------------------------------------------------------|
| `no_downstream` | Target tables never appear as source in any other job          |
| `pass_through`  | Zero transformation stages — all stages are connector types    |
| `shadowed`      | Non-primary member of a duplicate group                        |
| `empty`         | < 2 stages, no SQL, no expressions                             |
| `naming_pattern`| Job name matches `_OLD`, `_BAK`, `_DEP`, `_TEST`, `_COPY`, `_V1` |
| `superseded`    | Lower version when a higher-versioned sibling exists           |

### RR-03: Decision Priority

When multiple signals conflict, the system **shall** apply this priority order:
1. **ELIMINATE** — if any signal with confidence ≥ 80%: `empty`, `pass_through`,
   `naming_pattern`, `superseded`
2. **CONSOLIDATE** — if job is non-primary member of a duplicate group
3. **DEPRECATE** — if `no_downstream` signal + at least one other signal
4. **MIGRATE** — default when no other rules fire

### RR-04: Migration Wave Assignment

| Wave | Jobs |
|------|------|
| Wave 1 | MIGRATE + Simple tier + no upstream dependencies → first |
| Wave 2 | MIGRATE + Medium or Complex tier |
| Wave 3 | MIGRATE + Very Complex or many upstream dependencies |
| Wave 4 | ELIMINATE + DEPRECATE candidates → decommission |

---

## 11. Persistence and Reporting Requirements

### PR-01: Database Path Configuration

`DB_PATH` environment variable configures the SQLite file location.
Default: `logs/etl_platform.db` (consistent with architecture document reference
to `backend/logs/etl_platform.db`).

### PR-02: Schema Migrations

The `rationalization_findings` table is created on-demand (DDL-on-demand pattern)
so existing databases are not broken when upgrading from earlier versions.

### PR-03: Run Isolation

Each pipeline run **shall** be addressable by `run_id` independently.
Data from different runs **shall not** be mixed in any report query.

### PR-04: Historical Reports

The `report` CLI subcommand **shall** produce identical output for the same `run_id`
regardless of when it is called, as long as the database has not been purged.

---

## 12. Observability Requirements

### OR-01: Log Retention

Log files are append-only.  No automatic rotation is applied in v1.0.
Operators **shall** manage log rotation via `make clean-output` or OS log rotation.

### OR-02: LLM Call Audit

Every LLM API call **shall** be logged to `llm_calls.log` with:
- Provider and model name
- Input and output token counts
- Wall-clock latency in milliseconds
- SHA-256 hash of the prompt (no raw prompt stored by default)
- Agent name and job ID for attribution

### OR-03: Metrics Aggregation

The `python cli.py metrics` subcommand **shall** aggregate:
- Total runs and patterns
- Agent p50/p95 duration per agent type
- Total LLM token consumption and estimated cost (baseline: GPT-4o pricing)

---

## 13. Known Issues — Resolved

| Issue | Root Cause | Resolution | Version |
|---|---|---|---|
| ET parse failed for `*.dsx` (line 1, col 0) | DSX is NOT XML — proprietary text format | Complete rewrite of DataStage parser with format detection | 2.0 |
| SQLite database never created or written | `AnalysisRepository` orphaned — never instantiated | Wired into `Orchestrator.__init__()`; `_persist_to_db()` added | 2.0 |

---

## 14. Acceptance Criteria

| ID   | Criterion | Test |
|------|-----------|------|
| AC-01 | DSX files parse without ET error log | `test_dsx_text_does_not_call_elementtree` |
| AC-02 | DSX file produces correct stage count | `test_stage_count_asset_depreciation` |
| AC-03 | SQLite DB file created on first Orchestrator init | `test_db_file_created_when_orchestrator_inits` |
| AC-04 | Jobs written to DB after pipeline run | `test_upsert_job_creates_record` |
| AC-05 | Rationalization findings written to DB | `test_upsert_rationalization_writes_correct_count` |
| AC-06 | `report` CLI reads from DB correctly | `test_get_db_report_returns_all_sections` |
| AC-07 | Duplicate detection finds identical jobs | `test_exact_duplicate_forms_group` |
| AC-08 | Pass-through jobs get Eliminate decision | `test_pass_through_job_eliminated` |
| AC-09 | 263 unit tests pass, 0 warnings | `make test` |

---

## 15. Glossary

| Term | Definition |
|---|---|
| **DSX** | DataStage eXport — IBM DataStage's proprietary job export format (block-based text, NOT XML) |
| **XMI** | XML Metadata Interchange — DataStage 11.7+ XML export format (genuine XML) |
| **TIME Framework** | Gartner's Tolerate/Invest/Migrate/Eliminate application rationalization methodology |
| **Jaccard Similarity** | Set similarity metric: \|A∩B\| / \|A∪B\| — used for near-duplicate detection |
| **Fingerprint** | SHA-256 hash of normalised stage types + source/target tables — used for exact duplicate detection |
| **Pass-through** | ETL job containing only connector stages and zero transformation stages |
| **Migration Wave** | Grouping of jobs for sequenced migration (Wave 1 = simplest/earliest) |
| **LLM Context** | Pre-formatted structured text block built by parsers; sent to LLM instead of raw source to reduce tokens |
| **WAL Mode** | SQLite Write-Ahead Logging — enables concurrent readers + single writer without table locks |
| **NDJSON** | Newline-Delimited JSON — one JSON object per line; used for all five log streams |

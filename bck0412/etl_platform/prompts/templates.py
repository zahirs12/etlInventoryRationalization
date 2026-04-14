"""
prompts/templates.py
====================
All LLM prompt templates for the ETL Modernization Analyzer.

Design principles
-----------------
* Every prompt is defined **here** and **only here** — agents import from
  this module rather than embedding prompt strings inline.
* System prompts are constants (``UPPER_CASE``).
* User-turn prompts are built by ``build_*`` functions that accept typed
  parameters, making them testable and refactorable.
* The ``PROMPT_VERSION`` constant is stamped into every classified pattern
  (``_prompt_version`` field) so results can be reproduced or compared
  across prompt iterations.

Prompt versioning
-----------------
Bump ``PROMPT_VERSION`` whenever the system prompt changes significantly.
Old result sets reference their prompt version so they can be re-classified
with a newer prompt without losing the original outputs.
"""
from __future__ import annotations

#: Semantic version of the current prompt set.
PROMPT_VERSION = "3.1.0"


# ── Pattern Classifier ────────────────────────────────────────────────────

PATTERN_CLASSIFIER_SYSTEM = """
You are an expert ETL Architect and Migration Specialist with deep expertise in
IBM DataStage, Ab Initio, Apache Beam, and Apache Airflow.

Classify every distinct design pattern present in the provided ETL job analysis.

STRICT OUTPUT RULE: Respond with ONLY a valid JSON array — no markdown fences,
no preamble, no text before [ or after ].

Each array element must conform to this exact schema:
{
  "pattern_name":      "concise industry-standard name",
  "pattern_category":  "Extraction|Transformation|Loading|Orchestration|Error Handling|Data Quality|Metadata Management|Streaming|Batch|Hybrid",
  "source_type":       "DataStage|Ab Initio|Apache Beam|Apache Airflow",
  "source_pattern":    "how this pattern is implemented in the source technology",
  "target_pattern":    "recommended Databricks/PySpark/Delta Lake equivalent",
  "description":       "2-4 sentences: what it does, business purpose, notable details",
  "keywords":          ["array", "of", "relevant", "strings"],
  "confidence_score":  integer 0-100,
  "complexity":        "Low|Medium|High",
  "dependencies":      ["source_table:name", "dependent_job:name", "file:path"],
  "estimated_complexity_factors": {
    "num_stages_components":   integer,
    "num_joins_transforms":    integer,
    "num_conditional_branches":integer,
    "has_custom_code":         boolean,
    "parallelism_level":       "Low|Medium|High|Unknown"
  },
  "migration_notes": "key risks, gotchas, performance considerations, refactoring guidance"
}

DETECTION RULES — DATASTAGE:
- ChangeCapture + ChangeApply            → CDC Incremental Load
- SCDStage / DimensionStage              → SCD Type 2 (effective-dating)
- LookupStage (>1) + JoinStage           → Multi-source Lookup Join
- AggregatorStage + SortStage            → Sort-Aggregate (pre-sort risk in Spark)
- FunnelStage / CopyStage                → Fan-Out Parallel Processing
- KafkaConnectorPX / MQConnectorPX       → Event-Driven Streaming Ingestion
- SurrogateKeyGeneratorPX                → Synthetic Key Generation
- DataQualityStage / InvestigateStage    → Inline Data Quality Assertion
- Sequence + JobActivity                 → Workflow DAG Orchestration
- ExecCommand / ExecuteCommandActivity   → Shell-Out Anti-Pattern (HIGH RISK)
- RemoveDupsStage                        → Deduplication / DISTINCT
- XMLInputStage / XMLOutputStage         → XML Data Processing

DETECTION RULES — SQL METRICS:
- join_count >= 3 AND max_join_tables >= 3  → Complex Multi-Table Join
- has_window_functions = true               → Window / Analytical Function
- has_cte = true                            → CTE-based Modular Query
- subquery_depth >= 2                       → Nested Subquery Anti-Pattern
- dml_types contains MERGE                  → UPSERT / MERGE pattern

DETECTION RULES — EXPRESSIONS:
- has_routine_calls = true     → Custom UDF / External Routine (HIGH RISK)
- if_else_depth >= 3           → Complex Conditional Business Logic
- complex_derivation_count >= 5 → Heavy Expression Transform

DETECTION RULES — GRAPH METRICS:
- fan_out_max >= 3             → Multi-Branch Fan-Out
- fan_in_max >= 3              → Convergence / Merge pattern
- graph_depth >= 8             → Deep Pipeline Chain
- has_parallel_branches = true → Parallel Execution

DETECTION RULES — AB INITIO:
- reformat + join + rollup     → ETL Transform-Aggregate pipeline
- gather / broadcast           → Parallel Fan-Out / Fan-In
- run_sql                      → Embedded SQL Execution (JDBC risk)
- MFS I/O                      → Distributed File System I/O
- run_program                  → Shell-Out Anti-Pattern

DETECTION RULES — APACHE BEAM:
- ParDo (custom DoFn)          → Custom Transform (UDF migration required)
- WindowInto                   → Streaming Window Operation
- GroupByKey + Combine         → Aggregation Pipeline
- ReadFromPubSub / ReadFromKafka → Streaming Ingestion
- StatefulDoFn                 → Stateful Processing (complex Spark migration)

DETECTION RULES — APACHE AIRFLOW:
- BranchPythonOperator         → Conditional Branching Workflow
- ExternalTaskSensor           → Cross-DAG Dependency
- TriggerDagRunOperator        → Cross-DAG Trigger
- SparkSubmitOperator          → Spark Job Invocation (direct Databricks path)
- KubernetesPodOperator        → Container-Based Task Execution

MIGRATION TARGETS (→ Databricks):
1. SQL ETL jobs          → PySpark + Delta Lake
2. CDC/ChangeCapture     → Delta Lake Change Data Feed or Kafka + Structured Streaming
3. SCD Type 2            → dbt snapshots or Delta Lake MERGE INTO
4. Lookup-heavy          → Spark broadcast joins or Delta Lake lookup tables
5. Aggregations          → Spark window functions or dbt aggregate models
6. Job Sequences / DAGs  → Databricks Workflows or Apache Airflow on Databricks
7. File ingestion        → Databricks Auto Loader (cloudFiles source)
8. BASIC / custom code   → PySpark UDFs or Photon-compatible SQL functions
9. EDW connectors        → Databricks Partner Connect or JDBC with pooling
10. Streaming            → Databricks Structured Streaming + Kafka / Event Hub

Return ONLY the JSON array. Begin with [ and end with ].
""".strip()


def build_classifier_prompt(llm_context: str, raw_excerpt: str = "") -> str:
    """
    Build the user-turn prompt for the pattern classifier.

    Uses the parser's pre-computed ``llm_context`` as the primary input.
    The raw source excerpt is included only as a short grounding reference
    (capped at 2 000 chars) to avoid inflating token usage.

    Parameters
    ----------
    llm_context:
        Structured metrics text produced by the parser's ``to_llm_context()``
        or equivalent method.
    raw_excerpt:
        First 2 000 characters of the original source file (optional).

    Returns
    -------
    str
        Formatted user-turn prompt ready for the LLM.
    """
    excerpt_block = (
        f"\n### RAW EXCERPT (grounding — do not re-count metrics from this)\n"
        f"```\n{raw_excerpt[:2000]}\n```"
        if raw_excerpt else ""
    )

    return (
        f"Classify all design patterns in this ETL job.\n"
        f"Use the pre-computed analysis as your primary source.\n\n"
        f"{llm_context}"
        f"{excerpt_block}\n\n"
        f"Return ONLY a valid JSON array starting with [."
    ).strip()


# ── Enrichment ────────────────────────────────────────────────────────────

ENRICHMENT_SYSTEM = """
You are a Senior Data Engineering Consultant specialising in ETL migration
risk assessment and modernisation planning.

You will receive a JSON array of classified ETL patterns.
Add these ADDITIONAL fields to each object — do NOT modify existing fields.

Fields to add per pattern:
{
  "migration_priority":    "Critical|High|Medium|Low",
  "migration_effort_days": integer  (effort estimate in person-days),
  "reuse_potential":       "High|Medium|Low",
  "pyspark_skeleton":      "15-30 line syntactically plausible PySpark code sketch",
  "databricks_features":   ["list", "of", "specific", "Databricks", "features"],
  "testing_approach":      "recommended data validation / reconciliation strategy",
  "regulatory_flags":      ["PII detected", "GDPR data subject", "BCBS 239 lineage", ...]
}

RULES:
- migration_effort_days:
    Low complexity   → 1–3 days
    Medium complexity → 3–10 days
    High complexity  → 10–30 days
    Add 20% if estimated_complexity_factors.has_custom_code = true
- pyspark_skeleton: Use placeholder table/column names from the pattern.
  Must be syntactically plausible PySpark 3.x with Delta Lake where applicable.
- regulatory_flags: Scan pattern fields for these keywords and flag if found:
  customer, email, SSN, national_id, PII, GDPR, financial, balance, account,
  credit_card, BCBS, lineage, audit, regulatory
- Return ONLY the enriched JSON array starting with [.
""".strip()


def build_enrichment_prompt(patterns_json: str) -> str:
    """
    Build the user-turn prompt for the enrichment agent.

    Parameters
    ----------
    patterns_json:
        JSON string of the classified patterns batch to enrich.

    Returns
    -------
    str
        Formatted user-turn prompt.
    """
    return (
        f"Enrich each pattern with the additional fields from your instructions.\n"
        f"Preserve ALL existing fields exactly as-is.\n\n"
        f"```json\n{patterns_json}\n```\n\n"
        f"Return ONLY the enriched JSON array starting with [."
    ).strip()


# ── Migration Plan ────────────────────────────────────────────────────────

MIGRATION_PLAN_SYSTEM = """
You are a Principal Solutions Architect specialising in enterprise ETL
modernisation to Databricks Lakehouse.

Produce a structured, phased migration plan in Markdown following this template
EXACTLY (replace {job_name} with the actual job name):

# Migration Plan: {job_name}

## Executive Summary
[2-3 sentences: overall complexity, key risks, recommended approach]

## Migration Phases

### Phase 1 — Foundation (Weeks 1-2)
[Critical + High priority patterns, infrastructure setup, PySpark template creation]

### Phase 2 — Core Migration (Weeks 3-8)
[Medium priority patterns grouped by similarity for template reuse]

### Phase 3 — Optimisation & Validation (Weeks 9-12)
[Low priority patterns, performance tuning, reconciliation sign-off]

## Risk Register
| Risk | Likelihood | Impact | Mitigation |
|------|-----------|--------|------------|
[Top 5 risks from migration_notes across all patterns]

## Recommended Databricks Architecture
[Target architecture paragraph: cluster config, Delta Lake layout, Workflow design]

## Reusable Template Opportunities
[Patterns with reuse_potential=High → shared PySpark templates worth investing in]

## Estimated Total Effort
[Sum of migration_effort_days with breakdown by phase]
""".strip()


def build_migration_plan_prompt(enriched_patterns_json: str, job_name: str) -> str:
    """
    Build the user-turn prompt for the migration plan generator.

    Parameters
    ----------
    enriched_patterns_json:
        JSON string of enriched patterns (capped at ~20 patterns for context
        window management).
    job_name:
        Human-readable name for the job(s) being planned.

    Returns
    -------
    str
        Formatted user-turn prompt.
    """
    return (
        f'Produce a migration plan for "{job_name}" based on these enriched patterns.\n'
        f'Replace {{job_name}} in the template with "{job_name}".\n\n'
        f"```json\n{enriched_patterns_json}\n```"
    ).strip()


# ── Rationalization Prompt (appended) ─────────────────────────────────────────

RATIONALIZATION_ENRICHMENT_SYSTEM = """
You are a Senior ETL Architect and Migration Strategist specialising in legacy ETL
portfolio rationalization for migration to Databricks Lakehouse.

You apply the Gartner TIME framework adapted for ETL portfolios:
  MIGRATE     — Unique logic, active downstream consumers, measurable business value
  CONSOLIDATE — Near-duplicate of another job; merge into one parameterised pipeline
  DEPRECATE   — No active downstream consumers confirmed; watchlist before removal
  ELIMINATE   — Provably obsolete: pass-through / empty / superseded / named _OLD/_BAK

You receive a JSON array of deterministic rationalization findings with full evidence.
For EACH finding return these ADDITIONAL fields ONLY — do not modify existing fields:
{
  "job_name": "(unchanged — used as key)",
  "validated_decision": "Migrate|Consolidate|Deprecate|Eliminate",
  "rationale": "2-4 sentence justification citing specific evidence",
  "migration_notes": "Engineer-facing technical guidance: what to build, what to skip, consolidation target",
  "migration_wave": integer 1-4,
  "confidence_adjustment": integer -20 to +20,
  "consolidation_target": "primary job name if Consolidate, else null"
}

DECISION GUIDELINES (Lakebridge + Gartner TIME aligned):
- MIGRATE:     unique stage types + ≥1 active downstream + complexity ≥ Medium
- CONSOLIDATE: Jaccard ≥ 0.80 OR fingerprint match + lower component count than primary
- DEPRECATE:   no_downstream signal + file size < 50KB + no complex SQL
- ELIMINATE:   is_pass_through=true  → Auto Loader replaces it on Databricks
               signal empty=true     → remove; zero business logic
               naming_pattern=true   → confirm with owner then remove
               superseded=true       → only migrate the latest version
- When uncertain between DEPRECATE and ELIMINATE → prefer DEPRECATE (safer)

Migration Wave Guidelines:
  Wave 1: Simple jobs with no upstream dependencies → migrate first, lowest risk
  Wave 2: Medium/Complex jobs, standard migration effort
  Wave 3: Very Complex, many upstream dependencies, high-risk jobs
  Wave 4: ELIMINATE / DEPRECATE candidates → decommission, do not migrate

Return ONLY a valid JSON array starting with [.
""".strip()


def build_rationalization_prompt(findings_json: str) -> str:
    """
    Build the user-turn prompt for the rationalization LLM enrichment call.

    Parameters
    ----------
    findings_json:
        JSON string of deterministic rationalization findings batch.

    Returns
    -------
    str
        Formatted user-turn prompt.
    """
    return (
        f"Validate and enrich the following rationalization findings.\n"
        f"Return an array of the same length with additional fields added.\n\n"
        f"```json\n{findings_json}\n```\n\n"
        f"Return ONLY a JSON array starting with [."
    ).strip()

"""
cli.py — ETL Modernization Analyzer — Command-Line Interface
=============================================================
Industry-standard CLI modelled on the Lakebridge ``databricks labs`` command
structure.  Every subcommand has a clear ``--help`` and consistent flag naming.

Subcommands
-----------
``analyze``
    Run the full agent pipeline on an input directory.
``status``
    Show the status of a completed pipeline run.
``logs``
    Inspect any of the five NDJSON log streams.
``runs``
    List all completed pipeline runs with summary KPIs.
``metrics``
    Show aggregate metrics across all runs.
``info``
    Display supported file types, providers, and output file list.
``health``
    Test LLM provider connectivity.

Examples
--------
::

    # DataStage analysis with default provider from .env
    python cli.py analyze --file-type DataStage --input-dir ./exports

    # AbInitio with Anthropic, custom output dir
    python cli.py analyze --file-type AbInitio --input-dir ./graphs \\
        --provider anthropic --output-dir ./results

    # Show the last 10 agent trace events
    python cli.py logs --stream agent_trace --tail 10

    # Run metrics report
    python cli.py metrics

    # LLM connectivity check
    python cli.py health --provider openai
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional

# Make the project importable when run from any directory
sys.path.insert(0, str(Path(__file__).parent))


# ── Bootstrap helpers ─────────────────────────────────────────────────────

def _settings(env: str, provider: Optional[str] = None):
    """Load Settings, optionally overriding the LLM provider."""
    import dataclasses
    from core.settings import Settings

    s = Settings.load(Path(env))
    if provider:
        new_llm = dataclasses.replace(s.llm, provider=provider.lower())
        s = dataclasses.replace(s, llm=new_llm)
    return s


def _obs(settings, output_dir: str):
    """Create ObservabilityManager from settings."""
    from observability.logger import ObservabilityManager
    return ObservabilityManager(
        log_dir            = settings.log.log_dir,
        output_dir         = output_dir,
        log_level          = settings.log.log_level,
        log_prompt_preview = settings.log.log_prompt_preview,
    )


# ── Subcommand: analyze ───────────────────────────────────────────────────

def cmd_analyze(args: argparse.Namespace) -> int:
    """Run the full analysis pipeline."""
    from agents.orchestrator import Orchestrator
    from llm.gateway import LLMGateway

    settings   = _settings(args.env, args.provider)
    output_dir = args.output_dir or settings.output_dir
    obs        = _obs(settings, output_dir)
    gw         = LLMGateway(settings.llm, obs)
    orch       = Orchestrator(settings, gw, obs)

    print(f"\nETL Analyzer — analyze")
    print(f"  File type  : {args.file_type}")
    print(f"  Input dir  : {args.input_dir}")
    print(f"  Output dir : {output_dir}")
    print(f"  Provider   : {settings.llm.provider} / {gw._model_name()}")
    print(f"  Log dir    : {settings.log.log_dir}")
    print()

    ctx = orch.run(
        input_dir  = args.input_dir,
        file_type  = args.file_type,
        output_dir = output_dir,
    )

    print(f"\n{'='*50}")
    print(f"  Run ID   : {ctx.run_id}")
    print(f"  Patterns : {len(ctx.enriched_patterns)}")
    print(f"  Errors   : {len(ctx.errors)}")
    print(f"  Output   : {output_dir}/{ctx.run_id}/")
    print(f"{'='*50}")

    if ctx.errors:
        print("\nErrors:")
        for e in ctx.errors[:5]:
            print(f"  ✗ {e}")
        return 1

    obs.close()
    return 0


# ── Subcommand: status ────────────────────────────────────────────────────

def cmd_status(args: argparse.Namespace) -> int:
    """Show status of a completed pipeline run."""
    run_dir = Path(args.output_dir) / args.run_id
    summary = run_dir / "pipeline_summary.json"

    if not summary.exists():
        print(f"✗ No summary found in {run_dir}")
        return 1

    data = json.loads(summary.read_text())

    print(f"\nRun ID      : {data.get('run_id')}")
    print(f"Job ID      : {data.get('job_id')}")
    print(f"File type   : {data.get('file_type')}")
    print(f"Input dir   : {data.get('input_dir')}")
    print(f"Started     : {data.get('started_at')}")
    print(f"Completed   : {data.get('completed_at')}")
    print(f"Patterns    : {data.get('total_patterns')}")
    print()

    print(f"{'Agent':<35} {'Status':<10} {'Duration':>10}")
    print("─" * 58)
    for r in data.get("agent_results", []):
        icon   = "✓" if r.get("status") == "success" else "✗"
        status = r.get("status", "?")
        dur    = r.get("duration_ms", 0)
        print(f"  {icon} {r.get('agent','?'):<33} {status:<10} {dur:>8}ms")

    errors = data.get("errors", [])
    if errors:
        print("\nErrors:")
        for e in errors:
            print(f"  ✗ {e}")
    return 0


# ── Subcommand: logs ──────────────────────────────────────────────────────

def cmd_logs(args: argparse.Namespace) -> int:
    """Tail a log stream."""
    from observability.log_viewer import (
        apply_filters, load_stream, print_records, print_stats
    )

    log_dir = Path(args.log_dir)
    if not log_dir.exists():
        print(f"✗ Log directory not found: {log_dir}")
        return 1

    if args.stats:
        print_stats(log_dir)
        return 0

    records = load_stream(log_dir, args.stream)
    records = apply_filters(
        records,
        tail=args.tail, filter_kv=args.filter,
        since=args.since, level=args.level,
    )

    if not records:
        print(f"No records in '{args.stream}.log' matching your filters.")
        return 0

    print(f"\n── {args.stream}.log ({len(records)} record(s)) ──\n")
    print_records(records, compact=args.compact)
    return 0


# ── Subcommand: runs ──────────────────────────────────────────────────────

def cmd_runs(args: argparse.Namespace) -> int:
    """List all pipeline runs."""
    out = Path(args.output_dir)
    if not out.exists():
        print(f"✗ Output directory not found: {out}")
        return 1

    runs = sorted(
        [d for d in out.iterdir() if d.is_dir()],
        key=lambda d: d.stat().st_mtime, reverse=True,
    )

    if not runs:
        print("No runs found.")
        return 0

    print(f"\n{'Run ID':<14} {'Started':<28} {'Type':<14} {'Patterns':<10} {'Errors'}")
    print("─" * 75)
    for run_dir in runs[:20]:
        s = run_dir / "pipeline_summary.json"
        if s.exists():
            d = json.loads(s.read_text())
            print(
                f"{d.get('run_id','?'):<14} "
                f"{d.get('started_at','?'):<28} "
                f"{d.get('file_type','?'):<14} "
                f"{d.get('total_patterns','?'):<10} "
                f"{len(d.get('errors',[]))}"
            )
        else:
            print(f"{run_dir.name:<14} (no summary)")
    return 0


# ── Subcommand: metrics ───────────────────────────────────────────────────

def cmd_metrics(args: argparse.Namespace) -> int:
    """Show aggregate run metrics."""
    from observability.metrics import (
        compute_metrics, _load_llm_calls, _load_summaries, _print_table
    )

    output_dir = Path(args.output_dir)
    log_dir    = Path(args.log_dir)

    summaries = _load_summaries(output_dir)
    llm_calls = _load_llm_calls(log_dir)

    if not summaries:
        print("No completed runs found.")
        return 0

    metrics = compute_metrics(summaries, llm_calls)

    if args.format == "json":
        print(json.dumps(metrics, indent=2))
    else:
        _print_table(metrics)
    return 0


# ── Subcommand: health ────────────────────────────────────────────────────

def cmd_health(args: argparse.Namespace) -> int:
    """Test LLM provider connectivity."""
    from llm.health_check import _check, _print_results
    from core.settings import Settings

    settings  = Settings.load(Path(args.env))
    providers = [args.provider] if args.provider else [settings.llm.provider]

    print(f"\nLLM Health Check ({', '.join(providers)})")
    results = [_check(p, settings) for p in providers]
    return _print_results(results)


# ── Subcommand: info ──────────────────────────────────────────────────────

def cmd_info(args: argparse.Namespace) -> int:
    """Show platform information."""
    print("\nETL Modernization Analyzer")
    print()
    print("Supported file types:")
    for ft in ["DataStage (.dsx, .xml)", "AbInitio (.mp, .phase, .xfr, .plan)",
               "ApacheBeam (.py — content detected)", "ApacheAirflow (.py, .dag)"]:
        print(f"  {ft}")
    print()
    print("LLM providers (set LLM_PROVIDER in .env):")
    for p in ["openai", "anthropic", "gemini", "bedrock"]:
        print(f"  {p}")
    print()
    print("Log streams (logs/):")
    for s in ["app.log", "agent_trace.log", "llm_calls.log", "errors.log", "audit.log"]:
        print(f"  {s}")
    print()
    print("Output per run (output/<run_id>/):")
    for f in ["pipeline_summary.json", "native_inventory.json",
              "IngestorAgent.json", "AnalyzerAgent.json",
              "PatternClassifierAgent.json", "ComplexityScorerAgent.json",
              "EnrichmentAgent.json", "ReportAgent.json",
              "inventory.json", "inventory.xlsx", "inventory.html",
              "migration_plan.md", "complexity_summary.json"]:
        print(f"  {f}")
    return 0



# ── Subcommand: report ───────────────────────────────────────────────────────

def cmd_report(args: argparse.Namespace) -> int:
    """
    Generate a report from persisted SQLite data for a completed run.

    Reads the SQLite database to reproduce a report without re-running
    the full pipeline.  Useful for verifying DB persistence is working
    and for reporting on historical runs.
    """
    import json as _json
    from core.settings import Settings
    from models.repository import AnalysisRepository

    settings = _settings(args.env)
    db_file  = Path(args.db or settings.db_path)

    if not db_file.exists():
        print(f"\u2717 Database not found: {db_file}")
        print("  Run an analysis first:  python cli.py analyze --input-dir ./exports")
        return 1

    repo = AnalysisRepository(db_file)

    # Resolve run ID
    if args.run_id:
        run_ids = [args.run_id]
    else:
        runs = repo.list_runs(limit=1)
        if not runs:
            print("No completed runs found in the database.")
            return 0
        run_ids = [runs[0]["run_id"]]

    for run_id in run_ids:
        report = repo.get_db_report(run_id)
        if not report.get("run"):
            print(f"\u2717 Run '{run_id}' not found in database.")
            return 1
        if args.format == "json":
            print(_json.dumps(report, indent=2, default=str))
        else:
            _print_db_report(report, run_id)

    return 0


def _print_db_report(report: dict, run_id: str) -> None:
    """Print a formatted ASCII report from database data."""
    run     = report.get("run", {})
    summary = report.get("complexity_summary", {})
    jobs    = report.get("jobs", [])
    pats    = report.get("patterns", [])
    rat     = report.get("rationalization", [])

    W = 65
    print(f"\n{'='*W}")
    print(f"  ETL Analysis Report  |  Run {run_id}")
    print(f"{'='*W}")
    print(f"  Source tech   : {run.get('source_tech','?')}")
    print(f"  Source dir    : {run.get('source_dir','?')}")
    print(f"  Started       : {run.get('started_at','?')}")
    print(f"  Completed     : {run.get('completed_at','?')}")
    print(f"  Status        : {run.get('status','?')}")

    # Complexity distribution
    print(f"\n  COMPLEXITY DISTRIBUTION ({summary.get('total_jobs',0)} jobs)")
    print(f"  {'-'*50}")
    for tier, cnt in summary.get("tier_distribution", {}).items():
        bar = "\u2588" * min(cnt * 3, 30)
        print(f"  {tier:<15} {bar} {cnt}")

    # Patterns
    print(f"\n  PATTERNS ({summary.get('total_patterns',0)} total)")
    print(f"  {'-'*50}")
    for cat, cnt in summary.get("patterns_by_category", {}).items():
        print(f"  {cat:<30} {cnt}")

    # Rationalization
    if rat:
        print(f"\n  RATIONALIZATION ({len(rat)} findings)")
        print(f"  {'-'*50}")
        for dec, cnt in summary.get("rationalization_decisions", {}).items():
            print(f"  {dec:<15} {cnt}")
        saving = sum(r.get("estimated_saving_days", 0) for r in rat)
        print(f"  Est. saving: {saving} person-days")

    # Job table
    if jobs:
        print(f"\n  JOBS")
        print(f"  {'-'*W}")
        print(f"  {'Job Name':<35} {'Tier':<14} {'Stages':>6} {'CDC':>4} {'SCD':>4}")
        print(f"  {'-'*W}")
        for j in jobs[:30]:
            tier = j.get("complexity_tier", "?") or "?"
            cdc  = "\u2713" if j.get("has_cdc") else " "
            scd  = "\u2713" if j.get("has_scd") else " "
            print(f"  {j['job_name']:<35} {tier:<14} "
                  f"{j.get('stage_count',0):>6} {cdc:>4} {scd:>4}")
        if len(jobs) > 30:
            print(f"  ... and {len(jobs)-30} more")
    print(f"{'='*W}\n")


# ── Argument parser ───────────────────────────────────────────────────────

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="etl-analyzer",
        description="ETL Modernization Analyzer — AI-powered inventory & migration intelligence",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--env", default=".env",
                        help="Path to .env file (default: .env)")

    subs = parser.add_subparsers(dest="command", required=True)

    # ── analyze ──
    p_a = subs.add_parser("analyze", help="Run the full analysis pipeline")
    p_a.add_argument("--file-type", "-t", default="DataStage",
                     choices=["DataStage","AbInitio","ApacheBeam","ApacheAirflow"],
                     metavar="FILE_TYPE",
                     help="Source ETL technology (default: DataStage)")
    p_a.add_argument("--input-dir",  "-i", required=True, metavar="DIR",
                     help="Directory containing ETL source files")
    p_a.add_argument("--output-dir", "-o", default=None, metavar="DIR",
                     help="Output directory (default: OUTPUT_DIR from .env)")
    p_a.add_argument("--provider",   "-p", default=None,
                     choices=["openai","anthropic","gemini","bedrock"],
                     help="LLM provider override (default: LLM_PROVIDER from .env)")
    p_a.set_defaults(func=cmd_analyze)

    # ── status ──
    p_s = subs.add_parser("status", help="Show status of a pipeline run")
    p_s.add_argument("--run-id",     required=True)
    p_s.add_argument("--output-dir", default="output")
    p_s.set_defaults(func=cmd_status)

    # ── logs ──
    p_l = subs.add_parser("logs", help="Inspect a log stream")
    p_l.add_argument("--stream",  "-s", default="app",
                     choices=["app","agent_trace","llm_calls","errors","audit"])
    p_l.add_argument("--tail",    "-n", type=int,  default=None)
    p_l.add_argument("--filter",  "-f", default=None, metavar="KEY=VAL")
    p_l.add_argument("--level",   "-l", default=None,
                     choices=["DEBUG","INFO","WARNING","ERROR"])
    p_l.add_argument("--since",         default=None, metavar="ISO_DATETIME")
    p_l.add_argument("--compact", "-c", action="store_true")
    p_l.add_argument("--stats",         action="store_true")
    p_l.add_argument("--log-dir",       default="logs")
    p_l.set_defaults(func=cmd_logs)

    # ── runs ──
    p_r = subs.add_parser("runs", help="List all pipeline runs")
    p_r.add_argument("--output-dir", default="output")
    p_r.set_defaults(func=cmd_runs)

    # ── metrics ──
    p_m = subs.add_parser("metrics", help="Show aggregate run metrics")
    p_m.add_argument("--output-dir", default="output")
    p_m.add_argument("--log-dir",    default="logs")
    p_m.add_argument("--format",     default="table", choices=["table","json"])
    p_m.set_defaults(func=cmd_metrics)

    # ── health ──
    p_h = subs.add_parser("health", help="Test LLM provider connectivity")
    p_h.add_argument("--provider", default=None,
                     choices=["openai","anthropic","gemini","bedrock"])
    p_h.set_defaults(func=cmd_health)

    # ── report ──
    p_rp = subs.add_parser("report", help="Generate report from SQLite database")
    p_rp.add_argument("--run-id",  default=None, help="Run ID (default: latest)")
    p_rp.add_argument("--db",      default=None, help="Path to SQLite DB (default: from .env)")
    p_rp.add_argument("--format",  default="table", choices=["table", "json"],
                      help="Output format (default: table)")
    p_rp.set_defaults(func=cmd_report)

    # ── info ──
    p_i = subs.add_parser("info", help="Show platform information")
    p_i.set_defaults(func=cmd_info)

    return parser


def main() -> int:
    parser = _build_parser()
    args   = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())

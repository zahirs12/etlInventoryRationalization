"""
observability/metrics.py
========================
Pipeline run metrics collector.

Reads completed ``pipeline_summary.json`` files from the output directory
and computes aggregate KPIs across all runs:

* Total jobs analysed
* Total patterns classified
* Pattern distribution by tier and category
* LLM token usage and cost estimates
* Agent duration breakdown (p50 / p95 per agent)

Usage
-----
::

    python -m observability.metrics --output-dir output
    python -m observability.metrics --output-dir output --run-id abc12345
    python -m observability.metrics --output-dir output --format json
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path


def _load_summaries(output_dir: Path, run_id: str | None = None) -> list[dict]:
    """
    Load pipeline summary JSON files from *output_dir*.

    Parameters
    ----------
    output_dir:
        Root output directory containing ``<run_id>/pipeline_summary.json``.
    run_id:
        If set, load only that specific run.

    Returns
    -------
    list[dict]
        Parsed pipeline summary dictionaries.
    """
    summaries = []
    if run_id:
        path = output_dir / run_id / "pipeline_summary.json"
        if path.exists():
            summaries.append(json.loads(path.read_text()))
    else:
        for run_dir in sorted(output_dir.iterdir()):
            s = run_dir / "pipeline_summary.json"
            if s.exists():
                try:
                    summaries.append(json.loads(s.read_text()))
                except json.JSONDecodeError:
                    pass
    return summaries


def _load_llm_calls(log_dir: Path) -> list[dict]:
    """Load all records from ``llm_calls.log``."""
    path = log_dir / "llm_calls.log"
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            records.append(json.loads(line.strip()))
        except json.JSONDecodeError:
            pass
    return records


def compute_metrics(summaries: list[dict], llm_calls: list[dict]) -> dict:
    """
    Compute aggregate KPIs from pipeline summaries and LLM call records.

    Parameters
    ----------
    summaries:
        List of pipeline summary dicts.
    llm_calls:
        List of LLM call records from ``llm_calls.log``.

    Returns
    -------
    dict
        Flat KPI dictionary suitable for JSON output or tabular printing.
    """
    total_runs        = len(summaries)
    total_patterns    = sum(s.get("total_patterns", 0) for s in summaries)
    total_errors      = sum(len(s.get("errors", [])) for s in summaries)

    # Agent duration breakdown (ms per agent across all runs)
    agent_durations: dict[str, list[int]] = defaultdict(list)
    for s in summaries:
        for r in s.get("agent_results", []):
            agent_durations[r.get("agent", "unknown")].append(r.get("duration_ms", 0))

    agent_stats = {}
    for agent, durations in agent_durations.items():
        if durations:
            agent_stats[agent] = {
                "count":  len(durations),
                "mean_ms": int(statistics.mean(durations)),
                "p50_ms":  int(statistics.median(durations)),
                "p95_ms":  int(
                    sorted(durations)[int(len(durations) * 0.95)] if len(durations) > 1
                    else durations[-1]
                ),
                "max_ms":  max(durations),
            }

    # LLM usage
    total_input_tokens  = sum(c.get("input_tokens",  0) for c in llm_calls)
    total_output_tokens = sum(c.get("output_tokens", 0) for c in llm_calls)
    total_llm_calls     = len(llm_calls)
    failed_calls        = sum(1 for c in llm_calls if not c.get("success", True))
    providers           = Counter(c.get("provider", "unknown") for c in llm_calls)

    # Rough cost estimate (OpenAI GPT-4o pricing as baseline)
    est_cost_usd = (total_input_tokens / 1_000_000 * 2.50) + \
                   (total_output_tokens / 1_000_000 * 10.00)

    return {
        "total_runs":          total_runs,
        "total_patterns":      total_patterns,
        "total_errors":        total_errors,
        "agent_stats":         agent_stats,
        "llm": {
            "total_calls":         total_llm_calls,
            "failed_calls":        failed_calls,
            "total_input_tokens":  total_input_tokens,
            "total_output_tokens": total_output_tokens,
            "providers":           dict(providers),
            "est_cost_usd":        round(est_cost_usd, 4),
        },
    }


def _print_table(metrics: dict) -> None:
    """Print metrics as a formatted ASCII table."""
    print("\n╔══════════════════════════════════════════════════╗")
    print("║      ETL Analyzer — Pipeline Run Metrics         ║")
    print("╠══════════════════════════════════════════════════╣")
    print(f"║  Total runs      : {metrics['total_runs']:<29}║")
    print(f"║  Total patterns  : {metrics['total_patterns']:<29}║")
    print(f"║  Total errors    : {metrics['total_errors']:<29}║")
    print("╠══════════════════════════════════════════════════╣")
    print("║  LLM Usage                                       ║")
    llm = metrics["llm"]
    print(f"║    Calls         : {llm['total_calls']:<29}║")
    print(f"║    Failed        : {llm['failed_calls']:<29}║")
    print(f"║    Input tokens  : {llm['total_input_tokens']:>29,}  ║"
          .replace("  ║", "║"))
    print(f"║    Output tokens : {llm['total_output_tokens']:>29,}  ║"
          .replace("  ║", "║"))
    print(f"║    Est. cost     : ${llm['est_cost_usd']:<28.4f}║")
    print("╠══════════════════════════════════════════════════╣")
    print("║  Agent Durations (mean / p50 / p95 ms)           ║")
    for agent, s in metrics["agent_stats"].items():
        name = agent[:20]
        print(f"║  {name:<22}: {s['mean_ms']:>5} / {s['p50_ms']:>5} / {s['p95_ms']:>5}   ║")
    print("╚══════════════════════════════════════════════════╝\n")


def main() -> int:
    """Entry point for ``python -m observability.metrics``."""
    parser = argparse.ArgumentParser(description="ETL Analyzer — Run Metrics")
    parser.add_argument("--output-dir", default="output")
    parser.add_argument("--log-dir",    default="logs")
    parser.add_argument("--run-id",     default=None)
    parser.add_argument("--format",     default="table",
                        choices=["table", "json"])
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    log_dir    = Path(args.log_dir)

    if not output_dir.exists():
        print(f"✗ Output directory not found: {output_dir}", file=sys.stderr)
        return 1

    summaries = _load_summaries(output_dir, args.run_id)
    llm_calls = _load_llm_calls(log_dir)

    if not summaries:
        print("No completed pipeline runs found.")
        return 0

    metrics = compute_metrics(summaries, llm_calls)

    if args.format == "json":
        print(json.dumps(metrics, indent=2))
    else:
        _print_table(metrics)

    return 0


if __name__ == "__main__":
    sys.exit(main())

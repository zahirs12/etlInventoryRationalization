"""
observability/log_viewer.py
===========================
CLI utility for inspecting the five NDJSON log streams.

Each log file contains one JSON object per line (NDJSON format), making it
trivially parseable by ``jq``, Python, or any log aggregator.

Usage
-----
::

    # View last 20 records from agent_trace.log
    python -m observability.log_viewer --stream agent_trace --tail 20

    # Filter llm_calls.log by agent name
    python -m observability.log_viewer --stream llm_calls \\
        --filter "agent_name=PatternClassifierAgent"

    # Show only ERROR-level records from app.log
    python -m observability.log_viewer --stream app --level ERROR

    # Summary statistics for all five streams
    python -m observability.log_viewer --stats

    # Export errors.log as CSV
    python -m observability.log_viewer --stream errors --export --format csv
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

#: All five log stream names.
STREAMS = ("app", "agent_trace", "llm_calls", "errors", "audit")

#: ANSI colour codes for terminal output.
_COLOURS = {
    "ERROR":   "\033[91m",
    "WARNING": "\033[93m",
    "INFO":    "\033[92m",
    "DEBUG":   "\033[94m",
    "RESET":   "\033[0m",
}


def _colour(text: str, level: str) -> str:
    """Wrap *text* in ANSI colour codes for *level* (TTY only)."""
    if not sys.stdout.isatty():
        return text
    return f"{_COLOURS.get(level.upper(), '')}{text}{_COLOURS['RESET']}"


# ── Data loading ──────────────────────────────────────────────────────────

def load_stream(log_dir: Path, stream: str) -> list[dict]:
    """
    Load all records from *stream*.log in *log_dir*.

    Parameters
    ----------
    log_dir:
        Directory containing the ``.log`` files.
    stream:
        One of ``app``, ``agent_trace``, ``llm_calls``, ``errors``, ``audit``.

    Returns
    -------
    list[dict]
        Parsed records; malformed lines are wrapped as ``{"raw": line}``.
    """
    path = log_dir / f"{stream}.log"
    if not path.exists():
        return []

    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            records.append({"raw": line, "timestamp": ""})
    return records


def apply_filters(
    records:    list[dict],
    tail:       Optional[int] = None,
    filter_kv:  Optional[str] = None,
    since:      Optional[str] = None,
    level:      Optional[str] = None,
) -> list[dict]:
    """
    Apply optional filters to *records* and return the filtered list.

    Parameters
    ----------
    records:
        Input records list.
    tail:
        If set, return only the last *tail* records after other filters.
    filter_kv:
        ``"key=value"`` string — keep only records where ``r[key] == value``.
    since:
        ISO-8601 datetime string — keep only records with timestamp >= since.
    level:
        Log level string — keep only records with matching ``level`` field.

    Returns
    -------
    list[dict]
        Filtered records.
    """
    if level:
        records = [r for r in records if r.get("level", "").upper() == level.upper()]

    if filter_kv and "=" in filter_kv:
        k, _, v = filter_kv.partition("=")
        records = [r for r in records if str(r.get(k.strip(), "")) == v.strip()]

    if since:
        try:
            since_iso = datetime.fromisoformat(since).isoformat()
            records = [r for r in records if r.get("timestamp", "") >= since_iso]
        except ValueError:
            pass   # ignore invalid --since values

    if tail:
        records = records[-tail:]

    return records


# ── Output formatters ─────────────────────────────────────────────────────

def print_records(records: list[dict], compact: bool = False) -> None:
    """
    Print *records* to stdout.

    Parameters
    ----------
    records:
        Records to display.
    compact:
        When ``True``, one line per record; when ``False``, pretty JSON.
    """
    for r in records:
        if compact:
            ts    = r.get("timestamp", "")[:23]
            level = r.get("level", "INFO")
            msg   = r.get("message", r.get("event", json.dumps(r)[:120]))
            agent = r.get("agent", "")
            afmt  = f" [{agent}]" if agent else ""
            print(f"{ts} {_colour(f'{level:<7}', level)}{afmt} {msg}")
        else:
            print(json.dumps(r, indent=2, default=str))
            print()


def print_stats(log_dir: Path) -> None:
    """
    Print a summary table of all five log streams.

    Shows line count, file size, and timestamp of the most recent record.

    Parameters
    ----------
    log_dir:
        Directory containing the ``.log`` files.
    """
    print(f"\n{'─'*60}")
    print(f"{'Stream':<16} {'Lines':>8} {'Size':>8} {'Last Record':<28}")
    print(f"{'─'*60}")

    for stream in STREAMS:
        path = log_dir / f"{stream}.log"
        if not path.exists():
            print(f"{stream:<16} {'—':>8} {'—':>8} {'(not created)':<28}")
            continue

        size_kb  = path.stat().st_size // 1024
        lines    = sum(1 for _ in open(path, encoding="utf-8") if _.strip())
        last_ts  = ""
        try:
            last_line = path.read_text(encoding="utf-8").rstrip().split("\n")[-1]
            last_ts   = json.loads(last_line).get("timestamp", "")[:23]
        except Exception:
            pass

        print(f"{stream:<16} {lines:>8,} {f'{size_kb}KB':>8} {last_ts:<28}")

    print(f"{'─'*60}\n")


def export_csv(records: list[dict]) -> None:
    """
    Export *records* as CSV to stdout.

    Parameters
    ----------
    records:
        Records to export.  Column order is derived from the union of all keys.
    """
    if not records:
        print("No records to export.")
        return

    # Collect all keys preserving insertion order
    all_keys: list[str] = []
    seen: set[str] = set()
    for r in records:
        for k in r:
            if k not in seen:
                all_keys.append(k)
                seen.add(k)

    writer = csv.DictWriter(sys.stdout, fieldnames=all_keys, extrasaction="ignore")
    writer.writeheader()
    for r in records:
        writer.writerow(r)


# ── CLI ───────────────────────────────────────────────────────────────────

def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="etl-logs",
        description="ETL Analyzer — Structured Log Viewer",
    )
    p.add_argument("--log-dir", default="logs",
                   help="Log directory (default: logs)")
    p.add_argument("--stream", "-s", choices=list(STREAMS), default="app",
                   help="Log stream to view (default: app)")
    p.add_argument("--tail",   "-n", type=int, default=None,
                   help="Show last N records")
    p.add_argument("--filter", "-f", default=None, metavar="KEY=VAL",
                   help="Filter by key=value, e.g. job_id=abc123")
    p.add_argument("--level",  "-l", default=None,
                   choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                   help="Filter by log level")
    p.add_argument("--since",        default=None, metavar="ISO_DATETIME",
                   help="Show records after this ISO-8601 datetime")
    p.add_argument("--compact", "-c", action="store_true",
                   help="One-line compact output per record")
    p.add_argument("--stats",        action="store_true",
                   help="Show summary statistics for all streams")
    p.add_argument("--export",       action="store_true",
                   help="Export records as CSV to stdout")
    return p


def main() -> int:
    """Entry point for ``python -m observability.log_viewer``."""
    args    = _build_parser().parse_args()
    log_dir = Path(args.log_dir)

    if not log_dir.exists():
        print(f"✗ Log directory not found: {log_dir}", file=sys.stderr)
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

    if args.export:
        export_csv(records)
    else:
        print(f"\n── {args.stream}.log ({len(records)} record(s)) ──\n")
        print_records(records, compact=args.compact)

    return 0


if __name__ == "__main__":
    sys.exit(main())

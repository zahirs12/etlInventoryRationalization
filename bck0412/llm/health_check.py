"""
llm/health_check.py
====================
Provider connectivity health check.

Run before a long batch to confirm API keys are valid and the selected
model is reachable. Exits with code 0 if all checks pass, 1 otherwise.

Usage
-----
::

    # Check the provider configured in .env
    python -m llm.health_check

    # Check a specific provider
    python -m llm.health_check --provider anthropic

    # Check all providers (useful in CI)
    python -m llm.health_check --all
"""
from __future__ import annotations

import argparse
import dataclasses
import sys
import time
from pathlib import Path

# Ensure project root is importable when run as __main__
sys.path.insert(0, str(Path(__file__).parent.parent))


def _check(provider: str, settings) -> dict:
    """
    Ping *provider* with a minimal completion and return a result dict.

    Parameters
    ----------
    provider:
        Provider key: ``openai`` | ``anthropic`` | ``gemini`` | ``bedrock``.
    settings:
        Platform settings object.

    Returns
    -------
    dict
        Keys: ``provider``, ``model``, ``status``, ``latency_ms``,
        ``response``, ``error``.
    """
    from llm.gateway import LLMGateway

    # Override provider in settings for this check
    patched_llm = dataclasses.replace(settings.llm, provider=provider)
    patched     = dataclasses.replace(settings, llm=patched_llm)
    gw          = LLMGateway(patched.llm, obs=None)

    result = {
        "provider":   provider,
        "model":      gw._model_name(),
        "status":     "unknown",
        "latency_ms": 0,
        "response":   "",
        "error":      "",
    }

    t0 = time.monotonic()
    try:
        resp = gw.complete(
            system="You are a health-check assistant. Reply with exactly: OK",
            user="Reply with exactly: OK",
        )
        result["latency_ms"] = int((time.monotonic() - t0) * 1000)
        result["status"]     = "healthy" if "ok" in resp.text.lower() else "degraded"
        result["response"]   = resp.text.strip()[:80]
    except Exception as exc:
        result["latency_ms"] = int((time.monotonic() - t0) * 1000)
        result["status"]     = "unhealthy"
        result["error"]      = str(exc)

    return result


def _print_results(results: list[dict]) -> int:
    """Print a formatted result table and return exit code."""
    print()
    print(f"{'Provider':<12} {'Model':<38} {'Status':<10} {'Latency':>8}")
    print("─" * 72)

    all_healthy = True
    for r in results:
        icon = "✓" if r["status"] == "healthy" else "✗"
        print(
            f"{icon} {r['provider']:<10} {r['model']:<38} "
            f"{r['status']:<10} {r['latency_ms']:>6}ms"
        )
        if r.get("error"):
            print(f"  └─ Error: {r['error']}")
        if r["status"] != "healthy":
            all_healthy = False

    print("─" * 72)
    return 0 if all_healthy else 1


def main() -> int:
    """Entry point for ``python -m llm.health_check``."""
    from core.settings import Settings

    parser = argparse.ArgumentParser(description="LLM Provider Health Check")
    parser.add_argument("--env",      default=".env",   help="Path to .env file")
    parser.add_argument("--provider", default=None,
                        choices=["openai", "anthropic", "gemini", "bedrock"])
    parser.add_argument("--all",      action="store_true",
                        help="Check all four providers")
    args = parser.parse_args()

    settings = Settings.load(Path(args.env))

    if args.all:
        providers = ["openai", "anthropic", "gemini", "bedrock"]
    elif args.provider:
        providers = [args.provider]
    else:
        providers = [settings.llm.provider]

    print(f"ETL Analyzer — LLM Health Check  ({', '.join(providers)})")

    results = [_check(p, settings) for p in providers]
    return _print_results(results)


if __name__ == "__main__":
    sys.exit(main())

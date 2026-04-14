#!/usr/bin/env bash
# =============================================================================
# scripts/health_check.sh
# =============================================================================
# Pre-flight health checks for the ETL Modernization Analyzer platform.
# Verifies Python version, required packages, .env configuration, and
# LLM provider connectivity before a production run.
#
# Usage:
#   ./scripts/health_check.sh
#   ./scripts/health_check.sh --provider anthropic
#   ./scripts/health_check.sh --all-providers
# =============================================================================

set -euo pipefail

PYTHON="${PYTHON:-python}"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE=".env"
PROVIDER=""
ALL_PROVIDERS=false
FAILED=0

GREEN='\033[0;32m'; RED='\033[0;31m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; NC='\033[0m'; BOLD='\033[1m'

pass()  { echo -e "  ${GREEN}✓${NC} $*"; }
fail()  { echo -e "  ${RED}✗${NC} $*"; FAILED=$(( FAILED + 1 )); }
warn()  { echo -e "  ${YELLOW}⚠${NC} $*"; }
section() { echo -e "\n${BOLD}${CYAN}$*${NC}"; }

# ── Args ──────────────────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --provider)      PROVIDER="${2:?}"; shift 2;;
    --all-providers) ALL_PROVIDERS=true; shift;;
    --env)           ENV_FILE="${2:?}"; shift 2;;
    *) echo "Unknown: $1"; exit 1;;
  esac
done

cd "$PROJECT_ROOT"

echo ""
echo -e "${BOLD}════════════════════════════════════════════════${NC}"
echo -e "${BOLD}  ETL Analyzer — Pre-flight Health Check${NC}"
echo -e "${BOLD}════════════════════════════════════════════════${NC}"

# ── 1. Python version ─────────────────────────────────────────────────────────
section "1. Python Environment"
PY_VER=$("$PYTHON" --version 2>&1 | awk '{print $2}')
PY_MAJOR=$(echo "$PY_VER" | cut -d. -f1)
PY_MINOR=$(echo "$PY_VER" | cut -d. -f2)
if [[ "$PY_MAJOR" -ge 3 && "$PY_MINOR" -ge 10 ]]; then
  pass "Python $PY_VER (>= 3.10 required)"
else
  fail "Python $PY_VER — requires >= 3.10"
fi

# ── 2. Required packages ──────────────────────────────────────────────────────
section "2. Package Dependencies"
REQUIRED_PACKAGES=("anthropic" "openai" "openpyxl")
for pkg in "${REQUIRED_PACKAGES[@]}"; do
  if "$PYTHON" -c "import $pkg" 2>/dev/null; then
    VER=$("$PYTHON" -c "import $pkg; print(getattr($pkg,'__version__','?'))" 2>/dev/null)
    pass "$pkg $VER"
  else
    fail "$pkg — not installed. Run: pip install -r requirements.txt"
  fi
done

# Optional packages
OPTIONAL_PACKAGES=("boto3:bedrock" "google.generativeai:gemini" "pytest:testing")
for entry in "${OPTIONAL_PACKAGES[@]}"; do
  pkg="${entry%%:*}"; label="${entry##*:}"
  if "$PYTHON" -c "import $pkg" 2>/dev/null; then
    pass "$pkg (${label})"
  else
    warn "$pkg not installed — ${label} support disabled"
  fi
done

# ── 3. Project structure ──────────────────────────────────────────────────────
section "3. Project Structure"
REQUIRED_MODULES=(
  "core.settings" "core.models"
  "agents.orchestrator" "agents.ingestor_agent"
  "parsers.base_parser" "parsers.datastage_parser"
  "parsers.abinitio_parser" "parsers.beam_parser" "parsers.airflow_parser"
  "llm.gateway" "observability.logger" "prompts.templates"
  "models.complexity"
)
for mod in "${REQUIRED_MODULES[@]}"; do
  if "$PYTHON" -c "import $mod" 2>/dev/null; then
    pass "$mod"
  else
    fail "$mod — import failed (check PYTHONPATH or missing file)"
  fi
done

# ── 4. Configuration ──────────────────────────────────────────────────────────
section "4. Configuration"
if [[ -f "$ENV_FILE" ]]; then
  pass ".env file found: $ENV_FILE"
  # Check that LLM_PROVIDER is set
  if grep -qE "^LLM_PROVIDER\s*=\s*\S+" "$ENV_FILE" 2>/dev/null; then
    DETECTED_PROVIDER=$(grep "^LLM_PROVIDER" "$ENV_FILE" | head -1 | cut -d= -f2 | tr -d ' "')
    pass "LLM_PROVIDER = $DETECTED_PROVIDER"
  else
    warn "LLM_PROVIDER not set in $ENV_FILE (will default to openai)"
  fi
else
  fail ".env file not found at $ENV_FILE"
  warn "Copy .env.example → .env and fill in your API key"
fi

# Check output/logs directories are writable
for dir in output logs; do
  mkdir -p "$dir" 2>/dev/null
  if touch "$dir/.write_test" 2>/dev/null; then
    rm -f "$dir/.write_test"
    pass "$dir/ directory is writable"
  else
    fail "$dir/ directory is not writable"
  fi
done

# ── 5. LLM connectivity ───────────────────────────────────────────────────────
section "5. LLM Provider Connectivity"
if [[ "$ALL_PROVIDERS" == "true" ]]; then
  PROVIDERS=("openai" "anthropic" "gemini" "bedrock")
elif [[ -n "$PROVIDER" ]]; then
  PROVIDERS=("$PROVIDER")
else
  # Read from .env
  if [[ -f "$ENV_FILE" ]]; then
    AUTO_PROV=$(grep "^LLM_PROVIDER" "$ENV_FILE" 2>/dev/null | head -1 | cut -d= -f2 | tr -d ' "')
    PROVIDERS=("${AUTO_PROV:-openai}")
  else
    PROVIDERS=("openai")
  fi
fi

for prov in "${PROVIDERS[@]}"; do
  echo -n "  Testing $prov..."
  if "$PYTHON" -m llm.health_check --provider "$prov" --env "$ENV_FILE" 2>/dev/null | grep -q "healthy"; then
    echo -e " ${GREEN}healthy${NC}"
  else
    echo -e " ${RED}unreachable${NC}"
    FAILED=$(( FAILED + 1 ))
  fi
done

# ── 6. Test suite (quick) ─────────────────────────────────────────────────────
section "6. Unit Tests (quick smoke check)"
if "$PYTHON" -m pytest tests/unit/ -q --tb=no 2>&1 | tail -1 | grep -q "passed"; then
  TEST_RESULT=$("$PYTHON" -m pytest tests/unit/ -q --tb=no 2>&1 | tail -1)
  pass "Tests: $TEST_RESULT"
else
  fail "Unit tests failed — run 'make test' for details"
fi

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}════════════════════════════════════════════════${NC}"
if [[ "$FAILED" -eq 0 ]]; then
  echo -e "  ${GREEN}${BOLD}All checks passed — ready to run${NC}"
  echo -e "  Run: ./scripts/run_analysis.sh --file-type DataStage --input-dir ./exports"
else
  echo -e "  ${RED}${BOLD}$FAILED check(s) failed — resolve before running${NC}"
fi
echo -e "${BOLD}════════════════════════════════════════════════${NC}"
echo ""

exit $FAILED

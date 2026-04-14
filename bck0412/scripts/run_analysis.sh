#!/usr/bin/env bash
# =============================================================================
# scripts/run_analysis.sh
# =============================================================================
# Convenience wrapper that runs the ETL Analyzer with validated arguments,
# pre-flight checks, and structured console output.
#
# Usage:
#   ./scripts/run_analysis.sh --file-type DataStage --input-dir ./exports
#   ./scripts/run_analysis.sh --file-type AbInitio  --input-dir ./graphs --provider anthropic
#   ./scripts/run_analysis.sh --help
#
# Environment:
#   Reads .env from the project root. Set LLM_PROVIDER and matching API key.
# =============================================================================

set -euo pipefail

# ── Defaults ──────────────────────────────────────────────────────────────────
FILE_TYPE="DataStage"
INPUT_DIR=""
OUTPUT_DIR="output"
PROVIDER=""
ENV_FILE=".env"
PYTHON="${PYTHON:-python}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# ── Colours ───────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

info()    { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; }
die()     { error "$*"; exit 1; }

# ── Usage ─────────────────────────────────────────────────────────────────────
usage() {
  cat <<EOF

ETL Modernization Analyzer — Analysis Runner

Usage:
  $0 [OPTIONS]

Options:
  -t, --file-type TYPE     Source ETL technology (default: DataStage)
                           Choices: DataStage | AbInitio | ApacheBeam | ApacheAirflow
  -i, --input-dir DIR      Directory containing ETL source files (required)
  -o, --output-dir DIR     Output directory (default: output)
  -p, --provider PROVIDER  LLM provider override (overrides .env LLM_PROVIDER)
                           Choices: openai | anthropic | gemini | bedrock
  -e, --env FILE           Path to .env file (default: .env)
  -h, --help               Show this help message

Examples:
  $0 -t DataStage  -i ./exports
  $0 -t AbInitio   -i ./graphs   -p anthropic
  $0 -t ApacheBeam -i ./pipelines -o /data/results

EOF
  exit 0
}

# ── Argument parsing ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    -t|--file-type)  FILE_TYPE="${2:?'--file-type requires a value'}"; shift 2;;
    -i|--input-dir)  INPUT_DIR="${2:?'--input-dir requires a value'}";  shift 2;;
    -o|--output-dir) OUTPUT_DIR="${2:?'--output-dir requires a value'}"; shift 2;;
    -p|--provider)   PROVIDER="${2:?'--provider requires a value'}";     shift 2;;
    -e|--env)        ENV_FILE="${2:?'--env requires a value'}";          shift 2;;
    -h|--help)       usage;;
    *) die "Unknown argument: $1. Use --help for usage.";;
  esac
done

# ── Pre-flight checks ─────────────────────────────────────────────────────────
echo ""
echo "════════════════════════════════════════════════════════"
echo "  ETL Modernization Analyzer"
echo "════════════════════════════════════════════════════════"
echo ""

# Python version check
PYTHON_VER=$("$PYTHON" --version 2>&1 | awk '{print $2}')
info "Python version : $PYTHON_VER"
if [[ "$PYTHON_VER" < "3.10" ]]; then
  die "Python 3.10 or higher required. Found: $PYTHON_VER"
fi

# .env file check
if [[ ! -f "$PROJECT_ROOT/$ENV_FILE" ]]; then
  warn ".env not found at $PROJECT_ROOT/$ENV_FILE"
  warn "Copy .env.example → .env and fill in your API key."
  if [[ ! -f "$PROJECT_ROOT/.env.example" ]]; then
    die ".env.example also missing — check project root."
  fi
fi

# Input directory check
[[ -z "$INPUT_DIR" ]] && die "--input-dir is required. Use --help for usage."
[[ ! -d "$INPUT_DIR" ]] && die "Input directory does not exist: $INPUT_DIR"

# Count source files
FILE_COUNT=$(find "$INPUT_DIR" -type f \( \
  -name "*.dsx" -o -name "*.xml" -o -name "*.mp" -o -name "*.phase" \
  -o -name "*.py"  -o -name "*.dag" -o -name "*.sql" \
  \) 2>/dev/null | wc -l | tr -d ' ')

if [[ "$FILE_COUNT" -eq 0 ]]; then
  die "No supported ETL files found in $INPUT_DIR"
fi

info "File type      : $FILE_TYPE"
info "Input dir      : $INPUT_DIR ($FILE_COUNT file(s) found)"
info "Output dir     : $OUTPUT_DIR"
[[ -n "$PROVIDER" ]] && info "Provider       : $PROVIDER (override)"
echo ""

# ── LLM health check ─────────────────────────────────────────────────────────
info "Running LLM health check..."
cd "$PROJECT_ROOT"

HEALTH_CMD=("$PYTHON" "-m" "llm.health_check")
[[ -n "$PROVIDER" ]] && HEALTH_CMD+=("--provider" "$PROVIDER")
[[ -n "$ENV_FILE" ]] && HEALTH_CMD+=("--env"      "$ENV_FILE")

if ! "${HEALTH_CMD[@]}" 2>/dev/null; then
  warn "LLM health check failed — provider may be unreachable."
  read -rp "  Continue anyway? [y/N] " CONTINUE
  [[ "${CONTINUE,,}" != "y" ]] && die "Aborted."
fi
echo ""

# ── Run analysis ─────────────────────────────────────────────────────────────
info "Starting analysis pipeline..."
START_TIME=$SECONDS

ANALYZE_CMD=(
  "$PYTHON" "cli.py" "analyze"
  "--file-type" "$FILE_TYPE"
  "--input-dir"  "$INPUT_DIR"
  "--output-dir" "$OUTPUT_DIR"
  "--env"        "$ENV_FILE"
)
[[ -n "$PROVIDER" ]] && ANALYZE_CMD+=("--provider" "$PROVIDER")

if "${ANALYZE_CMD[@]}"; then
  ELAPSED=$(( SECONDS - START_TIME ))
  echo ""
  echo "════════════════════════════════════════════════════════"
  info "Analysis complete in ${ELAPSED}s"
  info "Output: $OUTPUT_DIR/"
  echo "════════════════════════════════════════════════════════"
  echo ""
  exit 0
else
  EXIT_CODE=$?
  echo ""
  error "Analysis failed with exit code $EXIT_CODE"
  echo "  Check logs/errors.log for details:"
  echo "  python cli.py logs --stream errors --tail 10"
  exit $EXIT_CODE
fi

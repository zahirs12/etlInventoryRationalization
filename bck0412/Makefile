# =============================================================================
# ETL Modernization Analyzer — Makefile
# =============================================================================
# Usage: make <target>
#   make install       Install with all dev dependencies
#   make test          Run full test suite
#   make lint          Run ruff + mypy
#   make docs          Build Sphinx HTML docs
#   make docker-build  Build Docker image
#   make clean         Remove generated artefacts
# =============================================================================

PYTHON     := python
PIP        := pip
PYTEST     := pytest
RUFF       := ruff
MYPY       := mypy
SPHINX     := sphinx-build
IMAGE_NAME := etl-analyzer
IMAGE_TAG  := latest

.DEFAULT_GOAL := help

# ── Help ─────────────────────────────────────────────────────────────────────
.PHONY: help
help:
	@echo ""
	@echo "  ETL Modernization Analyzer — Make targets"
	@echo "  ─────────────────────────────────────────"
	@echo "  install        Install package + dev dependencies"
	@echo "  install-docs   Install documentation dependencies"
	@echo "  test           Run full test suite with coverage"
	@echo "  test-unit      Run unit tests only"
	@echo "  test-fast      Run tests skipping slow integration tests"
	@echo "  lint           Run ruff linter"
	@echo "  typecheck      Run mypy type checker"
	@echo "  format         Auto-format with ruff"
	@echo "  docs           Build Sphinx HTML documentation"
	@echo "  docs-serve     Serve docs with live reload"
	@echo "  docker-build   Build Docker image"
	@echo "  docker-run     Run analysis in Docker container"
	@echo "  docker-compose-up   Start full stack with Docker Compose"
	@echo "  health         Check LLM provider connectivity"
	@echo "  clean          Remove all generated artefacts"
	@echo ""

# ── Installation ──────────────────────────────────────────────────────────────
.PHONY: install
install:
	$(PIP) install -e ".[dev]"

.PHONY: install-all
install-all:
	$(PIP) install -e ".[all]"

.PHONY: install-docs
install-docs:
	$(PIP) install -e ".[docs]"

# ── Testing ───────────────────────────────────────────────────────────────────
.PHONY: test
test:
	$(PYTEST) tests/ \
		--cov=. \
		--cov-report=term-missing \
		--cov-report=html:coverage_html \
		--cov-fail-under=80 \
		-v

.PHONY: test-unit
test-unit:
	$(PYTEST) tests/unit/ -v --tb=short

.PHONY: test-integration
test-integration:
	$(PYTEST) tests/integration/ -v --tb=short

.PHONY: test-fast
test-fast:
	$(PYTEST) tests/unit/ -q

# ── Linting & formatting ──────────────────────────────────────────────────────
.PHONY: lint
lint:
	$(RUFF) check .

.PHONY: format
format:
	$(RUFF) format .
	$(RUFF) check --fix .

.PHONY: typecheck
typecheck:
	$(MYPY) core/ agents/ parsers/ llm/ observability/ prompts/ \
		--ignore-missing-imports

# ── Documentation ─────────────────────────────────────────────────────────────
.PHONY: docs
docs:
	$(SPHINX) -b html docs/ docs/_build/html
	@echo ""
	@echo "  Docs built: docs/_build/html/index.html"

.PHONY: docs-serve
docs-serve:
	sphinx-autobuild docs/ docs/_build/html \
		--host 0.0.0.0 --port 8888 --open-browser

.PHONY: pydoc
pydoc:
	@echo "Generating pydoc HTML for all modules..."
	$(PYTHON) -m pydoc -w core.models core.settings \
		agents.base agents.orchestrator \
		parsers.base_parser parsers.datastage_parser \
		parsers.abinitio_parser parsers.beam_parser parsers.airflow_parser \
		llm.gateway observability.logger
	mv *.html docs/_pydoc/ 2>/dev/null || mkdir -p docs/_pydoc && mv *.html docs/_pydoc/

# ── Docker ────────────────────────────────────────────────────────────────────
.PHONY: docker-build
docker-build:
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .

.PHONY: docker-run
docker-run:
	docker run --rm \
		--env-file .env \
		-v $(PWD)/exports:/app/exports:ro \
		-v $(PWD)/output:/app/output \
		-v $(PWD)/logs:/app/logs \
		$(IMAGE_NAME):$(IMAGE_TAG) \
		analyze --file-type DataStage --input-dir /app/exports

.PHONY: docker-compose-up
docker-compose-up:
	docker compose up --build

.PHONY: docker-compose-down
docker-compose-down:
	docker compose down -v

# ── Platform operations ───────────────────────────────────────────────────────
.PHONY: health
health:
	$(PYTHON) -m llm.health_check

.PHONY: logs-tail
logs-tail:
	$(PYTHON) cli.py logs --stream app --tail 50 --compact

.PHONY: metrics
metrics:
	$(PYTHON) -m observability.metrics

# ── Cleanup ───────────────────────────────────────────────────────────────────
.PHONY: clean
clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc"     -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".mypy_cache"   -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info"    -exec rm -rf {} + 2>/dev/null || true
	rm -rf coverage_html/ docs/_build/ dist/ build/
	@echo "Cleaned."

.PHONY: clean-output
clean-output:
	rm -rf output/* logs/*.log
	@echo "Output and logs cleared."

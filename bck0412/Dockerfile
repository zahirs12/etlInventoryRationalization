# =============================================================================
# ETL Modernization Analyzer — Dockerfile
# =============================================================================
# Multi-stage build:
#   Stage 1 (builder): install dependencies into a virtual environment
#   Stage 2 (runtime): copy only the venv + source, run as non-root
#
# Build:
#   docker build -t etl-analyzer:latest .
#
# Run:
#   docker run --rm --env-file .env \
#     -v $(pwd)/exports:/app/exports:ro \
#     -v $(pwd)/output:/app/output \
#     -v $(pwd)/logs:/app/logs \
#     etl-analyzer:latest \
#     analyze --file-type DataStage --input-dir /app/exports
# =============================================================================

# ── Stage 1: builder ──────────────────────────────────────────────────────────
FROM python:3.11-slim AS builder

# System dependencies for building Python packages with C extensions
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Copy dependency specification first (layer caching)
COPY pyproject.toml .
COPY README.md .

# Create venv and install runtime dependencies only
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN pip install --upgrade pip wheel && \
    pip install anthropic openai openpyxl

# ── Stage 2: runtime ──────────────────────────────────────────────────────────
FROM python:3.11-slim AS runtime

# Security: run as non-root user
RUN groupadd -r appuser && useradd -r -g appuser -d /app appuser

# Copy the virtual environment from the builder stage
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

WORKDIR /app

# Copy application source code
COPY --chown=appuser:appuser . .

# Create runtime directories and set permissions
RUN mkdir -p /app/output /app/logs /app/exports && \
    chown -R appuser:appuser /app

USER appuser

# Metadata
LABEL org.opencontainers.image.title="ETL Modernization Analyzer" \
      org.opencontainers.image.description="AI-powered ETL inventory and migration intelligence" \
      org.opencontainers.image.version="1.0.0"

# Health check: verify Python and key imports work
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "from core.settings import Settings; print('OK')" || exit 1

# Default entrypoint: the CLI
ENTRYPOINT ["python", "cli.py"]
CMD ["info"]

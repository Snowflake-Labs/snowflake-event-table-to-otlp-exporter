# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

# et2otlp local runner image (container deployment).
# Multi-stage, uv-based, Python 3.11. Runs the poll-loop entrypoint that drains
# the event-table stream to Kafka. Kafka is reached directly from this container
# (no External Access Integration -- that is only for the in-Snowflake path).

FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim AS build

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# Install dependencies first (cached layer), then the package.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --no-dev --no-install-project --frozen

COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --no-dev --frozen

# ---- runtime image --------------------------------------------------------
FROM python:3.11-slim-bookworm

# librdkafka runtime is bundled in the confluent-kafka wheel; no apt packages
# needed. Run as non-root.
RUN useradd --create-home --uid 10001 et2otlp
WORKDIR /app

COPY --from=build /app/.venv /app/.venv
COPY --from=build /app/src /app/src
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

USER et2otlp

# Config is supplied via ET2OTLP_* env vars (see dev/.env.example) and the
# key-pair file mounted at ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE.
ENTRYPOINT ["python", "-m", "et2otlp.entrypoints.local_runner"]

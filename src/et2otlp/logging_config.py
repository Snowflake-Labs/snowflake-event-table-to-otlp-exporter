# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared logging helpers for entrypoints and the Kafka sink."""

from __future__ import annotations

import logging
import os
from typing import Any

_SENSITIVE_KAFKA_KEYS = frozenset(
    {
        "sasl.password",
        "ssl.key.password",
        "sasl.username",
    }
)


def configure_logging(level: str | None = None) -> int:
    """Configure root logging for the local runner.

    Uses ``ET2OTLP_LOG_LEVEL`` when *level* is omitted.
    """
    level_name = (level or os.environ.get("ET2OTLP_LOG_LEVEL") or "INFO").upper()
    numeric = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=numeric,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    return numeric


def redact_producer_config(conf: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of a librdkafka config dict safe to log (secrets redacted)."""
    return {k: ("***" if k in _SENSITIVE_KAFKA_KEYS else v) for k, v in conf.items()}

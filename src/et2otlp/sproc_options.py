# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Optional JSON ``options`` parameter for the Snowpark stored procedure.

Top-level SP args cover stable deploy-time settings (bootstrap, stream, security).
``options`` holds infrequent or dev-only Kafka tuning (TLS skip, librdkafka debug,
mTLS paths) so callers can change them via ``00_config.sql`` / manual ``CALL``
without rebuilding the procedure artifact.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, replace
from typing import Any

from .sinks.kafka import KafkaSecurity

logger = logging.getLogger("et2otlp.sproc_options")

# Keys recognized today. Unknown keys are logged and ignored (forward-compatible).
_KNOWN_OPTION_KEYS = frozenset(
    {
        "ssl_insecure",
        "kafka_debug",
        "client_id",
        "ssl_ca_location",
        "ssl_certificate_location",
        "ssl_key_location",
        "ssl_key_password",
    }
)


@dataclass(frozen=True)
class SprocKafkaTune:
    """Kafka settings derived from the proc ``options`` JSON (after SASL secret load)."""

    security: KafkaSecurity
    kafka_debug: str | None = None
    client_id: str = "et2otlp-sproc"


def _parse_bool(value: Any, key: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    raise ValueError(f"options.{key} must be a boolean")


def _optional_str(value: Any, key: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"options.{key} must be a string")
    stripped = value.strip()
    return stripped or None


def parse_sproc_options(raw: str | None) -> dict[str, Any]:
    """Parse the proc ``options`` JSON string; blank/``{}`` -> empty dict."""
    if raw is None or not str(raw).strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"options must be valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("options must be a JSON object")
    return parsed


def apply_sproc_options(security: KafkaSecurity, options_raw: str | None) -> SprocKafkaTune:
    """Merge ``options`` into a ``KafkaSecurity`` profile and sink extras."""
    opts = parse_sproc_options(options_raw)
    unknown = sorted(set(opts) - _KNOWN_OPTION_KEYS)
    if unknown:
        logger.warning("ignoring unknown options key(s): %s", unknown)

    sec = security
    if "ssl_insecure" in opts:
        sec = replace(sec, ssl_insecure=_parse_bool(opts["ssl_insecure"], "ssl_insecure"))
    for key in (
        "ssl_ca_location",
        "ssl_certificate_location",
        "ssl_key_location",
        "ssl_key_password",
    ):
        if key in opts:
            sec = replace(sec, **{key: _optional_str(opts[key], key)})

    kafka_debug = _optional_str(opts.get("kafka_debug"), "kafka_debug")
    client_id = _optional_str(opts.get("client_id"), "client_id") or "et2otlp-sproc"

    if sec.ssl_insecure:
        logger.warning(
            "options.ssl_insecure=true: TLS certificate verification disabled — dev/test only"
        )
    if kafka_debug:
        logger.info("options.kafka_debug enabled: %s", kafka_debug)

    return SprocKafkaTune(security=sec, kafka_debug=kafka_debug, client_id=client_id)

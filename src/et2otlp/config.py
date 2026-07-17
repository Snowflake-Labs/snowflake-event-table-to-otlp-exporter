# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Core runtime configuration for et2otlp (backend-neutral).

The portable core (`pipeline.run_once`) accepts an already-built ``Config`` and
never reads the environment itself. ``Config`` holds only source + policy settings
that are independent of the delivery destination; sink-specific configuration (e.g.
Kafka bootstrap servers, topics, security) lives with the sink in ``sinks/``.

Config is sourced differently per runtime:

* ``Config.from_env()``    -- local runner (venv/container); reads ``ET2OTLP_*`` env vars.
* ``Config.from_params()`` -- Snowpark stored proc; values arrive as SP parameters.
  The Snowpark handler contract forbids ``os.environ`` inside the proc body, so the
  proc MUST use ``from_params`` (never ``from_env``).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from .otlp.drift import DriftPolicy

# OTLP signal names used internally and by sinks for routing (backend-neutral).
SIGNAL_LOGS = "logs"
SIGNAL_TRACES = "traces"
SIGNAL_METRICS = "metrics"


def _env_bool(value: str | None, default: bool) -> bool:
    """Parse a boolean env var; blank/unset falls back to ``default``."""
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Config:
    """Backend-neutral core config: the source stream, audit table, and policies."""

    stream: str
    audit_table: str
    poll_interval_seconds: int = 60
    # Schema-drift policy for unmapped RECORD fields. Default is prod-safe:
    # capture unmapped fields to attributes (lossless), warn, no raw dump, not strict.
    drift: DriftPolicy = field(default_factory=DriftPolicy)

    # -- builders ---------------------------------------------------------

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        """Build core config from ``ET2OTLP_*`` environment variables (local runner)."""
        e = os.environ if env is None else env

        def req(key: str) -> str:
            val = e.get(key)
            if not val:
                raise ValueError(f"Missing required environment variable {key}")
            return val

        drift = DriftPolicy(
            capture=_env_bool(e.get("ET2OTLP_DRIFT_CAPTURE"), True),
            warn=_env_bool(e.get("ET2OTLP_DRIFT_WARN"), True),
            raw=_env_bool(e.get("ET2OTLP_DRIFT_RAW"), False),
            strict=_env_bool(e.get("ET2OTLP_DRIFT_STRICT"), False),
        )
        return cls(
            stream=req("ET2OTLP_STREAM"),
            audit_table=req("ET2OTLP_AUDIT_TABLE"),
            poll_interval_seconds=int(e.get("ET2OTLP_POLL_INTERVAL_SECONDS", "60")),
            drift=drift,
        )

    @classmethod
    def from_params(
        cls,
        *,
        stream: str,
        audit_table: str,
        drift: DriftPolicy | None = None,
    ) -> Config:
        """Build core config from explicit SP parameters (Snowpark stored proc).

        No environment access -- satisfies the Snowpark handler contract. ``drift``
        defaults to the prod-safe policy (capture unmapped fields, warn, no raw, not
        strict). The proc drains once per invocation, so the poll interval is 0.
        """
        return cls(
            stream=stream,
            audit_table=audit_table,
            poll_interval_seconds=0,
            drift=drift or DriftPolicy(),
        )

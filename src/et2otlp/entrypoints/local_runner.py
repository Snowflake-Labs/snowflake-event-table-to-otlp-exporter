# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Local runner entrypoint (venv / container deployment).

Builds a Snowpark ``Session`` from ``connections.toml`` (key-pair auth) or
discrete ``ET2OTLP_SNOWFLAKE_*`` env vars, then loops:

    every ET2OTLP_POLL_INTERVAL_SECONDS:
        run_once(session, cfg, producer)   # gate -> drain -> produce -> commit

The ``SYSTEM$STREAM_HAS_DATA`` gate inside ``run_once`` keeps empty polls cheap
(the same cost profile the WHEN-gated task gives you server-side). Set the
interval to 0 to drain once and exit (useful for cron / one-shot jobs). Handles
SIGTERM/SIGINT for clean k8s shutdown with a final producer flush.

Config comes from the environment here (never inside the stored proc).
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from typing import Any

from ..config import Config
from ..pipeline import run_once
from ..sinks.kafka import KafkaOtlpProducer, KafkaSinkConfig

log = logging.getLogger("et2otlp.local")

_shutdown = False


def _handle_signal(signum: int, _frame: Any) -> None:
    global _shutdown
    log.info("received signal %s; shutting down after current cycle", signum)
    _shutdown = True


def _build_session() -> Any:
    """Create a Snowpark Session from connections.toml or env params.

    The private-key passphrase (if the key is encrypted) is always read from
    ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD regardless of which path is used. This
    keeps the secret out of connections.toml (which sits on disk) and injects it
    from the runtime environment (env var, k8s Secret, vault, etc.).
    """
    from snowflake.snowpark import Session

    key_pwd = os.environ.get("ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD")

    conn_name = os.environ.get("ET2OTLP_SNOWFLAKE_CONNECTION_NAME")
    if conn_name:
        builder = Session.builder.config("connection_name", conn_name)
        if key_pwd:
            builder = builder.config("private_key_file_pwd", key_pwd)
        return builder.create()

    params: dict[str, Any] = {
        "account": os.environ["ET2OTLP_SNOWFLAKE_ACCOUNT"],
        "user": os.environ["ET2OTLP_SNOWFLAKE_USER"],
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": os.environ["ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE"],
    }
    if key_pwd:
        params["private_key_file_pwd"] = key_pwd
    for env_key, param in (
        ("ET2OTLP_SNOWFLAKE_ROLE", "role"),
        ("ET2OTLP_SNOWFLAKE_WAREHOUSE", "warehouse"),
    ):
        val = os.environ.get(env_key)
        if val:
            params[param] = val
    return Session.builder.configs(params).create()


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("ET2OTLP_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    cfg = Config.from_env()
    kafka_cfg = KafkaSinkConfig.from_env()
    log.info(
        "starting local runner: stream=%s bootstrap=%s interval=%ss security=%s",
        cfg.stream,
        kafka_cfg.kafka_bootstrap_servers,
        cfg.poll_interval_seconds,
        kafka_cfg.kafka_security.security_protocol,
    )
    if kafka_cfg.kafka_security.security_protocol.upper() == "PLAINTEXT":
        log.warning(
            "Kafka security is PLAINTEXT: traffic is unencrypted and unauthenticated. "
            "Use PLAINTEXT only for a local/dev broker; set ET2OTLP_KAFKA_SECURITY_PROTOCOL="
            "SASL_SSL (or SSL) for anything real."
        )

    session = _build_session()
    producer = KafkaOtlpProducer(kafka_cfg)
    once = cfg.poll_interval_seconds <= 0
    exit_code = 0

    try:
        while not _shutdown:
            try:
                summary = run_once(session, cfg, producer)
                if summary.consumed or summary.skipped_by_type:
                    log.info("cycle: %s", summary.as_dict())
                else:
                    log.debug("cycle: stream empty")
            except Exception:  # noqa: BLE001 - keep the loop alive; retry next cycle
                log.exception("cycle failed; offset not advanced, will retry")
                exit_code = 1  # surfaced only in one-shot mode

            if once or _shutdown:
                break
            exit_code = 0  # long-running: prior failure already retried
            time.sleep(cfg.poll_interval_seconds)
    finally:
        producer.close()
        try:
            session.close()
        except Exception:  # pragma: no cover - shutdown path
            pass

    log.info("local runner stopped")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

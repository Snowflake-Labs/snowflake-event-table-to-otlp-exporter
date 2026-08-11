# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Snowpark stored-procedure entrypoint (In-Snowflake deployment).

Handler contract (enforced by the Snowpark runtime):
* ``session: Session`` is the first parameter; never create a Session here.
* No ``os.environ`` -- config arrives as SP parameters (see ``Config.from_params``).
* Fully-qualified object names only (no USE DATABASE/SCHEMA).
* Returns the declared type (VARCHAR).

The proc is invoked by a Task gated on ``SYSTEM$STREAM_HAS_DATA``, so each call
drains the current stream delta exactly once. Kafka egress goes through the
External Access Integration attached at CREATE PROCEDURE time.

Optional dev/tuning knobs (``ssl_insecure``, ``kafka_debug``, mTLS paths) live in
the ``options`` JSON parameter — see ``sproc_options`` — not as top-level args.

Instrumentation: the handler emits its own telemetry to the account's event
table via standard ``logging`` (captured when LOG_LEVEL is set) and
``snowflake.telemetry`` span attributes + events (captured when TRACE_LEVEL is
set). Telemetry calls are best-effort so local execution never fails on them.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from ..config import Config
from ..logging_config import redact_producer_config
from ..pipeline import RunSummary, run_once
from ..sinks.kafka import (
    KafkaOtlpProducer,
    KafkaSecurity,
    KafkaSinkConfig,
    build_producer_config,
)
from ..sproc_options import apply_sproc_options

logger = logging.getLogger("et2otlp.sproc")

try:  # available in Snowflake and (via the dependency) locally; guard regardless
    from snowflake import telemetry as _telemetry
except Exception:  # pragma: no cover - telemetry is optional at runtime
    _telemetry = None


def _set_span_attr(key: str, value: Any) -> None:
    if _telemetry is not None:
        try:
            _telemetry.set_span_attribute(key, value)
        except Exception:  # pragma: no cover - never let telemetry break the run
            pass


def _add_event(name: str, attributes: dict[str, Any]) -> None:
    if _telemetry is not None:
        try:
            _telemetry.add_event(name, attributes)
        except Exception:  # pragma: no cover
            pass


def _load_sasl_security(security_protocol: str, sasl_mechanism: str) -> KafkaSecurity:
    """Build a SASL security profile from the proc's bound SECRET.

    Only used when security_protocol is a SASL variant. The secret must be
    attached to the procedure as ``SECRETS=('kafka_cred' = <secret>)`` and
    read via the server-side ``_snowflake`` module.
    """
    security = KafkaSecurity(
        security_protocol=security_protocol,
        sasl_mechanism=sasl_mechanism or "PLAIN",
    )
    import _snowflake  # available only in the Snowflake sandbox

    creds = _snowflake.get_username_password("kafka_cred")
    return security.with_sasl_credentials(creds.username, creds.password)


def main(
    session: Any,
    bootstrap_servers: str,
    stream_name: str,
    audit_table: str,
    topic_prefix: str = "",
    security_protocol: str = "SASL_SSL",
    sasl_mechanism: str = "",
    options: str = "{}",
) -> str:
    """Drain the event-table stream to Kafka as OTLP JSON. Returns a summary."""
    logger.info(
        "et2otlp drain starting: stream=%s bootstrap=%s security=%s options=%s",
        stream_name,
        bootstrap_servers,
        security_protocol,
        options,
    )
    _set_span_attr("et2otlp.stream", stream_name)
    _set_span_attr("et2otlp.kafka.bootstrap", bootstrap_servers)

    if security_protocol.upper().startswith("SASL"):
        security = _load_sasl_security(security_protocol, sasl_mechanism)
        logger.debug("loaded SASL credentials from bound secret; mechanism=%s", sasl_mechanism)
    else:
        security = KafkaSecurity(security_protocol=security_protocol)

    tune = apply_sproc_options(security, options)

    cfg = Config.from_params(stream=stream_name, audit_table=audit_table)
    kafka_cfg = KafkaSinkConfig.from_params(
        kafka_bootstrap_servers=bootstrap_servers,
        topic_prefix=topic_prefix,
        security=tune.security,
        client_id=tune.client_id,
        kafka_debug=tune.kafka_debug,
    )
    logger.debug(
        "kafka config: client_id=%s topic_prefix=%r ssl_insecure=%s kafka_debug=%s producer=%s",
        kafka_cfg.client_id,
        kafka_cfg.topic_prefix,
        tune.security.ssl_insecure,
        kafka_cfg.kafka_debug,
        redact_producer_config(build_producer_config(kafka_cfg)),
    )

    producer = KafkaOtlpProducer(kafka_cfg)
    try:
        summary = run_once(session, cfg, producer)
    except Exception as exc:
        logger.exception("et2otlp drain failed (%s): %s", type(exc).__name__, exc)
        _add_event(
            "et2otlp.drain_error",
            {"stream": stream_name, "error": str(exc), "error_type": type(exc).__name__},
        )
        raise
    finally:
        producer.close()

    _emit_summary_telemetry(summary)
    logger.info("et2otlp drain complete: %s", summary.as_dict())
    return json.dumps(summary.as_dict())


def _emit_summary_telemetry(summary: RunSummary) -> None:
    """Record the run outcome as span attributes + an event on the event table."""
    _set_span_attr("et2otlp.consumed", summary.consumed)
    _set_span_attr("et2otlp.produced_documents", summary.produced_documents)
    _add_event(
        "et2otlp.drain_complete",
        {
            "consumed": summary.consumed,
            "produced_documents": summary.produced_documents,
            # event attributes must be scalars -> serialize the per-type maps
            "processed_by_type": json.dumps(summary.processed_by_type),
            "skipped_by_type": json.dumps(summary.skipped_by_type),
        },
    )


# Local debugging only -- does NOT run inside Snowflake. Requires a real broker
# reachable from where you run it; prefer the local runner for interactive use.
if __name__ == "__main__":  # pragma: no cover
    import os

    from snowflake.snowpark import Session

    with Session.builder.config(
        "connection_name", os.environ.get("ET2OTLP_SNOWFLAKE_CONNECTION_NAME", "et2otlp")
    ).getOrCreate() as session:
        print(
            main(
                session,
                bootstrap_servers=os.environ.get(
                    "ET2OTLP_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
                ),
                stream_name=os.environ["ET2OTLP_STREAM"],
                audit_table=os.environ["ET2OTLP_AUDIT_TABLE"],
                topic_prefix=os.environ.get("ET2OTLP_KAFKA_TOPIC_PREFIX", ""),
                security_protocol=os.environ.get("ET2OTLP_KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
                sasl_mechanism=os.environ.get("ET2OTLP_KAFKA_SASL_MECHANISM", ""),
                options=os.environ.get("ET2OTLP_OPTIONS", "{}"),
            )
        )

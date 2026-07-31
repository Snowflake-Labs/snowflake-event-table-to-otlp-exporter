# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Kafka sink: confluent-kafka producer for OTLP JSON documents.

This module owns everything Kafka-specific -- connection, security, and the
signal->topic mapping -- behind the ``Sink`` protocol (``sinks/base.py``), so the
core pipeline never depends on Kafka. Security is pluggable and data-driven
(``KafkaSecurity``): SASL_SSL by default, switchable to SSL (mTLS) or -- for a
local/dev broker only -- PLAINTEXT, with no code change. Delivery is
reliable-by-default (``acks=all`` + idempotence) and
``produce_all`` raises if *any* message fails to deliver -- this is what lets the
pipeline tie the Snowflake stream-offset advance to delivery success (at-least-once).
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field, replace
from typing import Any

from ..config import SIGNAL_LOGS, SIGNAL_METRICS, SIGNAL_TRACES
from ..logging_config import redact_producer_config

log = logging.getLogger("et2otlp.kafka")

# Per-signal topics matching the OTel kafkareceiver defaults (optionally prefixed).
_DEFAULT_TOPICS: dict[str, str] = {
    SIGNAL_LOGS: "otlp_logs",
    SIGNAL_TRACES: "otlp_spans",
    SIGNAL_METRICS: "otlp_metrics",
}

# librdkafka 2.2.0 debug contexts (see CONFIGURATION.md). TLS/SASL wire logs use
# ``security`` and ``protocol`` — there is no separate ``ssl`` or ``sasl`` context.
_VALID_KAFKA_DEBUG = frozenset(
    {
        "generic",
        "broker",
        "topic",
        "metadata",
        "feature",
        "queue",
        "msg",
        "protocol",
        "cgrp",
        "security",
        "fetch",
        "interceptor",
        "plugin",
        "consumer",
        "admin",
        "eos",
        "mock",
        "assigner",
        "conf",
        "all",
    }
)


@dataclass(frozen=True)
class KafkaSecurity:
    """Declarative Kafka security profile.

    Defaults to SASL_SSL (secure by default). Switching to SSL(mTLS) or -- for a
    local/dev broker only -- PLAINTEXT is purely data, no code change. Rendering to
    a confluent-kafka config dict lives in ``build_producer_config``.
    """

    security_protocol: str = "SASL_SSL"  # SASL_SSL | SSL | SASL_PLAINTEXT | PLAINTEXT (dev only)
    sasl_mechanism: str | None = None  # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512 | OAUTHBEARER
    sasl_username: str | None = None
    sasl_password: str | None = None
    ssl_ca_location: str | None = None
    ssl_certificate_location: str | None = None
    ssl_key_location: str | None = None
    ssl_key_password: str | None = None
    ssl_insecure: bool = False  # local runner dev/test only — disables TLS verification

    def with_sasl_credentials(self, username: str | None, password: str | None) -> KafkaSecurity:
        """Return a copy with SASL creds injected (e.g. from a Snowflake SECRET)."""
        return replace(self, sasl_username=username, sasl_password=password)


@dataclass(frozen=True)
class KafkaSinkConfig:
    """Kafka-specific delivery config (bootstrap, security, topics, client id)."""

    kafka_bootstrap_servers: str
    topic_prefix: str = ""
    kafka_security: KafkaSecurity = field(default_factory=KafkaSecurity)
    client_id: str = "et2otlp"
    kafka_debug: str | None = None  # librdkafka debug contexts (comma-separated)

    def topic_for(self, signal: str) -> str:
        """Map an OTLP signal to its Kafka topic name."""
        try:
            base = _DEFAULT_TOPICS[signal]
        except KeyError as exc:  # pragma: no cover - programming error
            raise ValueError(f"Unknown signal {signal!r}") from exc
        return f"{self.topic_prefix}{base}"

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> KafkaSinkConfig:
        """Build from ``ET2OTLP_KAFKA_*`` environment variables (local runner)."""
        e = os.environ if env is None else env
        bootstrap = e.get("ET2OTLP_KAFKA_BOOTSTRAP_SERVERS")
        if not bootstrap:
            raise ValueError(
                "Missing required environment variable ET2OTLP_KAFKA_BOOTSTRAP_SERVERS"
            )
        security = KafkaSecurity(
            security_protocol=e.get("ET2OTLP_KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
            sasl_mechanism=e.get("ET2OTLP_KAFKA_SASL_MECHANISM") or None,
            sasl_username=e.get("ET2OTLP_KAFKA_SASL_USERNAME") or None,
            sasl_password=e.get("ET2OTLP_KAFKA_SASL_PASSWORD") or None,
            ssl_ca_location=e.get("ET2OTLP_KAFKA_SSL_CA_LOCATION") or None,
            ssl_certificate_location=e.get("ET2OTLP_KAFKA_SSL_CERTIFICATE_LOCATION") or None,
            ssl_key_location=e.get("ET2OTLP_KAFKA_SSL_KEY_LOCATION") or None,
            ssl_key_password=e.get("ET2OTLP_KAFKA_SSL_KEY_PASSWORD") or None,
            ssl_insecure=(e.get("ET2OTLP_KAFKA_SSL_INSECURE") or "").strip().lower()
            in ("1", "true", "yes", "on"),
        )
        return cls(
            kafka_bootstrap_servers=bootstrap,
            topic_prefix=e.get("ET2OTLP_KAFKA_TOPIC_PREFIX", ""),
            kafka_security=security,
            client_id=e.get("ET2OTLP_KAFKA_CLIENT_ID", "et2otlp"),
            kafka_debug=e.get("ET2OTLP_KAFKA_DEBUG") or None,
        )

    @classmethod
    def from_params(
        cls,
        *,
        kafka_bootstrap_servers: str,
        topic_prefix: str = "",
        security: KafkaSecurity | None = None,
        client_id: str = "et2otlp-sproc",
        kafka_debug: str | None = None,
    ) -> KafkaSinkConfig:
        """Build from explicit SP parameters (Snowpark stored proc)."""
        return cls(
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            topic_prefix=topic_prefix,
            kafka_security=security or KafkaSecurity(),
            client_id=client_id,
            kafka_debug=kafka_debug,
        )


def _security_config(sec: KafkaSecurity) -> dict[str, Any]:
    """Render a KafkaSecurity profile to librdkafka config keys."""
    conf: dict[str, Any] = {"security.protocol": sec.security_protocol}

    protocol = sec.security_protocol.upper()
    if protocol in ("SASL_SSL", "SASL_PLAINTEXT"):
        if not sec.sasl_mechanism:
            raise ValueError("sasl_mechanism is required for SASL security protocols")
        conf["sasl.mechanism"] = sec.sasl_mechanism
        if sec.sasl_username is not None:
            conf["sasl.username"] = sec.sasl_username
        if sec.sasl_password is not None:
            conf["sasl.password"] = sec.sasl_password

    if protocol in ("SSL", "SASL_SSL"):
        if sec.ssl_insecure:
            conf["enable.ssl.certificate.verification"] = False
        if sec.ssl_ca_location:
            conf["ssl.ca.location"] = sec.ssl_ca_location
        if sec.ssl_certificate_location:
            conf["ssl.certificate.location"] = sec.ssl_certificate_location
        if sec.ssl_key_location:
            conf["ssl.key.location"] = sec.ssl_key_location
        if sec.ssl_key_password:
            conf["ssl.key.password"] = sec.ssl_key_password

    return conf


def _normalize_kafka_debug(value: str) -> str:
    """Validate and normalize a librdkafka ``debug`` context list."""
    contexts = [part.strip() for part in value.split(",") if part.strip()]
    if not contexts:
        raise ValueError("kafka_debug must include at least one librdkafka debug context")
    invalid = [ctx for ctx in contexts if ctx not in _VALID_KAFKA_DEBUG]
    if invalid:
        raise ValueError(
            f"Invalid librdkafka debug context(s): {invalid}. "
            "TLS/SASL use 'security' and 'protocol' (not 'ssl' or 'sasl'). "
            f"Valid: {', '.join(sorted(_VALID_KAFKA_DEBUG))}"
        )
    return ",".join(contexts)


def build_producer_config(cfg: KafkaSinkConfig) -> dict[str, Any]:
    """Build the full librdkafka config dict for a KafkaSinkConfig (pure, testable)."""
    conf: dict[str, Any] = {
        "bootstrap.servers": cfg.kafka_bootstrap_servers,
        "client.id": cfg.client_id,
        "acks": "all",
        "enable.idempotence": True,
        # Compression keeps OTLP JSON (verbose) cheap on the wire.
        "compression.type": "zstd",
    }
    conf.update(_security_config(cfg.kafka_security))
    if cfg.kafka_debug:
        conf["debug"] = _normalize_kafka_debug(cfg.kafka_debug)
    return conf


def _kafka_error_cb(err: Any) -> None:
    log.error("librdkafka error: %s", err)


def _with_error_cb(conf: dict[str, Any]) -> dict[str, Any]:
    """Attach error_cb; returns a new dict (Producer mutates config in place).

    confluent-kafka 2.2.0 rejects ``log_cb`` in the config dict (must use a
    dedicated setter that is not exposed on Producer). librdkafka ``debug`` output
    goes to stderr; ``error_cb`` routes hard failures into Python logging.
    """
    out = dict(conf)
    out["error_cb"] = _kafka_error_cb
    return out


class KafkaProduceError(RuntimeError):
    """Raised when one or more messages failed to deliver."""


class KafkaOtlpProducer:
    """Thin wrapper around confluent_kafka.Producer implementing the ``Sink`` protocol.

    ``producer`` may be injected for unit tests (any object exposing ``produce``,
    ``poll``, ``flush``); otherwise a real Producer is created lazily so importing
    this module does not require librdkafka.
    """

    def __init__(self, cfg: KafkaSinkConfig, producer: Any | None = None) -> None:
        self._cfg = cfg
        self._errors: list[str] = []
        if producer is not None:
            self._producer = producer
        else:
            from confluent_kafka import Producer  # lazy: avoids C-lib import at module load

            conf = build_producer_config(cfg)
            log.debug("creating Kafka producer: %s", redact_producer_config(conf))
            if cfg.kafka_debug:
                log.info("librdkafka debug enabled: contexts=%s", cfg.kafka_debug)
            self._producer = Producer(_with_error_cb(conf))

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            topic = msg.topic() if msg is not None else "?"
            log.error("Kafka delivery failed: topic=%s error=%s", topic, err)
            self._errors.append(f"{topic}: {err}")
        elif log.isEnabledFor(logging.DEBUG) and msg is not None:
            log.debug(
                "Kafka delivery ok: topic=%s partition=%s offset=%s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def produce_document(self, topic: str, document: dict[str, Any]) -> None:
        payload = json.dumps(document, separators=(",", ":")).encode("utf-8")
        try:
            self._producer.produce(topic, value=payload, callback=self._on_delivery)
        except BufferError:
            # Local queue full: drain and retry once.
            self._producer.flush()
            self._producer.produce(topic, value=payload, callback=self._on_delivery)
        self._producer.poll(0)

    def produce_all(self, pairs: list[tuple[str, dict[str, Any]]]) -> int:
        """Produce (topic-mapped) documents and block until all are delivered.

        Raises ``KafkaProduceError`` if any delivery failed or messages remain
        unflushed, so the caller can abort the transaction and retry.
        """
        self._errors.clear()
        if not pairs:
            log.debug("produce_all: no documents to send")
            return 0

        by_topic: dict[str, int] = {}
        for signal, document in pairs:
            topic = self._cfg.topic_for(signal)
            by_topic[topic] = by_topic.get(topic, 0) + 1
            self.produce_document(topic, document)

        log.info(
            "produce_all: flushing %d document(s) to Kafka topics=%s",
            len(pairs),
            by_topic,
        )
        remaining = self._producer.flush(timeout=30)
        if remaining:
            log.error("produce_all: %d message(s) still unflushed after timeout", remaining)
            raise KafkaProduceError(f"{remaining} message(s) not delivered before timeout")
        if self._errors:
            log.error("produce_all: delivery errors: %s", "; ".join(self._errors))
            raise KafkaProduceError("; ".join(self._errors))
        log.debug("produce_all: all %d document(s) delivered", len(pairs))
        return len(pairs)

    def close(self) -> None:
        # Best-effort final flush; safe to call multiple times.
        try:
            self._producer.flush(timeout=10)
        except Exception:  # pragma: no cover - shutdown path
            pass

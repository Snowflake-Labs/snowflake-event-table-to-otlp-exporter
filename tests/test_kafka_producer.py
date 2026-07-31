# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import json

import pytest

from et2otlp.sinks.kafka import (
    KafkaOtlpProducer,
    KafkaProduceError,
    KafkaSecurity,
    KafkaSinkConfig,
    build_producer_config,
)


def _cfg(security=None, prefix=""):
    return KafkaSinkConfig(
        kafka_bootstrap_servers="broker:9092",
        topic_prefix=prefix,
        kafka_security=security or KafkaSecurity(),
    )


class _FakeMsg:
    def __init__(self, topic):
        self._topic = topic

    def topic(self):
        return self._topic


class FakeProducer:
    def __init__(self, fail=False, remaining=0):
        self.produced = []
        self._pending = []
        self._fail = fail
        self._remaining = remaining

    def produce(self, topic, value=None, callback=None):
        self.produced.append((topic, value))
        self._pending.append((topic, callback))

    def poll(self, _timeout):
        pass

    def flush(self, timeout=None):
        for topic, cb in self._pending:
            if cb is not None:
                cb("boom" if self._fail else None, _FakeMsg(topic))
        self._pending.clear()
        return self._remaining


class TestBuildProducerConfig:
    def test_plaintext_explicit(self):
        # PLAINTEXT must be requested explicitly now (SASL_SSL is the default).
        conf = build_producer_config(_cfg(KafkaSecurity(security_protocol="PLAINTEXT")))
        assert conf["security.protocol"] == "PLAINTEXT"
        assert conf["acks"] == "all"
        assert conf["enable.idempotence"] is True
        assert "sasl.mechanism" not in conf

    def test_default_security_is_sasl_ssl(self):
        # Secure-by-default: a bare KafkaSecurity() is SASL_SSL and requires a mechanism.
        assert KafkaSecurity().security_protocol == "SASL_SSL"
        with pytest.raises(ValueError):
            build_producer_config(_cfg())

    def test_sasl_ssl_scram(self):
        sec = KafkaSecurity(
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_username="u",
            sasl_password="p",
        )
        conf = build_producer_config(_cfg(sec))
        assert conf["security.protocol"] == "SASL_SSL"
        assert conf["sasl.mechanism"] == "SCRAM-SHA-512"
        assert conf["sasl.username"] == "u"
        assert conf["sasl.password"] == "p"
        assert "enable.ssl.certificate.verification" not in conf

    def test_sasl_ssl_insecure_disables_verification(self):
        sec = KafkaSecurity(
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            ssl_insecure=True,
        )
        conf = build_producer_config(_cfg(sec))
        assert conf["enable.ssl.certificate.verification"] is False

    def test_sasl_without_mechanism_raises(self):
        sec = KafkaSecurity(security_protocol="SASL_SSL")
        with pytest.raises(ValueError):
            build_producer_config(_cfg(sec))

    def test_mtls(self):
        sec = KafkaSecurity(
            security_protocol="SSL",
            ssl_ca_location="/ca.pem",
            ssl_certificate_location="/client.pem",
            ssl_key_location="/client.key",
        )
        conf = build_producer_config(_cfg(sec))
        assert conf["security.protocol"] == "SSL"
        assert conf["ssl.ca.location"] == "/ca.pem"
        assert conf["ssl.certificate.location"] == "/client.pem"
        assert conf["ssl.key.location"] == "/client.key"

    def test_kafka_debug_context(self):
        cfg = KafkaSinkConfig(
            kafka_bootstrap_servers="broker:9092",
            kafka_security=KafkaSecurity(
                security_protocol="SASL_SSL",
                sasl_mechanism="PLAIN",
                sasl_username="u",
                sasl_password="p",
            ),
            kafka_debug="broker,security",
        )
        conf = build_producer_config(cfg)
        assert conf["debug"] == "broker,security"

    def test_kafka_debug_rejects_invalid_context(self):
        cfg = KafkaSinkConfig(
            kafka_bootstrap_servers="broker:9092",
            kafka_security=KafkaSecurity(security_protocol="PLAINTEXT"),
            kafka_debug="broker,ssl",
        )
        with pytest.raises(ValueError, match="Invalid librdkafka debug context"):
            build_producer_config(cfg)


class TestProduceAll:
    def test_success_maps_signal_to_topic(self):
        cfg = _cfg(prefix="prod_")
        fake = FakeProducer()
        producer = KafkaOtlpProducer(cfg, producer=fake)
        pairs = [("logs", {"resourceLogs": []}), ("logs", {"resourceLogs": [1]})]
        count = producer.produce_all(pairs)
        assert count == 2
        assert [t for t, _ in fake.produced] == ["prod_otlp_logs", "prod_otlp_logs"]
        # payload is compact UTF-8 JSON
        assert (
            fake.produced[0][1] == json.dumps({"resourceLogs": []}, separators=(",", ":")).encode()
        )

    def test_delivery_error_raises(self):
        cfg = _cfg()
        producer = KafkaOtlpProducer(cfg, producer=FakeProducer(fail=True))
        with pytest.raises(KafkaProduceError):
            producer.produce_all([("logs", {"resourceLogs": []})])

    def test_unflushed_remaining_raises(self):
        cfg = _cfg()
        producer = KafkaOtlpProducer(cfg, producer=FakeProducer(remaining=3))
        with pytest.raises(KafkaProduceError):
            producer.produce_all([("logs", {"resourceLogs": []})])

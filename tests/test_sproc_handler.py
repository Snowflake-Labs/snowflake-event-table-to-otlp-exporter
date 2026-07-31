# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import json

from et2otlp.entrypoints import sproc_handler
from et2otlp.pipeline import RunSummary
from et2otlp.sinks.kafka import KafkaSecurity


def test_plaintext_builds_config_and_returns_summary(monkeypatch):
    captured = {}

    class FakeProducer:
        def __init__(self, cfg):
            captured["cfg"] = cfg

        def close(self):
            captured["closed"] = True

    def fake_run_once(session, cfg, producer):
        captured["run_cfg"] = cfg
        return RunSummary(consumed=5, produced_documents=2, processed_by_type={"LOG": 5})

    monkeypatch.setattr(sproc_handler, "KafkaOtlpProducer", FakeProducer)
    monkeypatch.setattr(sproc_handler, "run_once", fake_run_once)

    result = sproc_handler.main(
        session=object(),
        bootstrap_servers="b:9092",
        stream_name="DB.S.STREAM",
        audit_table="DB.S.AUDIT",
        topic_prefix="qa_",
        security_protocol="PLAINTEXT",  # explicit: SASL_SSL is now the default
    )

    kafka_cfg = captured["cfg"]
    assert kafka_cfg.kafka_bootstrap_servers == "b:9092"
    assert kafka_cfg.topic_prefix == "qa_"
    assert kafka_cfg.kafka_security.security_protocol == "PLAINTEXT"
    # The core config (stream/audit) is what run_once receives.
    assert captured["run_cfg"].stream == "DB.S.STREAM"
    assert captured["closed"] is True

    parsed = json.loads(result)
    assert parsed == {
        "consumed": 5,
        "produced_documents": 2,
        "processed_by_type": {"LOG": 5},
        "skipped_by_type": {},
    }


def test_producer_closed_even_on_failure(monkeypatch):
    captured = {}

    class FakeProducer:
        def __init__(self, cfg):
            pass

        def close(self):
            captured["closed"] = True

    def boom(session, cfg, producer):
        raise RuntimeError("kafka down")

    monkeypatch.setattr(sproc_handler, "KafkaOtlpProducer", FakeProducer)
    monkeypatch.setattr(sproc_handler, "run_once", boom)

    try:
        sproc_handler.main(
            session=object(),
            bootstrap_servers="b:9092",
            stream_name="DB.S.STREAM",
            audit_table="DB.S.AUDIT",
            security_protocol="PLAINTEXT",
        )
    except RuntimeError:
        pass

    assert captured.get("closed") is True


def test_default_security_loads_sasl_secret(monkeypatch):
    """The SASL_SSL default routes through _load_sasl_security (the bound secret)."""
    captured = {}

    class FakeProducer:
        def __init__(self, cfg):
            captured["cfg"] = cfg

        def close(self):
            pass

    def fake_load_sasl(security_protocol, sasl_mechanism):
        captured["sasl_args"] = (security_protocol, sasl_mechanism)
        return KafkaSecurity(
            security_protocol=security_protocol,
            sasl_mechanism=sasl_mechanism or "PLAIN",
            sasl_username="u",
            sasl_password="p",
        )

    monkeypatch.setattr(sproc_handler, "KafkaOtlpProducer", FakeProducer)
    monkeypatch.setattr(sproc_handler, "_load_sasl_security", fake_load_sasl)
    monkeypatch.setattr(
        sproc_handler,
        "run_once",
        lambda session, cfg, producer: RunSummary(consumed=0, produced_documents=0),
    )

    # No security_protocol arg -> the SASL_SSL default should trigger the secret load.
    sproc_handler.main(
        session=object(),
        bootstrap_servers="b:9092",
        stream_name="DB.S.STREAM",
        audit_table="DB.S.AUDIT",
    )
    assert captured["sasl_args"][0] == "SASL_SSL"
    assert captured["cfg"].kafka_security.sasl_username == "u"


def test_options_json_applies_ssl_insecure_and_kafka_debug(monkeypatch):
    captured = {}

    class FakeProducer:
        def __init__(self, cfg):
            captured["cfg"] = cfg

        def close(self):
            pass

    monkeypatch.setattr(sproc_handler, "KafkaOtlpProducer", FakeProducer)
    monkeypatch.setattr(
        sproc_handler,
        "run_once",
        lambda session, cfg, producer: RunSummary(consumed=0, produced_documents=0),
    )

    sproc_handler.main(
        session=object(),
        bootstrap_servers="b:9096",
        stream_name="DB.S.STREAM",
        audit_table="DB.S.AUDIT",
        security_protocol="PLAINTEXT",
        options='{"ssl_insecure": true, "kafka_debug": "broker,security", "client_id": "test"}',
    )
    cfg = captured["cfg"]
    assert cfg.kafka_security.ssl_insecure is True
    assert cfg.kafka_debug == "broker,security"
    assert cfg.client_id == "test"

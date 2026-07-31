# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

from et2otlp.config import Config
from et2otlp.otlp.drift import DriftPolicy
from et2otlp.sinks.kafka import KafkaSecurity, KafkaSinkConfig


def test_topic_mapping_default_prefix():
    kcfg = KafkaSinkConfig(kafka_bootstrap_servers="localhost:9092")
    assert kcfg.topic_for("logs") == "otlp_logs"
    assert kcfg.topic_for("traces") == "otlp_spans"
    assert kcfg.topic_for("metrics") == "otlp_metrics"


def test_topic_mapping_with_prefix():
    kcfg = KafkaSinkConfig(kafka_bootstrap_servers="localhost:9092", topic_prefix="prod_")
    assert kcfg.topic_for("logs") == "prod_otlp_logs"


def test_core_from_env_minimal():
    cfg = Config.from_env({"ET2OTLP_STREAM": "DB.S.STREAM", "ET2OTLP_AUDIT_TABLE": "DB.S.AUDIT"})
    assert cfg.stream == "DB.S.STREAM"
    assert cfg.poll_interval_seconds == 60


def test_kafka_sink_from_env_defaults_sasl_ssl():
    # Secure by default: an unset protocol falls back to SASL_SSL, not PLAINTEXT.
    kcfg = KafkaSinkConfig.from_env({"ET2OTLP_KAFKA_BOOTSTRAP_SERVERS": "broker:9092"})
    assert kcfg.kafka_bootstrap_servers == "broker:9092"
    assert kcfg.kafka_security.security_protocol == "SASL_SSL"


def test_kafka_sink_from_env_explicit_plaintext():
    # PLAINTEXT is opt-in (local/dev broker only).
    kcfg = KafkaSinkConfig.from_env(
        {
            "ET2OTLP_KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
            "ET2OTLP_KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
        }
    )
    assert kcfg.kafka_security.security_protocol == "PLAINTEXT"


def test_kafka_sink_from_env_sasl_ssl():
    kcfg = KafkaSinkConfig.from_env(
        {
            "ET2OTLP_KAFKA_BOOTSTRAP_SERVERS": "broker:9093",
            "ET2OTLP_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "ET2OTLP_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "ET2OTLP_KAFKA_SASL_USERNAME": "u",
            "ET2OTLP_KAFKA_SASL_PASSWORD": "p",
        }
    )
    assert kcfg.kafka_security.security_protocol == "SASL_SSL"
    assert kcfg.kafka_security.sasl_mechanism == "SCRAM-SHA-512"
    assert kcfg.kafka_security.sasl_username == "u"


def test_kafka_sink_from_env_ssl_insecure():
    kcfg = KafkaSinkConfig.from_env(
        {
            "ET2OTLP_KAFKA_BOOTSTRAP_SERVERS": "broker:9096",
            "ET2OTLP_KAFKA_SSL_INSECURE": "true",
        }
    )
    assert kcfg.kafka_security.ssl_insecure is True


def test_core_from_params_drains_once():
    cfg = Config.from_params(stream="DB.S.STREAM", audit_table="DB.S.AUDIT")
    assert cfg.poll_interval_seconds == 0


def test_kafka_sink_from_params_topic_prefix():
    kcfg = KafkaSinkConfig.from_params(kafka_bootstrap_servers="broker:9092", topic_prefix="qa_")
    assert kcfg.topic_for("logs") == "qa_otlp_logs"


def test_with_sasl_credentials_injection():
    sec = KafkaSecurity(security_protocol="SASL_SSL", sasl_mechanism="PLAIN")
    injected = sec.with_sasl_credentials("user", "secret")
    assert injected.sasl_username == "user"
    assert injected.sasl_password == "secret"
    # original unchanged (frozen dataclass)
    assert sec.sasl_username is None


def test_drift_defaults_are_prod_safe():
    cfg = Config(stream="DB.S.STREAM", audit_table="DB.S.AUDIT")
    assert cfg.drift.capture is True
    assert cfg.drift.warn is True
    assert cfg.drift.raw is False
    assert cfg.drift.strict is False


def test_from_env_drift_defaults_when_unset():
    cfg = Config.from_env({"ET2OTLP_STREAM": "DB.S.STREAM", "ET2OTLP_AUDIT_TABLE": "DB.S.AUDIT"})
    assert cfg.drift.capture is True
    assert cfg.drift.raw is False
    assert cfg.drift.strict is False


def test_from_env_drift_overrides():
    cfg = Config.from_env(
        {
            "ET2OTLP_STREAM": "DB.S.STREAM",
            "ET2OTLP_AUDIT_TABLE": "DB.S.AUDIT",
            "ET2OTLP_DRIFT_CAPTURE": "false",
            "ET2OTLP_DRIFT_RAW": "true",
            "ET2OTLP_DRIFT_STRICT": "1",
            "ET2OTLP_DRIFT_WARN": "no",
        }
    )
    assert cfg.drift.capture is False
    assert cfg.drift.raw is True
    assert cfg.drift.strict is True
    assert cfg.drift.warn is False


def test_from_params_drift_default_and_override():
    default_cfg = Config.from_params(stream="DB.S.STREAM", audit_table="DB.S.AUDIT")
    assert default_cfg.drift == DriftPolicy()

    strict_cfg = Config.from_params(
        stream="DB.S.STREAM", audit_table="DB.S.AUDIT", drift=DriftPolicy(strict=True)
    )
    assert strict_cfg.drift.strict is True

# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import logging

from et2otlp.logging_config import configure_logging, redact_producer_config


def test_redact_producer_config_masks_secrets():
    conf = {
        "bootstrap.servers": "b:9092",
        "sasl.username": "user",
        "sasl.password": "secret",
        "security.protocol": "SASL_SSL",
    }
    redacted = redact_producer_config(conf)
    assert redacted["bootstrap.servers"] == "b:9092"
    assert redacted["sasl.username"] == "***"
    assert redacted["sasl.password"] == "***"


def test_configure_logging_honors_level(monkeypatch):
    monkeypatch.setenv("ET2OTLP_LOG_LEVEL", "DEBUG")
    level = configure_logging()
    assert level == logging.DEBUG
    assert logging.getLogger().level == logging.DEBUG

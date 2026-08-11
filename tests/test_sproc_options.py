# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest

from et2otlp.sproc_options import apply_sproc_options, parse_sproc_options
from et2otlp.sinks.kafka import KafkaSecurity


def test_parse_sproc_options_empty():
    assert parse_sproc_options(None) == {}
    assert parse_sproc_options("") == {}
    assert parse_sproc_options("{}") == {}


def test_parse_sproc_options_invalid_json():
    with pytest.raises(ValueError, match="valid JSON"):
        parse_sproc_options("{not json")


def test_parse_sproc_options_must_be_object():
    with pytest.raises(ValueError, match="JSON object"):
        parse_sproc_options("[]")


def test_apply_sproc_options_ssl_insecure_and_debug():
    base = KafkaSecurity(security_protocol="SASL_SSL", sasl_mechanism="PLAIN")
    tune = apply_sproc_options(
        base,
        '{"ssl_insecure": true, "kafka_debug": "broker,security,protocol", "client_id": "dev"}',
    )
    assert tune.security.ssl_insecure is True
    assert tune.kafka_debug == "broker,security,protocol"
    assert tune.client_id == "dev"


def test_apply_sproc_options_mtls_paths():
    base = KafkaSecurity(security_protocol="SSL")
    tune = apply_sproc_options(
        base,
        '{"ssl_ca_location": "/secrets/ca.pem", "ssl_certificate_location": "/secrets/client.pem"}',
    )
    assert tune.security.ssl_ca_location == "/secrets/ca.pem"
    assert tune.security.ssl_certificate_location == "/secrets/client.pem"

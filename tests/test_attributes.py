# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt

import pytest

from et2otlp.otlp.attributes import to_any_value, to_key_values, to_unix_nano


class TestToUnixNano:
    def test_none(self):
        assert to_unix_nano(None) is None

    def test_naive_datetime_treated_as_utc(self):
        # 1970-01-01T00:00:01.000001 UTC -> 1s + 1us = 1_000_001_000 ns
        ts = dt.datetime(1970, 1, 1, 0, 0, 1, 1)
        assert to_unix_nano(ts) == "1000001000"

    def test_returns_string(self):
        ts = dt.datetime(2026, 6, 22, 12, 0, 0)
        result = to_unix_nano(ts)
        assert isinstance(result, str)

    def test_microsecond_precision_no_float_rounding(self):
        # A timestamp whose microseconds would lose precision via float math.
        ts = dt.datetime(2026, 1, 1, 0, 0, 0, 123456)
        expected_seconds = int((ts.replace(tzinfo=dt.timezone.utc)).timestamp())
        expected = str(expected_seconds * 1_000_000_000 + 123456 * 1000)
        assert to_unix_nano(ts) == expected

    def test_aware_datetime(self):
        ts = dt.datetime(1970, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        assert to_unix_nano(ts) == "0"

    def test_non_datetime_raises(self):
        with pytest.raises(TypeError):
            to_unix_nano("2026-01-01")


class TestToAnyValue:
    def test_bool_before_int(self):
        assert to_any_value(True) == {"boolValue": True}
        assert to_any_value(False) == {"boolValue": False}

    def test_int_as_string(self):
        assert to_any_value(42) == {"intValue": "42"}
        assert to_any_value(-7) == {"intValue": "-7"}

    def test_float(self):
        assert to_any_value(3.5) == {"doubleValue": 3.5}

    def test_string(self):
        assert to_any_value("hi") == {"stringValue": "hi"}

    def test_none_is_empty_string(self):
        assert to_any_value(None) == {"stringValue": ""}

    def test_nested_dict(self):
        result = to_any_value({"a": 1, "b": "x"})
        assert result == {
            "kvlistValue": {
                "values": [
                    {"key": "a", "value": {"intValue": "1"}},
                    {"key": "b", "value": {"stringValue": "x"}},
                ]
            }
        }

    def test_list(self):
        result = to_any_value([1, "x", True])
        assert result == {
            "arrayValue": {
                "values": [
                    {"intValue": "1"},
                    {"stringValue": "x"},
                    {"boolValue": True},
                ]
            }
        }

    def test_bytes(self):
        result = to_any_value(b"\x00\x01")
        assert result == {"bytesValue": "AAE="}


class TestToKeyValues:
    def test_none_and_empty(self):
        assert to_key_values(None) == []
        assert to_key_values({}) == []

    def test_omits_none_values(self):
        result = to_key_values({"a": 1, "b": None, "c": "x"})
        keys = [kv["key"] for kv in result]
        assert keys == ["a", "c"]

    def test_full_conversion(self):
        result = to_key_values({"code.lineno": 149, "thread.name": "main"})
        assert result == [
            {"key": "code.lineno", "value": {"intValue": "149"}},
            {"key": "thread.name", "value": {"stringValue": "main"}},
        ]

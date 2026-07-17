# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt

from et2otlp.otlp.router import route


def _log_row(msg="m", record_type="LOG"):
    return {
        "TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
        "OBSERVED_TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
        "RECORD_TYPE": record_type,
        "RECORD": {"severity_text": "INFO"},
        "RECORD_ATTRIBUTES": {},
        "RESOURCE_ATTRIBUTES": {"snow.database.name": "A"},
        "SCOPE": {"name": "s"},
        "TRACE": None,
        "VALUE": msg,
    }


def test_routes_logs_to_logs_signal():
    result = route([_log_row("a"), _log_row("b")])
    assert result.processed_by_type == {"LOG": 2}
    assert result.skipped_by_type == {}
    assert all(sig == "logs" for sig, _ in result.documents)
    assert result.total_documents == 1  # same resource -> one document


def test_all_signals_processed():
    rows = [
        _log_row("a", "LOG"),
        _log_row("e", "EVENT"),
        _log_row("s", "SPAN"),
        _log_row("se", "SPAN_EVENT"),
    ]
    result = route(rows)
    assert result.processed_by_type == {"LOG": 1, "EVENT": 1, "SPAN": 1, "SPAN_EVENT": 1}
    assert result.skipped_by_type == {}
    signals = {sig for sig, _ in result.documents}
    assert signals == {"logs", "traces"}


def test_skips_unknown_types_without_raising():
    rows = [_log_row("a", "LOG"), _log_row("x", "MYSTERY_TYPE")]
    result = route(rows)
    assert result.processed_by_type == {"LOG": 1}
    assert result.skipped_by_type == {"MYSTERY_TYPE": 1}


def test_empty_batch():
    result = route([])
    assert result.documents == []
    assert result.processed_by_type == {}
    assert result.skipped_by_type == {}

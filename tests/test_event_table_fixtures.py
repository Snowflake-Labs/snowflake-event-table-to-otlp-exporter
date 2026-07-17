# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Golden-snapshot tests: raw Event Table fixtures -> routed OTLP documents.

Each ``fixtures/event_table/<name>.input.json`` is run through the production
normalization + routing path; the resulting OTLP document is compared to
``fixtures/golden/<name>.golden.json`` -- a single OTLP/JSON request object
(``Export<Signal>ServiceRequest``), the canonical per-message unit the collector
kafkareceiver expects. See ``fixtures/README.md`` for the format rationale. The
expected Kafka signal per fixture is asserted separately so the goldens stay
pure OTLP. Regenerate the goldens with
``UPDATE_GOLDEN=1 uv run pytest tests/test_event_table_fixtures.py``.
"""

import pytest

from et2otlp.otlp.router import route

from ._fixtures import check_golden, load_event_table_rows

# fixture name -> expected OTLP signal (Kafka topic bucket).
CASES = {
    "log": "logs",
    "event": "logs",
    "span": "traces",
    "span_event": "traces",
    "span_full": "traces",
    "metric_gauge": "metrics",
    "metric_sum": "metrics",
    "metric_histogram": "metrics",
    "metric_exponential_histogram": "metrics",
    "metric_summary": "metrics",
    "trace_span_with_event": "traces",
}


@pytest.mark.parametrize("name,expected_signal", CASES.items())
def test_fixture_routes_to_golden(name, expected_signal):
    rows = load_event_table_rows(name)
    result = route(rows)

    # Signal routing is asserted here (not stored in the golden) so the golden
    # file stays a pure OTLP request object.
    assert {signal for signal, _ in result.documents} == {expected_signal}

    # Each fixture is a single resource, so it yields exactly one OTLP document
    # (one Kafka message). Store that bare object as the golden.
    assert len(result.documents) == 1
    document = result.documents[0][1]
    check_golden(document, name)


@pytest.mark.parametrize("name,expected_signal", CASES.items())
def test_fixture_output_is_valid_otlp(name, expected_signal):
    """Every routed fixture document must be structurally valid OTLP/JSON.

    Skipped when opentelemetry-proto (dev-only) is unavailable. This is what proves
    the new metric value shapes (histogram/exp/summary) and span links parse against
    the real proto schema, not just against a hand-authored golden.
    """
    pytest.importorskip("opentelemetry.proto.collector.logs.v1")
    from tests._otlp_spec import assert_valid_otlp

    document = route(load_event_table_rows(name)).documents[0][1]
    assert_valid_otlp(document, expected_signal)

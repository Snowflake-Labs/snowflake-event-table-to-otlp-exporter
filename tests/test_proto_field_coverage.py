# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Completeness audit: every OTLP proto field is either emitted or allowlisted.

For each OTLP message we care about, this enumerates the proto field names (via the
``opentelemetry-proto`` descriptors) and asserts each one is classified in
``COVERAGE`` as either ``EMITTED`` (the transform produces it) or an explicit reason
for not producing it. This turns "did we miss a field?" into a failing test, and it
needs no live Snowflake connection, so it runs in CI.

When ``opentelemetry-proto`` adds/removes a field, this test fails until the new
field is classified -- which is exactly the drift signal we want at build time.
Runtime drift (Snowflake emitting a RECORD key we do not map) is handled separately
by the capture policy in ``otlp/drift.py``.

The ``COVERAGE`` / ``_MESSAGES`` maps live in ``tests/_otlp_coverage.py`` as a single
shared source of truth.
"""

from __future__ import annotations

import pytest

from tests._otlp_coverage import (
    ALLOWED_REASONS,
    COVERAGE,
    EMITTED,
    _MESSAGES,
    proto_fields,
)

from et2otlp.otlp.schemas import log as log_schema
from et2otlp.otlp.schemas import metric as metric_schema
from et2otlp.otlp.schemas import trace as trace_schema


@pytest.mark.parametrize("name", sorted(_MESSAGES))
def test_every_proto_field_is_classified(name):
    fields = proto_fields(_MESSAGES[name])
    classified = set(COVERAGE[name])
    missing = fields - classified
    stale = classified - fields
    assert not missing, f"{name}: unclassified OTLP field(s): {sorted(missing)}"
    assert not stale, f"{name}: coverage lists non-existent field(s): {sorted(stale)}"


@pytest.mark.parametrize("name", sorted(_MESSAGES))
def test_classifications_are_valid(name):
    for field, verdict in COVERAGE[name].items():
        assert verdict == EMITTED or verdict in ALLOWED_REASONS, (
            f"{name}.{field}: invalid classification {verdict!r}"
        )


def _schema_dest_leaves() -> set[str]:
    specs = [
        *metric_schema.METRIC_META_SPECS,
        *metric_schema.HISTOGRAM_VALUE_SPECS,
        *metric_schema.EXP_HISTOGRAM_VALUE_SPECS,
        *metric_schema.SUMMARY_VALUE_SPECS,
        *trace_schema.SPAN_SPECS,
        *trace_schema.SPAN_LINK_SPECS,
        *trace_schema.SPAN_EVENT_SPECS,
        *log_schema.LOG_SPECS,
        *log_schema.EVENT_SPECS,
    ]
    return {spec.dest[-1] for spec in specs}


def test_schema_dest_leaves_are_classified_emitted():
    """Every leaf a schema writes must be classified EMITTED somewhere in COVERAGE."""
    emitted = {
        field
        for fields in COVERAGE.values()
        for field, verdict in fields.items()
        if verdict == EMITTED
    }
    unaccounted = _schema_dest_leaves() - emitted
    assert not unaccounted, (
        f"schema emits fields not marked EMITTED in COVERAGE: {sorted(unaccounted)}"
    )

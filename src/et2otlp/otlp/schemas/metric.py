# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Declarative schema for METRIC records.

Last verified against live ingest behavior on 2026-07-17.

A metric RECORD carries a nested ``metric`` descriptor plus type-discriminating
fields (``metric_type``, ``value_type``, and for sums ``aggregation_temporality`` /
``is_monotonic``). The top-level VALUE column holds the measurement: a scalar for
gauge/sum, or a nested object for histogram / exponential_histogram / summary.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .._schema import FieldSpec
from . import encoders as enc

# --- metric-level fields (source: RECORD) -----------------------------------

METRIC_META_SPECS: list[FieldSpec] = [
    FieldSpec(("metric", "name"), ("name",), str),
    FieldSpec(("metric", "description"), ("description",), str),
    FieldSpec(("metric", "unit"), ("unit",), str),
]

# RECORD keys consumed outside the meta specs (discriminators / sum-only fields),
# so drift detection does not flag them as unknown.
METRIC_CONSUMED_KEYS: set[tuple[str, ...]] = {
    ("metric_type",),
    ("value_type",),
    ("aggregation_temporality",),
    ("is_monotonic",),
}

# --- datapoint value specs (source: VALUE object, dest: datapoint) ----------

HISTOGRAM_VALUE_SPECS: list[FieldSpec] = [
    FieldSpec(("count",), ("count",), enc.int64_str),
    FieldSpec(("sum",), ("sum",), float),
    FieldSpec(("min",), ("min",), float),
    FieldSpec(("max",), ("max",), float),
    FieldSpec(("bucket_counts",), ("bucketCounts",), enc.uint64_str_list, omit_when_empty=False),
    FieldSpec(("explicit_bounds",), ("explicitBounds",), enc.double_list, omit_when_empty=False),
    FieldSpec(("flags",), ("flags",), enc.to_int, omit_when_empty=False),
]

EXP_HISTOGRAM_VALUE_SPECS: list[FieldSpec] = [
    FieldSpec(("count",), ("count",), enc.int64_str),
    FieldSpec(("sum",), ("sum",), float),
    FieldSpec(("scale",), ("scale",), enc.to_int, omit_when_empty=False),
    FieldSpec(("zero_count",), ("zeroCount",), enc.int64_str, omit_when_empty=False),
    FieldSpec(("positive", "offset"), ("positive", "offset"), enc.to_int, omit_when_empty=False),
    FieldSpec(
        ("positive", "bucket_counts"),
        ("positive", "bucketCounts"),
        enc.uint64_str_list,
        omit_when_empty=False,
    ),
    FieldSpec(("negative", "offset"), ("negative", "offset"), enc.to_int, omit_when_empty=False),
    FieldSpec(
        ("negative", "bucket_counts"),
        ("negative", "bucketCounts"),
        enc.uint64_str_list,
        omit_when_empty=False,
    ),
    FieldSpec(("min",), ("min",), float),
    FieldSpec(("max",), ("max",), float),
    FieldSpec(("zero_threshold",), ("zeroThreshold",), float, omit_when_empty=False),
    FieldSpec(("flags",), ("flags",), enc.to_int, omit_when_empty=False),
]

# Summary quantile_values[] is a repeated sub-message built imperatively (see
# metrics.py); these are the scalar summary fields.
SUMMARY_VALUE_SPECS: list[FieldSpec] = [
    FieldSpec(("count",), ("count",), enc.int64_str),
    FieldSpec(("sum",), ("sum",), float, omit_when_empty=False),
    FieldSpec(("flags",), ("flags",), enc.to_int, omit_when_empty=False),
]


@dataclass(frozen=True)
class MetricKind:
    """How one ``metric_type`` maps: which OTLP container and datapoint shape."""

    container: str  # OTLP JSON key: gauge/sum/histogram/exponentialHistogram/summary
    has_temporality: bool = False
    has_monotonic: bool = False
    value_kind: str = "number"  # number | histogram | exponential_histogram | summary
    value_specs: list[FieldSpec] = field(default_factory=list)


METRIC_KINDS: dict[str, MetricKind] = {
    "gauge": MetricKind(container="gauge", value_kind="number"),
    "sum": MetricKind(
        container="sum", has_temporality=True, has_monotonic=True, value_kind="number"
    ),
    "histogram": MetricKind(
        container="histogram",
        has_temporality=True,
        value_kind="histogram",
        value_specs=HISTOGRAM_VALUE_SPECS,
    ),
    "exponential_histogram": MetricKind(
        container="exponentialHistogram",
        has_temporality=True,
        value_kind="exponential_histogram",
        value_specs=EXP_HISTOGRAM_VALUE_SPECS,
    ),
    "summary": MetricKind(
        container="summary",
        value_kind="summary",
        value_specs=SUMMARY_VALUE_SPECS,
    ),
}

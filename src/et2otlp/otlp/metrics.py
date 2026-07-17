# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Transform Event Table ``METRIC`` rows into OTLP metrics.

One event-table row is one datapoint. Rows are grouped by resource -> scope ->
(metric name + type); each metric carries the OTLP container for its type
(``gauge``/``sum``/``histogram``/``exponentialHistogram``/``summary``) with one
datapoint per row. Field mapping is driven by ``schemas/metric.py``; the structural
grouping by ``_grouping.py``.

Returned documents are complete OTLP ``MetricsData`` payloads shaped as
``{"resourceMetrics": [<one resource>]}`` for the ``otlp_metrics`` topic.
"""

from __future__ import annotations

from typing import Any

from ._grouping import build_documents
from ._schema import SchemaContext, apply_specs, capture_unmapped
from .attributes import as_obj, col, to_any_value, to_key_values, to_unix_nano
from .drift import DEFAULT_DRIFT
from .schemas import metric as schema
from .schemas import encoders as enc

# Attribute keys used to carry a BOOLEAN metric value, which has no native OTLP
# NumberDataPoint representation (only asInt/asDouble exist).
_BOOL_VALUE_TYPE_KEY = "et2otlp.value_type"
_BOOL_VALUE_KEY = "et2otlp.value"


def _number_value(dp: dict[str, Any], value: Any, value_type: str) -> list[dict[str, Any]]:
    """Write the scalar datapoint value per ``value_type`` (gauge/sum).

    Returns any extra datapoint attributes to attach. The declared ``value_type`` is
    authoritative (``INT`` -> ``asInt``, ``DOUBLE`` -> ``asDouble``); the Python type
    is only a fallback when ``value_type`` is absent/unknown. ``EMPTY`` or a null
    value emits no value oneof (not a fabricated 0). ``BOOLEAN`` has no OTLP numeric
    representation, so it emits no numeric value and is carried on attributes.
    """
    vt = value_type.upper()
    if vt == "BOOLEAN":
        attrs: list[dict[str, Any]] = [
            {"key": _BOOL_VALUE_TYPE_KEY, "value": {"stringValue": "BOOLEAN"}}
        ]
        if value is not None:
            attrs.append({"key": _BOOL_VALUE_KEY, "value": to_any_value(value)})
        return attrs
    if vt == "EMPTY" or value is None:
        return []
    if vt == "INT":
        dp["asInt"] = str(int(value))
    elif vt == "DOUBLE":
        dp["asDouble"] = float(value)
    elif isinstance(value, float):
        dp["asDouble"] = float(value)
    else:
        dp["asInt"] = str(int(value))
    return []


def _datapoint_common(row: dict[str, Any]) -> dict[str, Any]:
    dp: dict[str, Any] = {}
    ts = to_unix_nano(col(row, "TIMESTAMP"))
    if ts is not None:
        dp["timeUnixNano"] = ts
    # Ingest writes start_timestamp for every metric datapoint (including gauges),
    # so emit it whenever the column is present.
    start = to_unix_nano(col(row, "START_TIMESTAMP"))
    if start is not None:
        dp["startTimeUnixNano"] = start
    return dp


def _summary_quantiles(value: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for q in value.get("quantile_values") or []:
        if not isinstance(q, dict):
            continue
        out.append({"quantile": float(q.get("quantile", 0.0)), "value": float(q.get("value", 0.0))})
    return out


def _datapoint(
    row: dict[str, Any], record: dict[str, Any], kind: schema.MetricKind, ctx: SchemaContext
) -> dict[str, Any]:
    dp = _datapoint_common(row)

    extra_attrs: list[dict[str, Any]] = []
    if kind.value_kind == "number":
        extra_attrs = _number_value(dp, col(row, "VALUE"), str(record.get("value_type", "")))
    else:
        value = as_obj(col(row, "VALUE"))
        apply_specs(kind.value_specs, value, dp)
        if kind.value_kind == "summary":
            quantiles = _summary_quantiles(value)
            if quantiles:
                dp["quantileValues"] = quantiles

    attributes = to_key_values(as_obj(col(row, "RECORD_ATTRIBUTES")))
    attributes += extra_attrs
    consumed = set(schema.METRIC_CONSUMED_KEYS)
    for spec in schema.METRIC_META_SPECS:
        consumed.add(spec.source)
    attributes += capture_unmapped(
        record, consumed, signal="metrics", policy=ctx.policy, reporter=ctx.reporter
    )
    if attributes:
        dp["attributes"] = attributes
    return dp


def _new_metric(record: dict[str, Any], kind: schema.MetricKind) -> dict[str, Any]:
    metric: dict[str, Any] = {}
    apply_specs(schema.METRIC_META_SPECS, record, metric)
    metric.setdefault("name", "")
    container: dict[str, Any] = {"dataPoints": []}
    # Emit these only when the row actually carries them; do not fabricate an
    # OTLP/SDK default (e.g. CUMULATIVE) for an absent field.
    if kind.has_temporality:
        temporality = record.get("aggregation_temporality")
        if temporality is not None:
            container["aggregationTemporality"] = enc.aggregation_temporality(temporality)
    if kind.has_monotonic:
        is_monotonic = record.get("is_monotonic")
        if is_monotonic is not None:
            container["isMonotonic"] = bool(is_monotonic)
    metric[kind.container] = container
    return metric


def _build_metrics(ctx: SchemaContext):
    def build(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        metrics: dict[str, tuple[dict[str, Any], schema.MetricKind]] = {}
        for row in rows:
            record = as_obj(col(row, "RECORD"))
            metric_type = str(record.get("metric_type", "gauge")).lower()
            kind = schema.METRIC_KINDS.get(metric_type)
            if kind is None:
                # Unknown metric_type: fall back to gauge container but keep the
                # datapoint value scalar; the unknown type is captured via drift.
                kind = schema.METRIC_KINDS["gauge"]
            name = ""
            metric_obj = record.get("metric")
            if isinstance(metric_obj, dict):
                name = str(metric_obj.get("name") or "")
            key = f"{name}:{metric_type}"

            entry = metrics.get(key)
            if entry is None:
                entry = (_new_metric(record, kind), kind)
                metrics[key] = entry
            metric, kind = entry
            metric[kind.container]["dataPoints"].append(_datapoint(row, record, kind, ctx))
        return [m for m, _ in metrics.values()]

    return build


def build_metric_documents(
    rows: list[dict[str, Any]], ctx: SchemaContext | None = None
) -> list[dict[str, Any]]:
    """Group METRIC rows into OTLP documents, one per resource."""
    ctx = ctx or SchemaContext(policy=DEFAULT_DRIFT, signal="metrics")
    return build_documents(
        rows,
        resource_key="resourceMetrics",
        scope_key="scopeMetrics",
        items_key="metrics",
        build_items=_build_metrics(ctx),
    )

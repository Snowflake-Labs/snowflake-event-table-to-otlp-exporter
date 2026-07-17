# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Route Event Table rows by ``RECORD_TYPE`` to per-signal OTLP documents.

Rows are grouped by OTLP *signal* (not by record type) before transforming, so
related record types are handled together:

* logs    <- LOG (log messages) + EVENT (lifecycle/refresh events)
* traces  <- SPAN + SPAN_EVENT (span events nested into their parent span)
* metrics <- METRIC

Unrecognized record types have no OTLP mapping and no topic, so they are skipped --
but loudly: each is counted and logged (first-seen) via the ``DriftReporter``, since
skipping is an accepted (but real) data loss for a wholly new signal type.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from ..config import SIGNAL_LOGS, SIGNAL_METRICS, SIGNAL_TRACES
from ._schema import SchemaContext
from .drift import DEFAULT_DRIFT, DriftPolicy, DriftReporter
from .events import build_event_documents
from .logs import build_log_documents
from .metrics import build_metric_documents
from .traces import build_trace_documents

# RECORD_TYPE -> OTLP signal (used for topic routing + bucketing).
SIGNAL_BY_RECORD_TYPE: dict[str, str] = {
    "LOG": SIGNAL_LOGS,
    "EVENT": SIGNAL_LOGS,
    "SPAN": SIGNAL_TRACES,
    "SPAN_EVENT": SIGNAL_TRACES,
    "METRIC": SIGNAL_METRICS,
}


@dataclass
class RouteResult:
    """Outcome of routing a batch of rows."""

    # (signal, otlp_document) pairs, ready for topic mapping + serialization.
    documents: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    processed_by_type: dict[str, int] = field(default_factory=dict)
    skipped_by_type: dict[str, int] = field(default_factory=dict)
    reporter: DriftReporter | None = None

    @property
    def total_documents(self) -> int:
        return len(self.documents)


def _record_type(row: dict[str, Any]) -> str:
    rt = row.get("RECORD_TYPE", row.get("record_type"))
    return str(rt).upper() if rt is not None else ""


def _logs_signal_documents(rows: list[dict[str, Any]], ctx: SchemaContext) -> list[dict[str, Any]]:
    """Logs signal carries two record types with different shapes."""
    log_rows = [r for r in rows if _record_type(r) == "LOG"]
    event_rows = [r for r in rows if _record_type(r) == "EVENT"]
    docs = build_log_documents(log_rows, ctx) if log_rows else []
    if event_rows:
        docs = docs + build_event_documents(event_rows, ctx)
    return docs


def route(rows: list[dict[str, Any]], policy: DriftPolicy = DEFAULT_DRIFT) -> RouteResult:
    """Bucket rows by signal and transform each bucket to OTLP documents."""
    by_signal: dict[str, list[dict[str, Any]]] = defaultdict(list)
    reporter = DriftReporter()
    result = RouteResult(reporter=reporter)

    for row in rows:
        record_type = _record_type(row)
        signal = SIGNAL_BY_RECORD_TYPE.get(record_type)
        if signal is None:
            result.skipped_by_type[record_type] = result.skipped_by_type.get(record_type, 0) + 1
            reporter.record_unknown_type(record_type, warn=policy.warn)
            continue
        by_signal[signal].append(row)
        result.processed_by_type[record_type] = result.processed_by_type.get(record_type, 0) + 1

    transforms = {
        SIGNAL_LOGS: _logs_signal_documents,
        SIGNAL_TRACES: build_trace_documents,
        SIGNAL_METRICS: build_metric_documents,
    }

    for signal, signal_rows in by_signal.items():
        ctx = SchemaContext(policy=policy, reporter=reporter, signal=signal)
        for document in transforms[signal](signal_rows, ctx):
            result.documents.append((signal, document))

    return result

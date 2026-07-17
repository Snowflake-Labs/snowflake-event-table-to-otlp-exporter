# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Portable core: read stream -> transform -> produce -> advance offset.

``run_once`` is identical in both runtimes (local runner and Snowpark stored
proc). It ties the Snowflake stream-offset advance to Kafka delivery inside one
explicit transaction:

    gate (SYSTEM$STREAM_HAS_DATA)
      -> BEGIN
      -> read stream
      -> route to OTLP JSON
      -> produce + flush to Kafka   (raises on any delivery failure)
      -> advance offset (DML consuming stream)
      -> COMMIT                     (ROLLBACK + re-raise on any error)

If anything fails before COMMIT, the offset does not advance and the same rows
are retried on the next run (at-least-once). Neither runtime invokes this inside
an *outer* explicit transaction, so BEGIN/COMMIT here own the scope.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .config import Config
from .otlp.router import route
from .sinks.base import Sink
from .snowflake_io import SnowflakeIO


@dataclass
class RunSummary:
    consumed: int = 0
    produced_documents: int = 0
    processed_by_type: dict[str, int] = field(default_factory=dict)
    skipped_by_type: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "consumed": self.consumed,
            "produced_documents": self.produced_documents,
            "processed_by_type": self.processed_by_type,
            "skipped_by_type": self.skipped_by_type,
        }


def run_once(
    session: Any,
    cfg: Config,
    producer: Sink,
    io: SnowflakeIO | None = None,
) -> RunSummary:
    """Drain the current stream delta to Kafka exactly once (transactionally)."""
    io = io or SnowflakeIO(session)

    # Cheap gate: skip the whole transaction when there is nothing to do.
    if not io.stream_has_data(cfg.stream):
        return RunSummary()

    io.begin()
    try:
        rows = io.read_stream(cfg.stream)
        routed = route(rows, cfg.drift)

        produced = 0
        if routed.documents:
            produced = producer.produce_all(routed.documents)

        # Advance the offset (and audit) only after Kafka delivery succeeded.
        io.advance_offset(cfg.stream, cfg.audit_table)
        io.commit()
    except Exception:
        io.rollback()
        raise

    return RunSummary(
        consumed=len(rows),
        produced_documents=produced,
        processed_by_type=routed.processed_by_type,
        skipped_by_type=routed.skipped_by_type,
    )

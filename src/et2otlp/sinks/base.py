# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Destination-agnostic sink protocol for routed OTLP documents.

The transform layer (``otlp.route``) produces generic ``(signal, document)`` pairs
with no knowledge of the destination. A ``Sink`` is preconfigured with its own
delivery config and does any signal-based routing internally, so ``pipeline.run_once``
depends only on this interface -- adding a new destination is a new ``sinks/`` module
implementing ``Sink``, with no core changes. ``KafkaOtlpProducer`` satisfies it.
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Sink(Protocol):
    """A delivery target for routed OTLP documents.

    ``produce_all`` must deliver every ``(signal, document)`` pair and block until
    delivery is confirmed, raising on any failure so the caller can abort the
    transaction (this is what preserves at-least-once with the stream-offset advance).
    """

    def produce_all(self, pairs: list[tuple[str, dict[str, Any]]]) -> int: ...

    def close(self) -> None: ...

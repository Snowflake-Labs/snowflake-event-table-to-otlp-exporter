# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Runtime schema-drift handling for the Event Table -> OTLP transform.

Snowflake OTLP ingest behavior can change across releases, so the transform can
encounter RECORD keys (or whole RECORD_TYPEs) that this code does not yet map.
Two levels of drift are handled with deliberately different guarantees:

* **Field-level drift** (a new key inside a *known* record type) is LOSSLESS by
  default: the unmapped key is captured into OTLP attributes under a namespaced
  prefix (``et2otlp.unmapped.<path>``) so no data is lost between an ingest
  change and the eventual code fix.
* **Signal-level drift** (a wholly new ``RECORD_TYPE``) has no OTLP mapping and no
  topic to route to, so it is skipped -- but loudly (see ``router``).

``DriftPolicy`` selects the behavior; ``DriftReporter`` accumulates counts and
emits a first-seen log per path so log volume rides the metric, not the log.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field

_log = logging.getLogger("et2otlp.otlp.drift")


class UnknownFieldError(RuntimeError):
    """Raised in ``strict`` mode when an unmapped RECORD field is encountered."""


@dataclass(frozen=True)
class DriftPolicy:
    """How to treat RECORD fields that the schema does not map.

    * ``capture`` -- stash unmapped fields into OTLP attributes (lossless). This
      is the recommended production default.
    * ``warn`` -- count each unmapped ``(signal, path)`` and log it the first time
      it is seen.
    * ``raw`` -- additionally attach the entire original RECORD as a single
      ``et2otlp.record.raw`` JSON-string attribute (debug aid; larger payload).
    * ``strict`` -- raise ``UnknownFieldError`` instead of capturing. Intended for
      a canary/dev environment, never a production default (it aborts the drain).
    """

    capture: bool = True
    warn: bool = True
    raw: bool = False
    strict: bool = False
    unmapped_prefix: str = "et2otlp.unmapped."
    raw_key: str = "et2otlp.record.raw"


# Module default used when a caller does not supply one.
DEFAULT_DRIFT = DriftPolicy()


@dataclass
class DriftReporter:
    """Accumulates unknown-field / unknown-record-type observations.

    Kept separate from ``DriftPolicy`` (which is frozen config) so it can carry
    mutable counters. A fresh reporter can be injected in tests to assert on the
    counts; ``route`` creates one per call and exposes it on the result.
    """

    field_counts: Counter = field(default_factory=Counter)
    record_type_counts: Counter = field(default_factory=Counter)
    _seen_fields: set = field(default_factory=set)
    _seen_types: set = field(default_factory=set)

    def record_unknown_field(self, signal: str, path: str, *, warn: bool) -> None:
        key = (signal, path)
        self.field_counts[key] += 1
        if warn and key not in self._seen_fields:
            self._seen_fields.add(key)
            _log.warning("unmapped %s RECORD field %r captured to attributes", signal, path)

    def record_unknown_type(self, record_type: str, *, warn: bool = True) -> None:
        self.record_type_counts[record_type] += 1
        if warn and record_type not in self._seen_types:
            self._seen_types.add(record_type)
            _log.warning(
                "unknown RECORD_TYPE %r has no OTLP mapping; rows skipped (data loss)",
                record_type,
            )

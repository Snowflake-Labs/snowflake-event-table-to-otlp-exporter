# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Declarative field-mapping engine for OTLP reconstruction.

A ``FieldSpec`` maps one source path (into a Snowflake RECORD/VALUE object) to one
dest path (into an OTLP JSON object), with an optional value encoder. ``apply_specs``
walks a list of specs, handling nesting on *both* sides via path tuples, and reports
which source paths it consumed so callers can detect schema drift (unmapped keys).

This keeps the per-signal schemas (``otlp/schemas/*.py``) as plain data and confines
all traversal/encoding mechanics here. Structural grouping (resource -> scope -> item)
lives in ``otlp/_grouping.py``; this module is only about leaf field mapping.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .attributes import to_any_value
from .drift import DEFAULT_DRIFT, DriftPolicy, DriftReporter, UnknownFieldError


def _identity(value: Any) -> Any:
    return value


@dataclass(frozen=True)
class FieldSpec:
    """One source-path -> dest-path mapping with an optional value encoder.

    * ``source`` -- path tuple into the source object (e.g. ``("metric", "name")``).
    * ``dest`` -- path tuple into the OTLP output object (e.g. ``("sum",
      "aggregationTemporality")``). Intermediate dicts are created lazily, so
      several specs can cooperate on the same nested object.
    * ``encode`` -- value transform (enum map, int64-as-string, etc.).
    * ``omit_when_empty`` -- when True (default), a ``None``/``""`` value (before or
      after encoding) is dropped rather than written, keeping the payload clean.
      Set False for fields ingest writes unconditionally.
    """

    source: tuple[str, ...]
    dest: tuple[str, ...]
    encode: Callable[[Any], Any] = _identity
    omit_when_empty: bool = True


def read_path(source: Any, path: tuple[str, ...]) -> Any:
    """Walk ``path`` into a nested dict, returning None if any hop is missing."""
    node = source
    for key in path:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
        if node is None:
            return None
    return node


def write_path(out: dict[str, Any], path: tuple[str, ...], value: Any) -> None:
    """Set ``value`` at ``path``, creating intermediate dicts as needed."""
    node = out
    for key in path[:-1]:
        nxt = node.get(key)
        if not isinstance(nxt, dict):
            nxt = {}
            node[key] = nxt
        node = nxt
    node[path[-1]] = value


def _is_empty(value: Any) -> bool:
    return value is None or value == ""


def apply_specs(
    specs: list[FieldSpec], source: dict[str, Any], out: dict[str, Any]
) -> set[tuple[str, ...]]:
    """Apply ``specs`` mapping ``source`` into ``out``; return consumed source paths.

    A spec's source path is counted as consumed whenever the source *contains* that
    path (even if the value is omitted from the output), so drift detection does not
    flag a present-but-empty optional field as "unknown".
    """
    consumed: set[tuple[str, ...]] = set()
    for spec in specs:
        raw = read_path(source, spec.source)
        if raw is not None:
            consumed.add(spec.source)
        if raw is None and spec.omit_when_empty:
            continue
        encoded = spec.encode(raw) if raw is not None else raw
        if spec.omit_when_empty and _is_empty(encoded):
            continue
        write_path(out, spec.dest, encoded)
    return consumed


def flatten_paths(obj: Any, prefix: tuple[str, ...] = ()) -> set[tuple[str, ...]]:
    """Enumerate leaf paths of a nested dict (lists/scalars are leaves)."""
    out: set[tuple[str, ...]] = set()
    if isinstance(obj, dict) and obj:
        for key, value in obj.items():
            out |= flatten_paths(value, prefix + (str(key),))
    else:
        if prefix:
            out.add(prefix)
    return out


def _has_prefix(path: tuple[str, ...], prefixes: set[tuple[str, ...]]) -> bool:
    return any(path[: len(p)] == p for p in prefixes)


def capture_unmapped(
    record: dict[str, Any],
    consumed: set[tuple[str, ...]],
    *,
    signal: str,
    ignore: set[tuple[str, ...]] | None = None,
    policy: DriftPolicy = DEFAULT_DRIFT,
    reporter: DriftReporter | None = None,
) -> list[dict[str, Any]]:
    """Return OTLP KeyValue attributes for RECORD keys not consumed by the schema.

    Field-level drift is lossless by default: each unmapped leaf becomes an
    attribute ``<prefix><dotted.path>``. In ``strict`` mode this raises instead.
    Paths under ``ignore`` (e.g. discriminator keys handled outside the specs) are
    treated as consumed.
    """
    ignore = ignore or set()
    leftover = sorted(
        p
        for p in flatten_paths(record)
        if p not in consumed and not _has_prefix(p, consumed) and not _has_prefix(p, ignore)
    )
    if not leftover:
        return []

    if policy.strict:
        dotted = ", ".join(".".join(p) for p in leftover)
        raise UnknownFieldError(f"unmapped {signal} RECORD field(s): {dotted}")

    attributes: list[dict[str, Any]] = []
    if policy.capture:
        for path in leftover:
            dotted = ".".join(path)
            if reporter is not None:
                reporter.record_unknown_field(signal, dotted, warn=policy.warn)
            attributes.append(
                {
                    "key": f"{policy.unmapped_prefix}{dotted}",
                    "value": to_any_value(read_path(record, path)),
                }
            )
    elif reporter is not None:
        for path in leftover:
            reporter.record_unknown_field(signal, ".".join(path), warn=policy.warn)

    if policy.raw:
        attributes.append(
            {
                "key": policy.raw_key,
                "value": {"stringValue": json.dumps(record, sort_keys=True, default=str)},
            }
        )
    return attributes


@dataclass
class SchemaContext:
    """Per-drain context threaded into the item builders."""

    policy: DriftPolicy = DEFAULT_DRIFT
    reporter: DriftReporter | None = None
    signal: str = ""

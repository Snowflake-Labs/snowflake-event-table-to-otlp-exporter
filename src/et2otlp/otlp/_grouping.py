# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared resource -> scope -> items grouping for all OTLP signals.

Every signal transform produces the same envelope shape -- one document per
distinct resource, each carrying one or more scopes, each carrying a list of items
(logRecords / spans / metrics). Only the JSON key names and the per-scope item
builder differ. This module owns that structural skeleton so the four signal
builders stay focused on field mapping.

Grouping is stable (insertion order) and keys on the resource attributes plus the
scope (name/version) *and* scope attributes, so distinct scopes never collapse.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from .attributes import as_obj, col, scope_object, to_key_values


def _key(obj: dict[str, Any]) -> str:
    return json.dumps(obj, sort_keys=True, default=str)


def build_documents(
    rows: list[dict[str, Any]],
    *,
    resource_key: str,
    scope_key: str,
    items_key: str,
    build_items: Callable[[list[dict[str, Any]]], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Group rows into one document per resource and build each scope's items.

    ``build_items`` receives all rows sharing a (resource, scope) and returns the
    list of OTLP items for that scope (this is where per-signal accumulation, e.g.
    metric-by-name or span-by-id, happens).
    """
    # resource_key -> (resource_attrs, {scope_key: (scope_obj, scope_attrs, [rows])})
    resources: dict[
        str, tuple[dict[str, Any], dict[str, tuple[dict[str, Any], dict[str, Any], list]]]
    ] = {}

    for row in rows:
        resource_attrs = as_obj(col(row, "RESOURCE_ATTRIBUTES"))
        scope_obj = as_obj(col(row, "SCOPE"))
        scope_attrs = as_obj(col(row, "SCOPE_ATTRIBUTES"))
        r_key = _key(resource_attrs)
        s_key = _key({"scope": scope_obj, "attrs": scope_attrs})

        _, scopes = resources.setdefault(r_key, (resource_attrs, {}))
        _, _, group = scopes.setdefault(s_key, (scope_obj, scope_attrs, []))
        group.append(row)

    documents: list[dict[str, Any]] = []
    for resource_attrs, scopes in resources.values():
        scope_entries = []
        for scope_obj, scope_attrs, group in scopes.values():
            scope_entries.append(
                {
                    "scope": scope_object(scope_obj, scope_attrs),
                    items_key: build_items(group),
                }
            )
        documents.append(
            {
                resource_key: [
                    {
                        "resource": {"attributes": to_key_values(resource_attrs)},
                        scope_key: scope_entries,
                    }
                ]
            }
        )
    return documents

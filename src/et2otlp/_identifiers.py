# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared SQL identifier validation.

Object names (stream, audit table, event table) are interpolated into SQL text
because Snowflake identifiers cannot be bound as query parameters. They come from
operator config, not end users, but validating them before interpolation is
defense-in-depth: it prevents a malformed or malicious name from breaking out of
the statement (e.g. a quote in ``SYSTEM$STREAM_HAS_DATA('<stream>')``).
"""

from __future__ import annotations

import re

# A fully-qualified name is one or more identifiers joined by dots. Each part is
# either a bare identifier (letters/digits/_/$, not starting with a digit) or a
# double-quoted identifier. This intentionally rejects whitespace, quotes,
# semicolons, and parentheses that could alter the surrounding SQL.
FQN_RE = re.compile(
    r'^(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)(?:\.(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*))*$'
)


def is_valid_fqn(name: str) -> bool:
    """True if ``name`` is a well-formed (optionally dotted, optionally quoted) identifier."""
    return isinstance(name, str) and bool(FQN_RE.match(name))


def require_fqn(name: str, *, kind: str = "identifier") -> str:
    """Return ``name`` if it is a valid SQL FQN, else raise ``ValueError``.

    Guards f-string interpolation of object names into SQL text.
    """
    if not is_valid_fqn(name):
        raise ValueError(f"invalid Snowflake {kind}: {name!r}")
    return name

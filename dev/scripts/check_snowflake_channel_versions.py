#!/usr/bin/env python3
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Verify pinned versions match the Snowflake Anaconda channel exactly.

The stored procedure installs runtime packages from the Snowflake Anaconda
channel (``https://repo.anaconda.com/pkgs/snowflake/``). Pinning above what the
channel offers will break ``snow snowpark deploy``; pinning below leaves an
available bump on the table.

This script:

1. Fetches the ``linux-64``, ``linux-aarch64``, and ``noarch`` subdirs of the
   Snowflake Anaconda channel, aggregating each package's max version.
2. Reads ``requirements.snowflake.txt`` (Snowflake channel names).
3. Reads ``pyproject.toml`` (PyPI names) via a name-mapping table.
4. Prints a per-package status table and exits non-zero on drift.

Usage::

    uv run dev/scripts/check_snowflake_channel_versions.py

Exit codes:
    * ``0`` -- all pins match the channel max exactly
    * ``1`` -- drift detected (pin behind, ahead, or missing on either side)
    * ``2`` -- fetch/parse error

When drift is reported, the suggested actions are printed inline. Apply them
manually and re-run ``uv lock``.
"""

from __future__ import annotations

import json
import sys
import tomllib
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import SpecifierSet
from packaging.version import InvalidVersion, Version

# The stored procedure runtime is Linux (x86_64 or aarch64); ``noarch`` holds
# platform-agnostic packages. Snowflake splits its channel across these, so we
# query the union.
CHANNEL_SUBDIRS = ("linux-64", "linux-aarch64", "noarch")
CHANNEL_URL_FMT = "https://repo.anaconda.com/pkgs/snowflake/{subdir}/repodata.json"

# Map Snowflake-channel name -> PyPI name. Same string when they agree.
# Add a new entry here whenever a package is added to
# ``requirements.snowflake.txt`` so pyproject.toml is cross-checked too.
CHANNEL_TO_PYPI: dict[str, str] = {
    "python-confluent-kafka": "confluent-kafka",
    "snowflake-snowpark-python": "snowflake-snowpark-python",
    "snowflake-connector-python": "snowflake-connector-python",
    "snowflake-telemetry-python": "snowflake-telemetry-python",
}

REPO_ROOT = Path(__file__).resolve().parents[2]
REQ_SNOWFLAKE = REPO_ROOT / "requirements.snowflake.txt"
PYPROJECT = REPO_ROOT / "pyproject.toml"


@dataclass
class PinReport:
    channel_name: str
    pypi_name: str
    channel_max: Version | None
    snowflake_pin: Version | None
    pyproject_specifier: SpecifierSet | None
    pyproject_locations: list[str]

    @property
    def status(self) -> str:
        if self.channel_max is None:
            return "NOT_ON_CHANNEL"
        if self.snowflake_pin is None:
            return "MISSING_IN_REQS"
        if self.snowflake_pin > self.channel_max:
            return "AHEAD"
        if self.snowflake_pin < self.channel_max:
            return "BEHIND"
        # pin == channel_max at this point; check pyproject too.
        if self.pyproject_specifier is None:
            return "OK (no pyproject entry)"
        if self.channel_max not in self.pyproject_specifier:
            return "PYPROJECT_MISMATCH"
        if not _has_upper_cap_at(self.pyproject_specifier, self.channel_max):
            return "OK (no upper cap)"
        return "OK"

    @property
    def ok(self) -> bool:
        return self.status.startswith("OK")


def _has_upper_cap_at(spec: SpecifierSet, max_ver: Version) -> bool:
    """Return True if ``spec`` has an upper bound that excludes ``max_ver + eps``.

    Rough check: any of ``==max_ver``, ``<=max_ver``, or ``<`` some ver > max_ver.
    Used to decide whether a pyproject entry actually pins to the channel max
    (rather than leaving an open floor like ``>=0.8.0``).
    """
    for s in spec:
        if s.operator == "==" and Version(s.version) == max_ver:
            return True
        if s.operator == "<=" and Version(s.version) == max_ver:
            return True
        if s.operator == "<" and Version(s.version) > max_ver:
            # ``<X`` where X > max_ver still caps; treat as capped.
            return True
    return False


def fetch_channel_max_versions() -> dict[str, Version]:
    """Return ``{channel_pkg_name: max Version}`` across the queried subdirs."""
    maxes: dict[str, Version] = {}
    for subdir in CHANNEL_SUBDIRS:
        url = CHANNEL_URL_FMT.format(subdir=subdir)
        try:
            with urllib.request.urlopen(url, timeout=30) as resp:  # noqa: S310  # trusted URL
                data = json.load(resp)
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            print(f"error: failed to fetch {url}: {e}", file=sys.stderr)
            sys.exit(2)
        entries = list(data.get("packages", {}).values())
        entries += list(data.get("packages.conda", {}).values())
        for entry in entries:
            name = entry.get("name")
            raw_ver = entry.get("version")
            if not name or not raw_ver:
                continue
            try:
                v = Version(raw_ver)
            except InvalidVersion:
                continue
            cur = maxes.get(name)
            if cur is None or v > cur:
                maxes[name] = v
    return maxes


def parse_requirements_snowflake() -> dict[str, Version]:
    """Return ``{channel_name: pinned Version}`` from ``requirements.snowflake.txt``."""
    if not REQ_SNOWFLAKE.exists():
        print(f"error: {REQ_SNOWFLAKE} not found", file=sys.stderr)
        sys.exit(2)
    out: dict[str, Version] = {}
    for raw in REQ_SNOWFLAKE.read_text().splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if "==" not in line:
            print(
                f"warn: skipping non-pinned entry in requirements.snowflake.txt: {raw!r}",
                file=sys.stderr,
            )
            continue
        name_part, ver_part = (p.strip() for p in line.split("==", 1))
        try:
            out[name_part] = Version(ver_part)
        except InvalidVersion:
            print(f"warn: skipping invalid version in {raw!r}", file=sys.stderr)
    return out


def parse_pyproject_specifiers() -> dict[str, tuple[SpecifierSet, list[str]]]:
    """Return ``{pypi_name: (combined SpecifierSet, [source locations])}``.

    Walks ``[project.dependencies]`` and every ``[dependency-groups.*]`` entry.
    If a package appears in multiple locations, specifiers are AND-combined and
    all source locations are recorded.
    """
    if not PYPROJECT.exists():
        print(f"error: {PYPROJECT} not found", file=sys.stderr)
        sys.exit(2)
    data = tomllib.loads(PYPROJECT.read_text())
    out: dict[str, tuple[SpecifierSet, list[str]]] = {}

    def _collect(items: list[str], loc: str) -> None:
        for item in items:
            try:
                req = Requirement(item)
            except InvalidRequirement:
                continue
            pypi_name = req.name.lower().replace("_", "-")
            existing = out.get(pypi_name)
            if existing is None:
                out[pypi_name] = (req.specifier, [loc])
            else:
                combined = SpecifierSet(f"{existing[0]},{req.specifier}")
                out[pypi_name] = (combined, [*existing[1], loc])

    _collect(list(data.get("project", {}).get("dependencies", [])), "project.dependencies")
    for group_name, items in (data.get("dependency-groups") or {}).items():
        _collect(list(items), f"dependency-groups.{group_name}")
    return out


def build_reports() -> list[PinReport]:
    channel_maxes = fetch_channel_max_versions()
    snowflake_pins = parse_requirements_snowflake()
    pyproject_specs = parse_pyproject_specifiers()

    # Report for every mapped package (union of the mapping and reqs file).
    channel_names = set(CHANNEL_TO_PYPI) | set(snowflake_pins)
    reports: list[PinReport] = []
    for channel_name in sorted(channel_names):
        pypi_name = CHANNEL_TO_PYPI.get(channel_name, channel_name)
        py_entry = pyproject_specs.get(pypi_name)
        reports.append(
            PinReport(
                channel_name=channel_name,
                pypi_name=pypi_name,
                channel_max=channel_maxes.get(channel_name),
                snowflake_pin=snowflake_pins.get(channel_name),
                pyproject_specifier=py_entry[0] if py_entry else None,
                pyproject_locations=py_entry[1] if py_entry else [],
            )
        )
    return reports


def print_table(reports: list[PinReport]) -> None:
    headers = ("Channel package", "PyPI", "Channel max", "req.snowflake", "pyproject", "Status")
    rows = [headers]
    for r in reports:
        rows.append(
            (
                r.channel_name,
                r.pypi_name if r.pypi_name != r.channel_name else "(same)",
                str(r.channel_max) if r.channel_max else "-",
                str(r.snowflake_pin) if r.snowflake_pin else "-",
                (
                    f"{r.pyproject_specifier} [{','.join(r.pyproject_locations)}]"
                    if r.pyproject_specifier is not None
                    else "-"
                ),
                r.status,
            )
        )
    widths = [max(len(row[i]) for row in rows) for i in range(len(headers))]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*rows[0]))
    print(fmt.format(*("-" * w for w in widths)))
    for row in rows[1:]:
        print(fmt.format(*row))


def print_suggestions(reports: list[PinReport]) -> None:
    lines: list[str] = []
    for r in reports:
        if r.ok:
            continue
        if r.status == "AHEAD":
            lines.append(
                f"* {r.channel_name}: pin {r.snowflake_pin} is AHEAD of channel max "
                f"{r.channel_max}. The sproc deploy will FAIL. Downgrade "
                f"requirements.snowflake.txt to =={r.channel_max} and cap pyproject.toml "
                f"({', '.join(r.pyproject_locations) or 'add an entry'}) at "
                f"<={r.channel_max}, then re-run `uv lock`."
            )
        elif r.status == "BEHIND":
            lines.append(
                f"* {r.channel_name}: pin {r.snowflake_pin} is BEHIND channel max "
                f"{r.channel_max}. Bump requirements.snowflake.txt to =={r.channel_max} "
                f"and update the pyproject.toml cap "
                f"({', '.join(r.pyproject_locations) or 'add an entry'}) to "
                f"<={r.channel_max}, then re-run `uv lock`."
            )
        elif r.status == "MISSING_IN_REQS":
            lines.append(
                f"* {r.channel_name}: not pinned in requirements.snowflake.txt. "
                f"Add `{r.channel_name}=={r.channel_max}` (or remove from CHANNEL_TO_PYPI "
                f"if this package isn't installed in the sproc)."
            )
        elif r.status == "NOT_ON_CHANNEL":
            lines.append(
                f"* {r.channel_name}: not found on the Snowflake Anaconda channel. "
                f"Remove from requirements.snowflake.txt / CHANNEL_TO_PYPI, or verify "
                f"the channel-side name is correct."
            )
        elif r.status == "PYPROJECT_MISMATCH":
            lines.append(
                f"* {r.channel_name}: pyproject.toml specifier "
                f"{r.pyproject_specifier} does not allow the channel max "
                f"{r.channel_max}. Widen the specifier so uv can resolve to "
                f"{r.channel_max} (e.g. `<={r.channel_max}`), then re-run `uv lock`."
            )
    if lines:
        print("\nAction items:")
        for line in lines:
            print(line)


def main() -> int:
    reports = build_reports()
    print_table(reports)
    print_suggestions(reports)
    return 0 if all(r.ok for r in reports) else 1


if __name__ == "__main__":
    sys.exit(main())

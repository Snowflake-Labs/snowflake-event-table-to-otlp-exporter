# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Declarative per-signal field-mapping schemas.

Each module here is plain data (``FieldSpec`` lists + small encoders) describing how
one Snowflake event-table RECORD/VALUE shape maps to OTLP JSON. Hand-authored from
observed ingest behavior; see module headers for last-verified dates.
"""

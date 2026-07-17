# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""et2otlp — stream Snowflake Event Table rows to Kafka as OTLP JSON.

Pattern: a Snowflake Task fires on a schedule, gated by a WHEN clause on
SYSTEM$STREAM_HAS_DATA over a Stream on the source Event Table, and calls a
Snowpark Python procedure that publishes the stream delta to Kafka. The core
(`pipeline.run_once`) is runtime-agnostic and runs unchanged both locally
(venv/container) and inside a Snowpark stored procedure.
"""

__version__ = "0.1.0"

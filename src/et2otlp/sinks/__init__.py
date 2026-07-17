# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Delivery sinks for routed OTLP documents.

``base.py`` defines the destination-agnostic ``Sink`` protocol; ``kafka.py`` is the
Kafka implementation. Add a new destination by dropping in a module here that
implements ``Sink`` -- the core pipeline needs no changes.
"""

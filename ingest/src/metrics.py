"""Prometheus metrics for the ingest service."""

from prometheus_client import Counter

TICKS = Counter("datasync_ticks_total", "Ticks received", ["source"])
BARS = Counter("datasync_bars_total", "Bars received", ["source"])
SINK_ERRORS = Counter("datasync_sink_errors_total", "Failed writes", ["sink"])
DROPPED = Counter("datasync_dropped_total", "Events a sink gave up on", ["sink"])

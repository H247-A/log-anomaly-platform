"""Tests for feature extraction and window aggregation."""
from datetime import UTC, datetime, timezone

import numpy as np
import pytest
from features import FEATURE_NAMES, WindowAggregator, WindowBucket


def _event(service="svc", level="INFO", status=200, latency=80.0, host="h1"):
    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "service": service,
        "level": level,
        "status_code": status,
        "latency_ms": latency,
        "host": host,
    }


class TestWindowBucket:
    def test_empty_bucket_returns_zero_vector(self):
        fv = WindowBucket().to_feature_vector()
        assert fv.shape == (len(FEATURE_NAMES),)
        assert np.all(fv == 0)

    def test_single_event_populates_features(self):
        b = WindowBucket()
        b.add(_event(latency=100, host="h1"))
        fv = b.to_feature_vector()
        assert fv[FEATURE_NAMES.index("event_count")] == 1
        assert fv[FEATURE_NAMES.index("error_rate")] == 0
        assert fv[FEATURE_NAMES.index("mean_latency_ms")] == 100
        assert fv[FEATURE_NAMES.index("unique_hosts")] == 1

    def test_error_rate_counts_5xx_and_error_level(self):
        b = WindowBucket()
        b.add(_event(status=500))          # counts
        b.add(_event(level="ERROR"))       # counts
        b.add(_event(status=200))          # doesn't
        fv = b.to_feature_vector()
        assert fv[FEATURE_NAMES.index("error_rate")] == pytest.approx(2 / 3)

    def test_warn_rate_separates_from_error(self):
        b = WindowBucket()
        b.add(_event(level="WARN"))
        b.add(_event(level="INFO"))
        fv = b.to_feature_vector()
        assert fv[FEATURE_NAMES.index("warn_rate")] == 0.5
        assert fv[FEATURE_NAMES.index("error_rate")] == 0

    def test_unique_hosts_deduplicates(self):
        b = WindowBucket()
        b.add(_event(host="h1"))
        b.add(_event(host="h1"))
        b.add(_event(host="h2"))
        fv = b.to_feature_vector()
        assert fv[FEATURE_NAMES.index("unique_hosts")] == 2

    def test_p95_latency_computed(self):
        b = WindowBucket()
        for lat in [10, 20, 30, 40, 50, 60, 70, 80, 90, 1000]:
            b.add(_event(latency=lat))
        fv = b.to_feature_vector()
        # p95 of these should be near 1000 (the outlier)
        assert fv[FEATURE_NAMES.index("p95_latency_ms")] > 500


class TestWindowAggregator:
    def test_routes_events_to_service_and_window(self):
        agg = WindowAggregator(window_seconds=10)
        now = datetime.now(UTC).isoformat()
        agg.add({"timestamp": now, "service": "a", "level": "INFO", "status_code": 200, "latency_ms": 50, "host": "h"})
        agg.add({"timestamp": now, "service": "b", "level": "INFO", "status_code": 200, "latency_ms": 50, "host": "h"})
        assert len(agg._buckets) == 2

    def test_flush_emits_older_windows_only(self):
        agg = WindowAggregator(window_seconds=10)
        # Inject events with an explicit past timestamp
        old_ts = datetime.fromtimestamp(1000000000, tz=UTC).isoformat()
        agg.add({"timestamp": old_ts, "service": "a", "level": "INFO", "status_code": 200, "latency_ms": 50, "host": "h"})

        # Flush with a "current" window far in the future
        ready = agg.flush_completed(current_window_id=999999999)
        assert len(ready) == 1
        service, wid, fv = ready[0]
        assert service == "a"
        assert fv[FEATURE_NAMES.index("event_count")] == 1
        # Bucket should be gone after flush
        assert len(agg._buckets) == 0

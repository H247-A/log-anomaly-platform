"""Feature extraction for log events.

We aggregate raw log events into one feature vector per (service, window).
These vectors are what the statistical + Isolation Forest detectors score.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

import numpy as np

FEATURE_NAMES = [
    "event_count",
    "error_rate",
    "warn_rate",
    "p95_latency_ms",
    "mean_latency_ms",
    "unique_hosts",
]


@dataclass
class WindowBucket:
    """Accumulates raw events for one (service, window) pair."""

    events: int = 0
    errors: int = 0
    warns: int = 0
    latencies: list[float] = field(default_factory=list)
    hosts: set[str] = field(default_factory=set)

    def add(self, event: dict) -> None:
        self.events += 1
        if event.get("status_code", 200) >= 500 or event.get("level") == "ERROR":
            self.errors += 1
        if event.get("level") == "WARN":
            self.warns += 1
        if (lat := event.get("latency_ms")) is not None:
            self.latencies.append(float(lat))
        if (host := event.get("host")):
            self.hosts.add(host)

    def to_feature_vector(self) -> np.ndarray:
        if self.events == 0:
            return np.zeros(len(FEATURE_NAMES), dtype=np.float64)
        lat = np.array(self.latencies) if self.latencies else np.array([0.0])
        return np.array(
            [
                float(self.events),
                self.errors / self.events,
                self.warns / self.events,
                float(np.percentile(lat, 95)),
                float(lat.mean()),
                float(len(self.hosts)),
            ],
            dtype=np.float64,
        )


class WindowAggregator:
    """Groups events into time windows keyed by service.

    Events arrive with timestamps; we bucket them by (service, window_id)
    where window_id = floor(event_ts / window_seconds). When the current
    clock moves past a window, that window is ready to flush.
    """

    def __init__(self, window_seconds: int):
        self.window_seconds = window_seconds
        self._buckets: dict[tuple[str, int], WindowBucket] = defaultdict(WindowBucket)

    @staticmethod
    def _parse_ts(ts: str) -> float:
        # ISO8601 with timezone (producer emits UTC) — keep it simple.
        from datetime import datetime
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()

    def add(self, event: dict) -> int:
        """Add event, return its window_id."""
        ts = self._parse_ts(event["timestamp"])
        window_id = int(ts // self.window_seconds)
        service = event.get("service", "unknown")
        self._buckets[(service, window_id)].add(event)
        return window_id

    def flush_completed(self, current_window_id: int) -> list[tuple[str, int, np.ndarray]]:
        """Emit feature vectors for all windows strictly older than current.

        Returns list of (service, window_id, feature_vector).
        """
        ready = []
        keys_to_remove = []
        for (service, wid), bucket in self._buckets.items():
            if wid < current_window_id:
                ready.append((service, wid, bucket.to_feature_vector()))
                keys_to_remove.append((service, wid))
        for k in keys_to_remove:
            del self._buckets[k]
        return ready

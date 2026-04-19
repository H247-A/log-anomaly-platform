"""Prometheus metrics for the detector service."""
from prometheus_client import Counter, Gauge, Histogram

EVENTS_CONSUMED = Counter(
    "detector_events_consumed_total",
    "Raw log events consumed from Kafka",
    ["service"],
)

WINDOWS_PROCESSED = Counter(
    "detector_windows_processed_total",
    "Feature windows scored",
    ["service"],
)

ANOMALIES_DETECTED = Counter(
    "detector_anomalies_total",
    "Windows flagged as anomalous",
    ["service", "detector"],  # detector in {statistical, isolation_forest}
)

SCORE_LATENCY = Histogram(
    "detector_score_latency_seconds",
    "Time to score a single feature vector",
    buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1),
)

IFOREST_READY = Gauge(
    "detector_iforest_ready",
    "1 when Isolation Forest has finished warmup and is scoring",
)

CURRENT_FEATURES = Gauge(
    "detector_current_feature_value",
    "Most recently observed feature value per service",
    ["service", "feature"],
)

"""Detector service — consumes log events from Kafka, runs anomaly detection,
publishes alerts to Kafka, exposes Prometheus metrics.
"""
import json
import logging
import os
import time
from datetime import UTC, datetime

from features import FEATURE_NAMES, WindowAggregator
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from metrics import (
    ANOMALIES_DETECTED,
    CURRENT_FEATURES,
    EVENTS_CONSUMED,
    IFOREST_READY,
    SCORE_LATENCY,
    WINDOWS_PROCESSED,
)
from model import CombinedDetector
from prometheus_client import start_http_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("detector")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
LOGS_TOPIC = os.getenv("LOGS_TOPIC", "logs")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts")
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "10"))
WARMUP_WINDOWS = int(os.getenv("WARMUP_WINDOWS", "60"))
REFIT_EVERY = int(os.getenv("REFIT_EVERY", "180"))
CONTAMINATION = float(os.getenv("CONTAMINATION", "0.05"))
Z_THRESHOLD = float(os.getenv("Z_THRESHOLD", "3.0"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))


def connect_consumer() -> KafkaConsumer:
    for attempt in range(30):
        try:
            return KafkaConsumer(
                LOGS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode()),
                auto_offset_reset="latest",
                group_id="detector",
                enable_auto_commit=True,
            )
        except NoBrokersAvailable:
            wait = min(2 ** attempt, 10)
            log.info("Kafka not ready, retry in %ss", wait)
            time.sleep(wait)
    raise RuntimeError("Kafka unreachable")


def connect_producer() -> KafkaProducer:
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode(),
                linger_ms=10,
                acks=1,
            )
        except NoBrokersAvailable:
            time.sleep(min(2 ** attempt, 10))
    raise RuntimeError("Kafka unreachable")


def main() -> None:
    log.info(
        "detector starting window=%ss warmup=%s refit=%s contam=%.3f z=%.1f",
        WINDOW_SECONDS, WARMUP_WINDOWS, REFIT_EVERY, CONTAMINATION, Z_THRESHOLD,
    )
    start_http_server(METRICS_PORT)
    log.info("metrics on :%d", METRICS_PORT)

    consumer = connect_consumer()
    producer = connect_producer()
    log.info("connected to kafka at %s", KAFKA_BOOTSTRAP)

    aggregator = WindowAggregator(WINDOW_SECONDS)
    # One detector per service — keeps models specialized.
    detectors: dict[str, CombinedDetector] = {}

    def get_detector(service: str) -> CombinedDetector:
        if service not in detectors:
            detectors[service] = CombinedDetector(
                z_threshold=Z_THRESHOLD,
                warmup_windows=WARMUP_WINDOWS,
                refit_every=REFIT_EVERY,
                contamination=CONTAMINATION,
            )
        return detectors[service]

    while True:
        # poll() returns within 1s even under heavy load, so the flush
        # below always gets a chance to emit completed windows.
        try:
            batches = consumer.poll(timeout_ms=1000, max_records=500)
            for _tp, records in batches.items():
                for msg in records:
                    event = msg.value
                    service = event.get("service", "unknown")
                    EVENTS_CONSUMED.labels(service=service).inc()
                    aggregator.add(event)
        except Exception as e:  # noqa: BLE001 — kafka-python surfaces many errors
            log.warning("consumer poll error: %s", e)

        # Flush any windows older than current wall-clock window.
        current_wid = int(time.time() // WINDOW_SECONDS)
        ready = aggregator.flush_completed(current_wid)

        for service, wid, fv in ready:
            WINDOWS_PROCESSED.labels(service=service).inc()

            # Expose raw feature values for Grafana — helpful for "why did this fire"
            for i, name in enumerate(FEATURE_NAMES):
                CURRENT_FEATURES.labels(service=service, feature=name).set(float(fv[i]))

            with SCORE_LATENCY.time():
                detector = get_detector(service)
                result = detector.score(fv)

            if detector.iforest.is_ready:
                IFOREST_READY.set(1)

            if result.is_anomaly:
                for d in result.detectors_fired:
                    ANOMALIES_DETECTED.labels(service=service, detector=d).inc()

                window_start = datetime.fromtimestamp(wid * WINDOW_SECONDS, tz=UTC)
                alert = {
                    "alert_id": f"{service}-{wid}",
                    "service": service,
                    "window_start": window_start.isoformat(),
                    "window_seconds": WINDOW_SECONDS,
                    "detectors_fired": result.detectors_fired,
                    "reasons": result.reasons,
                    "iforest_score": result.iforest_score,
                    "features": {name: float(fv[i]) for i, name in enumerate(FEATURE_NAMES)},
                    "detected_at": datetime.now(UTC).isoformat(),
                }
                producer.send(ALERTS_TOPIC, alert)
                log.info(
                    "ALERT service=%s window=%s fired=%s reasons=%s",
                    service, wid, result.detectors_fired, "; ".join(result.reasons),
                )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("detector stopped")

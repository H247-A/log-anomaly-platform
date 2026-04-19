"""Alerter — consumes anomaly alerts from Kafka and dispatches them.

For the local demo, each alert is structured-logged to stdout and, if
ALERT_WEBHOOK is set, posted to that URL (Slack-compatible payload).
Keeping this service separate from the detector matters: webhook latency
shouldn't stall the scoring loop.
"""
import json
import logging
import os
import time

import requests
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from prometheus_client import Counter, start_http_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("alerter")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))
WEBHOOK = os.getenv("ALERT_WEBHOOK", "").strip()

ALERTS_RECEIVED = Counter("alerter_alerts_received_total", "Alerts consumed", ["service"])
WEBHOOK_ATTEMPTS = Counter("alerter_webhook_attempts_total", "Webhook posts", ["status"])


def connect() -> KafkaConsumer:
    for attempt in range(30):
        try:
            return KafkaConsumer(
                ALERTS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode()),
                auto_offset_reset="latest",
                group_id="alerter",
            )
        except NoBrokersAvailable:
            time.sleep(min(2 ** attempt, 10))
    raise RuntimeError("Kafka unreachable")


def format_slack(alert: dict) -> dict:
    """Slack-compatible webhook payload."""
    reasons = "\n".join(f"• {r}" for r in alert.get("reasons", []))
    return {
        "text": (
            f"*ANOMALY: {alert['service']}*\n"
            f"Window: {alert['window_start']} ({alert['window_seconds']}s)\n"
            f"Fired by: {', '.join(alert['detectors_fired'])}\n"
            f"{reasons}"
        )
    }


def main() -> None:
    log.info("alerter starting webhook=%s", "configured" if WEBHOOK else "disabled")
    start_http_server(METRICS_PORT)
    consumer = connect()

    for msg in consumer:
        alert = msg.value
        service = alert.get("service", "unknown")
        ALERTS_RECEIVED.labels(service=service).inc()

        log.info(
            "ALERT service=%s fired=%s reasons=%s",
            service,
            alert.get("detectors_fired"),
            alert.get("reasons"),
        )

        if WEBHOOK:
            try:
                r = requests.post(WEBHOOK, json=format_slack(alert), timeout=5)
                WEBHOOK_ATTEMPTS.labels(status=str(r.status_code)).inc()
            except Exception as e:  # noqa: BLE001
                log.warning("webhook post failed: %s", e)
                WEBHOOK_ATTEMPTS.labels(status="error").inc()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("alerter stopped")

"""Synthetic log event generator.

Emits realistic-looking log events to Kafka at a configurable rate. In
demo mode, periodically injects anomalies (error spikes, latency spikes,
traffic surges) so the detector has something interesting to flag.
"""
import json
import logging
import os
import random
import time
import uuid
from datetime import UTC, datetime

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("LOGS_TOPIC", "logs")
EVENT_RATE = int(os.getenv("EVENT_RATE", "500"))  # events/sec per service
DEMO_MODE = os.getenv("DEMO_MODE", "true").lower() == "true"

SERVICES = ["auth-service", "payments-service", "search-service", "cart-service"]
HOSTS_PER_SERVICE = {s: [f"{s}-pod-{i}" for i in range(4)] for s in SERVICES}
NORMAL_MESSAGES = [
    "request handled",
    "cache hit",
    "db query ok",
    "user fetched",
    "token validated",
]
WARN_MESSAGES = ["slow query", "cache miss", "retry attempt"]
ERROR_MESSAGES = [
    "connection refused",
    "timeout calling downstream",
    "db connection pool exhausted",
    "null pointer in handler",
]


def connect_with_retry() -> KafkaProducer:
    """Kafka may not be ready when the container starts — retry with backoff."""
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode(),
                linger_ms=10,
                acks=1,
            )
        except NoBrokersAvailable:
            wait = min(2 ** attempt, 10)
            log.info("Kafka not ready, retry in %ss (attempt %d)", wait, attempt + 1)
            time.sleep(wait)
    raise RuntimeError("Could not connect to Kafka after 30 attempts")


def make_event(service: str, anomaly_mode: str | None) -> dict:
    """Build a single synthetic log event.

    anomaly_mode in {None, 'errors', 'latency', 'traffic'} — 'traffic' is
    handled by the caller adjusting rates, we just emit normal events faster.
    """
    host = random.choice(HOSTS_PER_SERVICE[service])

    if anomaly_mode == "errors":
        # 40% error rate vs normal ~1%
        if random.random() < 0.4:
            level, status, msg = "ERROR", random.choice([500, 502, 503, 504]), random.choice(ERROR_MESSAGES)
            latency = random.gauss(200, 50)
        else:
            level, status, msg = "INFO", 200, random.choice(NORMAL_MESSAGES)
            latency = random.gauss(80, 20)
    elif anomaly_mode == "latency":
        # Latency tail blown out
        level, status, msg = "INFO", 200, random.choice(NORMAL_MESSAGES)
        latency = random.gauss(500, 150) if random.random() < 0.3 else random.gauss(80, 20)
    else:
        # Normal: ~1% errors, ~5% warns, tight latency distribution
        r = random.random()
        if r < 0.01:
            level, status, msg = "ERROR", random.choice([500, 502]), random.choice(ERROR_MESSAGES)
            latency = random.gauss(150, 40)
        elif r < 0.06:
            level, status, msg = "WARN", 200, random.choice(WARN_MESSAGES)
            latency = random.gauss(120, 30)
        else:
            level, status, msg = "INFO", 200, random.choice(NORMAL_MESSAGES)
            latency = random.gauss(80, 20)

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(UTC).isoformat(),
        "service": service,
        "host": host,
        "level": level,
        "status_code": status,
        "latency_ms": max(1, round(latency, 2)),
        "message": msg,
    }


def demo_schedule(t: float) -> tuple[str | None, str | None]:
    """Drive a scripted anomaly timeline so the demo is reliably interesting.

    Returns (target_service, anomaly_mode) — None,None means all-normal.
    """
    # Cycle: 30s normal, 20s error storm on auth, 10s normal, 20s latency spike
    # on payments, 10s normal, 20s traffic surge on search, repeat.
    cycle = t % 110
    if cycle < 30:
        return None, None
    if cycle < 50:
        return "auth-service", "errors"
    if cycle < 60:
        return None, None
    if cycle < 80:
        return "payments-service", "latency"
    if cycle < 90:
        return None, None
    return "search-service", "traffic"


def main() -> None:
    log.info("producer starting, rate=%s demo=%s", EVENT_RATE, DEMO_MODE)
    producer = connect_with_retry()
    log.info("connected to kafka at %s", KAFKA_BOOTSTRAP)

    start = time.time()
    sent = 0
    last_report = start

    while True:
        now = time.time()
        elapsed = now - start
        target_svc, mode = demo_schedule(elapsed) if DEMO_MODE else (None, None)

        # Traffic surge = crank up rate on target service for the window
        rate_multiplier = 3.0 if mode == "traffic" else 1.0

        for service in SERVICES:
            # Each service emits approximately EVENT_RATE / len(SERVICES) / 10
            # events per 100ms tick. We tick 10x/sec.
            base_per_tick = EVENT_RATE / len(SERVICES) / 10
            mult = rate_multiplier if service == target_svc else 1.0
            n = max(1, int(base_per_tick * mult))

            # Apply anomaly mode only to the targeted service
            svc_mode = mode if service == target_svc and mode in {"errors", "latency"} else None
            for _ in range(n):
                producer.send(TOPIC, make_event(service, svc_mode))
                sent += 1

        # Periodic throughput report
        if now - last_report >= 10:
            rate = sent / (now - last_report)
            current = f"{target_svc}:{mode}" if mode else "normal"
            log.info("sent=%d rate=%.0f evt/s window=%s", sent, rate, current)
            sent = 0
            last_report = now

        time.sleep(0.1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("producer stopped")

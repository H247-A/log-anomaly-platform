# Distributed Log Analytics & Anomaly Detection Platform

Real-time log event processing pipeline with ML-based anomaly detection, built to demonstrate a production-grade streaming architecture.

Events flow through Kafka → a detector service scores each time-window using Isolation Forest **and** statistical thresholds → alerts are routed to a downstream service → Prometheus metrics expose live system health.

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>synthetic log events] -->|topic: logs| K[(Kafka)]
    K -->|topic: logs| D[Detector<br/>Isolation Forest + z-score]
    D -->|topic: alerts| K
    K -->|topic: alerts| A[Alerter<br/>webhooks / logs]
    D -.->|/metrics| PROM[Prometheus]
    A -.->|/metrics| PROM
    PROM --> G[Grafana]
```

### Detection approach

Two detectors run in parallel on a rolling feature window aggregated per service per 10-second bucket:

| Layer          | Signal                                                          | Fires when                                  |
| -------------- | --------------------------------------------------------------- | ------------------------------------------- |
| Statistical    | z-score on event rate, error rate, p95 latency                  | \|z\| > 3 on any feature                    |
| Isolation Forest | multivariate score on the full feature vector                 | anomaly score below contamination threshold |

An event window is flagged anomalous if **either** layer fires. This gives interpretable alerts (statistical layer tells you which single feature spiked) while also catching subtle multivariate drift (IF layer).

### Feature vector (per service × 10s window)

- `event_count` — total events in window
- `error_rate` — fraction of events with status ≥ 500
- `warn_rate` — fraction of events at WARN level
- `p95_latency_ms`
- `mean_latency_ms`
- `unique_hosts` — distinct hosts emitting in window

### Training

The detector warms up for the first `WARMUP_WINDOWS` (default 60) windows, accumulating "normal" feature vectors. After warmup, Isolation Forest is fit on the buffer and the detector switches to scoring mode. The model refits every `REFIT_EVERY` windows on a rolling buffer.

## Run it locally

Requires Docker + Docker Compose.

```bash
make up          # bring up Kafka, Prometheus, producer, detector, alerter
make logs        # tail detector logs — you'll see alerts in real time
make down        # stop everything
make test        # run unit tests
```

Once up:
- **Prometheus** → http://localhost:9090
- **Grafana** → http://localhost:3000 (admin / admin)
- **Detector metrics** → http://localhost:8000/metrics
- **Alerter metrics** → http://localhost:8001/metrics

The producer runs in **demo mode** by default — normal traffic for ~30 seconds, then injected anomaly bursts (error spikes, latency spikes, traffic surges) so you can watch the detector catch them.

## Project layout

```
.
├── services/
│   ├── producer/       # synthetic log event generator
│   ├── detector/       # Kafka consumer + anomaly detection
│   └── alerter/        # consumes alerts, emits notifications
├── tests/              # unit tests (pytest)
├── monitoring/         # Prometheus config
├── k8s/                # Kubernetes manifests (Phase 2)
├── docker-compose.yml
├── Makefile
└── .github/workflows/  # CI: lint + tests
```

## Configuration

All services read from environment variables. See `docker-compose.yml` for defaults.

| Variable              | Service   | Default                    | Purpose                                     |
| --------------------- | --------- | -------------------------- | ------------------------------------------- |
| `KAFKA_BOOTSTRAP`     | all       | `kafka:9092`               | Kafka broker address                        |
| `LOGS_TOPIC`          | all       | `logs`                     | Incoming log events topic                   |
| `ALERTS_TOPIC`        | all       | `alerts`                   | Detected anomalies topic                    |
| `WINDOW_SECONDS`      | detector  | `10`                       | Feature aggregation window size             |
| `WARMUP_WINDOWS`      | detector  | `60`                       | Windows to collect before training IF       |
| `REFIT_EVERY`         | detector  | `180`                      | Refit IF every N windows                    |
| `CONTAMINATION`       | detector  | `0.05`                     | IsolationForest expected anomaly rate       |
| `Z_THRESHOLD`         | detector  | `3.0`                      | Z-score trigger threshold                   |
| `EVENT_RATE`          | producer  | `500`                      | Events per second per service (demo mode)   |
| `DEMO_MODE`           | producer  | `true`                     | Inject periodic anomalies                   |
| `ALERT_WEBHOOK`       | alerter   | (empty)                    | Optional Slack/webhook URL                  |

## Scaling to the resume claim

At 500K events/minute (≈8.3K/sec):
- Kafka with 3+ partitions on the `logs` topic
- Detector deployed as N pods, each consuming a subset of partitions (Kafka does the sharding)
- Feature windows maintained per-partition in memory, state checkpointed via Kafka consumer offsets
- Horizontal pod autoscaling on consumer lag — included in `k8s/` manifests (Phase 2)

Sub-second alert latency comes from: in-memory feature aggregation (no DB round-trip), batch scoring at window boundary, async produce to `alerts` topic.

## Tests

```bash
make test
```

Unit tests cover feature extraction, statistical threshold logic, and the combined detector's firing behavior under synthetic anomalies.

## License

MIT

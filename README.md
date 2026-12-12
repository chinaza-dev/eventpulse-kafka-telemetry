# EventPulse — Kafka Telemetry for Developers

A small observability service that watches a Kafka topic and its consumer group and answers the questions developers ask during an incident: *How far behind are we? Is anything piling up in the dead-letter queue? How fast are messages arriving?*

EventPulse polls Kafka's admin API, turns raw offsets into health signals, and exposes them as Prometheus metrics and a JSON status endpoint that a dashboard can read.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `eventpulse_consumer_lag` | topic, group, partition | Messages behind, per partition |
| `eventpulse_consumer_lag_total` | topic, group | Total lag across partitions |
| `eventpulse_dlq_depth` | topic | Messages retained in the dead-letter topic |
| `eventpulse_produce_rate` | topic | Messages per second written to the topic |

`GET /api/status` returns the same data plus an `ok / warn / critical` state based on configurable lag thresholds.

## Tech stack

TypeScript · Node.js 20 · kafkajs · Express · prom-client · Jest · Docker Compose · Prometheus · GitHub Actions

## Quick start

```bash
docker compose up --build
```

- Status: http://localhost:9464/api/status
- Metrics: http://localhost:9464/metrics
- Prometheus: http://localhost:9090 (try `eventpulse_consumer_lag_total`)

## Configuration

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker list |
| `TOPIC` | `orders` | Topic to watch |
| `CONSUMER_GROUP` | `orders-service` | Consumer group to measure |
| `DLQ_TOPIC` | `orders.dlq` | Dead-letter topic |
| `POLL_INTERVAL_MS` | `10000` | How often to poll offsets |
| `LAG_WARN` / `LAG_CRITICAL` | `1000` / `10000` | Status thresholds |

## Design notes

- All offset maths lives in `src/lag.ts` as pure functions, so it is fully unit-tested without a broker.
- A group that has never committed is measured from the partition's low watermark rather than reported as zero lag.
- A missing DLQ topic is treated as "nothing has failed yet", not as an error.

## Development

```bash
npm install
npm test
npm run dev   # needs a reachable broker
```

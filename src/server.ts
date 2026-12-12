import express from 'express';
import { Kafka, logLevel } from 'kafkajs';
import { classifyLag, computeLag, OffsetSample, queueDepth, throughput, totalLag } from './lag';
import { dlqDepth, partitionLag, produceRate, registry, totalLagGauge } from './metrics';

const config = {
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  topic: process.env.TOPIC ?? 'orders',
  group: process.env.CONSUMER_GROUP ?? 'orders-service',
  dlqTopic: process.env.DLQ_TOPIC ?? 'orders.dlq',
  pollMs: Number(process.env.POLL_INTERVAL_MS ?? 10_000),
  port: Number(process.env.PORT ?? 9464),
  thresholds: {
    warn: Number(process.env.LAG_WARN ?? 1_000),
    critical: Number(process.env.LAG_CRITICAL ?? 10_000),
  },
};

const admin = new Kafka({ clientId: 'eventpulse', brokers: config.brokers, logLevel: logLevel.WARN }).admin();

let lastSample: OffsetSample | undefined;
let status: Record<string, unknown> = { state: 'starting' };

async function poll(): Promise<void> {
  const topicOffsets = await admin.fetchTopicOffsets(config.topic);
  const [groupOffsets] = await admin.fetchOffsets({ groupId: config.group, topics: [config.topic] });

  const lags = computeLag(topicOffsets, groupOffsets?.partitions ?? []);
  const total = totalLag(lags);
  for (const { partition, lag } of lags) {
    partitionLag.set({ topic: config.topic, group: config.group, partition: String(partition) }, lag);
  }
  totalLagGauge.set({ topic: config.topic, group: config.group }, total);

  const sample = { endOffsetSum: topicOffsets.reduce((s, p) => s + Number(p.high), 0), at: Date.now() };
  const rate = lastSample ? throughput(lastSample, sample) : 0;
  lastSample = sample;
  produceRate.set({ topic: config.topic }, rate);

  let dlq: number | null = null;
  try {
    dlq = queueDepth(await admin.fetchTopicOffsets(config.dlqTopic));
    dlqDepth.set({ topic: config.dlqTopic }, dlq);
  } catch {
    // DLQ topic not created yet: nothing has failed.
  }

  status = {
    state: classifyLag(total, config.thresholds),
    topic: config.topic,
    group: config.group,
    totalLag: total,
    partitions: lags,
    produceRatePerSec: Number(rate.toFixed(2)),
    dlqDepth: dlq,
    updatedAt: new Date(sample.at).toISOString(),
  };
}

async function main(): Promise<void> {
  await admin.connect();

  const app = express();
  app.get('/healthz', (_req, res) => res.json({ ok: true }));
  app.get('/api/status', (_req, res) => res.json(status));
  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', registry.contentType);
    res.send(await registry.metrics());
  });
  app.listen(config.port, () => console.log('eventpulse listening on :' + config.port));

  const tick = () => poll().catch((err) => console.error('poll failed:', err.message));
  await tick();
  setInterval(tick, config.pollMs);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

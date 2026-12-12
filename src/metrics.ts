import { Gauge, Registry, collectDefaultMetrics } from 'prom-client';

export const registry = new Registry();
collectDefaultMetrics({ register: registry });

export const partitionLag = new Gauge({
  name: 'eventpulse_consumer_lag',
  help: 'Messages the consumer group is behind, per partition',
  labelNames: ['topic', 'group', 'partition'] as const,
  registers: [registry],
});

export const totalLagGauge = new Gauge({
  name: 'eventpulse_consumer_lag_total',
  help: 'Total messages the consumer group is behind across partitions',
  labelNames: ['topic', 'group'] as const,
  registers: [registry],
});

export const dlqDepth = new Gauge({
  name: 'eventpulse_dlq_depth',
  help: 'Messages currently retained in the dead-letter topic',
  labelNames: ['topic'] as const,
  registers: [registry],
});

export const produceRate = new Gauge({
  name: 'eventpulse_produce_rate',
  help: 'Messages per second written to the topic',
  labelNames: ['topic'] as const,
  registers: [registry],
});

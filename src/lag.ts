/**
 * Pure functions for turning raw Kafka offsets into health signals.
 * Offsets arrive as strings from kafkajs, so everything is parsed here.
 */

export interface TopicPartitionOffset {
  partition: number;
  high: string; // next offset to be written
  low: string; // earliest retained offset
}

export interface GroupPartitionOffset {
  partition: number;
  offset: string; // "-1" when the group has never committed
}

export interface PartitionLag {
  partition: number;
  lag: number;
}

export type LagLevel = 'ok' | 'warn' | 'critical';

export interface LagThresholds {
  warn: number;
  critical: number;
}

export function computeLag(topic: TopicPartitionOffset[], group: GroupPartitionOffset[]): PartitionLag[] {
  const committed = new Map(group.map((g) => [g.partition, Number(g.offset)]));

  return topic
    .map(({ partition, high, low }) => {
      const end = Number(high);
      const commit = committed.get(partition);
      const start = commit === undefined || commit < 0 ? Number(low) : commit;
      return { partition, lag: Math.max(0, end - start) };
    })
    .sort((a, b) => a.partition - b.partition);
}

export function totalLag(lags: PartitionLag[]): number {
  return lags.reduce((sum, p) => sum + p.lag, 0);
}

export function classifyLag(total: number, thresholds: LagThresholds): LagLevel {
  if (thresholds.warn > thresholds.critical) {
    throw new Error('warn threshold must not exceed critical threshold');
  }
  if (total >= thresholds.critical) return 'critical';
  if (total >= thresholds.warn) return 'warn';
  return 'ok';
}

/** Messages currently retained in a topic, e.g. a dead-letter queue. */
export function queueDepth(topic: TopicPartitionOffset[]): number {
  return topic.reduce((sum, p) => sum + Math.max(0, Number(p.high) - Number(p.low)), 0);
}

export interface OffsetSample {
  endOffsetSum: number;
  at: number; // epoch millis
}

/** Produce rate in messages/second between two samples of summed end offsets. */
export function throughput(previous: OffsetSample, current: OffsetSample): number {
  const seconds = (current.at - previous.at) / 1000;
  if (seconds <= 0) return 0;
  return Math.max(0, (current.endOffsetSum - previous.endOffsetSum) / seconds);
}

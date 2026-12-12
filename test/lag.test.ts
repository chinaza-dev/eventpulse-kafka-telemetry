import { classifyLag, computeLag, LagLevel, queueDepth, throughput, totalLag } from '../src/lag';

describe('computeLag', () => {
  const topic = [
    { partition: 1, high: '500', low: '100' },
    { partition: 0, high: '1200', low: '0' },
    { partition: 2, high: '80', low: '20' },
  ];

  it('subtracts committed offsets from end offsets, sorted by partition', () => {
    const lags = computeLag(topic, [
      { partition: 0, offset: '1150' },
      { partition: 1, offset: '500' },
      { partition: 2, offset: '75' },
    ]);
    expect(lags).toEqual([
      { partition: 0, lag: 50 },
      { partition: 1, lag: 0 },
      { partition: 2, lag: 5 },
    ]);
    expect(totalLag(lags)).toBe(55);
  });

  it('falls back to the low watermark when the group never committed', () => {
    const lags = computeLag(topic, [{ partition: 0, offset: '-1' }]);
    expect(lags).toEqual([
      { partition: 0, lag: 1200 },
      { partition: 1, lag: 400 },
      { partition: 2, lag: 60 },
    ]);
  });
});

describe('classifyLag', () => {
  const thresholds = { warn: 100, critical: 1000 };
  const cases: Array<[number, LagLevel]> = [
    [0, 'ok'],
    [99, 'ok'],
    [100, 'warn'],
    [999, 'warn'],
    [1000, 'critical'],
  ];

  it.each(cases)('total %i is %s', (total, level) => {
    expect(classifyLag(total, thresholds)).toBe(level);
  });

  it('rejects inverted thresholds', () => {
    expect(() => classifyLag(5, { warn: 10, critical: 1 })).toThrow();
  });
});

describe('queueDepth and throughput', () => {
  it('sums retained messages across partitions', () => {
    expect(queueDepth([{ partition: 0, high: '30', low: '10' }, { partition: 1, high: '5', low: '5' }])).toBe(20);
  });

  it('computes messages per second between samples', () => {
    expect(throughput({ endOffsetSum: 1000, at: 0 }, { endOffsetSum: 1600, at: 30_000 })).toBe(20);
    expect(throughput({ endOffsetSum: 1000, at: 5 }, { endOffsetSum: 2000, at: 5 })).toBe(0);
  });
});

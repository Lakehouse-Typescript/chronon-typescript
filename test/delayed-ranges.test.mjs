import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore } from 'chronon-typescript';
import { RangeIndex } from '../dist/ranges.js';

const source = { table: 'events', topic: 'events', query: { availableAtColumn: 'seen' } };
const group = {
  name: 'sales',
  keys: ['id'],
  sources: [source],
  aggregations: [
    { operation: 'count' },
    ...['count', 'sum', 'average', 'min', 'max', 'first', 'last'].map((operation) => ({
      operation,
      inputColumn: 'v',
      windows: ['1s'],
    })),
  ],
};

test('delayed ranges match a scan in either time direction after appends, late inserts and restore', () => {
  const project = {
    groupBys: [group],
    joins: [{ name: 'score', joinParts: [{ groupBy: 'sales' }] }],
  };
  const store = new FeatureStore(project);
  const events = [];
  function verify(target) {
    const observations = [2500, 1024, 1023, 512, 0, 1, 257, 900, 1600, 1024, 2048, 2017, 5000];
    for (const ts of observations) {
      const visible = events.filter((e) => e.ts < ts && e.seen <= ts);
      const values = visible
        .filter((e) => e.ts >= ts - 1000 && e.v !== null)
        .sort((a, b) => a.ts - b.ts)
        .map((e) => e.v);
      const sum = values.reduce((s, v) => s + v, 0);
      const expected = {
        count: visible.length || null,
        v_count_1s: values.length || null,
        v_sum_1s: values.length ? sum : null,
        v_average_1s: values.length ? sum / values.length : null,
        v_min_1s: values.length ? Math.min(...values) : null,
        v_max_1s: values.length ? Math.max(...values) : null,
        v_first_1s: values.at(0) ?? null,
        v_last_1s: values.at(-1) ?? null,
      };
      assert.deepEqual(target.fetchGroupBy('sales', { id: 1 }, ts), expected);
      assert.deepEqual(
        target.snapshot('sales', ts),
        visible.length ? [{ id: 1, ...expected }] : [],
      );
      assert.equal(target.backfill('score', [{ id: 1, ts }])[0].sales_v_sum_1s, expected.v_sum_1s);
    }
  }
  for (const [start, count, step] of [
    [0, 256, 2],
    [512, 781, 2],
    [1, 900, 2],
  ]) {
    const rows = Array.from({ length: count }, (_, i) => {
      const ts = start + i * step;
      let seen = ts;
      if (ts >= 512 && ts < 768) {
        seen = 1024;
      } else if (ts >= 768 || step === 2) {
        seen = ts + ((ts * 31) % 87);
      }
      return { id: 1, ts, seen, v: ts % 13 ? (ts % 37) - 19 : null };
    });
    store.ingest('events', rows);
    events.push(...rows);
    verify(store);
  }
  verify(FeatureStore.restore(store.checkpoint(), store.version));
});

test('earlier reads ignore hidden rows even after warming complete blocks', () => {
  const rows = Array.from({ length: 512 }, (_, i) => ({
    id: 1,
    ts: BigInt(i),
    seen: i % 64 === 0 || i >= 256 ? 900n : 512n,
    v: i % 64 === 0 || i >= 256 ? 3n : null,
  }));
  const store = new FeatureStore({ groupBys: [group] }, { events: rows });
  const lookup = (t) => store.fetchGroupBy('sales', { id: 1 }, t);
  assert.equal(lookup(900n).v_sum_1s, 780n);
  assert.equal(lookup(899n).count, 252);
  assert.equal(lookup(512n).v_sum_1s, null);
  assert.equal(lookup(511n).count, null);
  assert.deepEqual(store.snapshot('sales', 511n), []);
  assert.equal(lookup(900n).v_sum_1s, 780n);
});

test('row counts combine delayed and punctual sources at the exact publication instant', () => {
  const spec = {
    ...group,
    sources: [source, { table: 'immediate' }],
    aggregations: [{ operation: 'count', windows: ['1s'] }],
  };
  const store = new FeatureStore(
    { groupBys: [spec] },
    {
      events: Array.from({ length: 256 }, (_, ts) => ({ id: 1, ts, seen: 999 })),
      immediate: [0, 999, 1000].map((ts) => ({ id: 1, ts })),
    },
  );
  const count = (at) => store.fetchGroupBy('sales', { id: 1 }, at).count_1s;
  assert.deepEqual([1001, 1000, 999, 998, 0, 2001].map(count), [257, 258, 257, 1, null, null]);
});

test('delayed floating sums preserve cancellation and hidden inputs stay unevaluated', () => {
  const spec = { ...group, aggregations: [{ operation: 'sum', inputColumn: 'v' }] };
  const events = Array.from({ length: 256 }, (_, ts) => ({ id: 1, ts, seen: ts + 1, v: 0 }));
  // The second block alone would overflow, but the complete sum is finite.
  events[0].v = -Number.MAX_VALUE;
  events[64].v = events[65].v = Number.MAX_VALUE;
  const store = new FeatureStore({ groupBys: [spec] }, { events });
  assert.equal(store.fetchGroupBy('sales', { id: 1 }, 256).v_sum, Number.MAX_VALUE);

  const mixed = events.map(({ ts }) => ({ id: 2, ts, seen: ts, v: 1n }));
  mixed[80] = { id: 2, ts: 80, seen: 301, v: 0.5 };
  store.ingest('events', mixed);
  const fetch = (t) => store.fetchGroupBy('sales', { id: 2 }, t).v_sum;
  assert.equal(fetch(300), 255n);
  assert.throws(() => fetch(301), { code: 'INVALID_ROW' });
  assert.equal(fetch(300), 255n);
});

test('warm floating sums skip whole visible and hidden blocks and inspect only mixed blocks', () => {
  let times = 0;
  let values = 0;
  const entries = Array.from({ length: 4096 }, (_, i) => ({
    get available() {
      times++;
      return i === 100 || i >= 2048 ? 9000n : 5000n;
    },
    row: {
      get v() {
        values++;
        return 0.5;
      },
    },
  }));
  const index = new RangeIndex(entries);
  const output = { agg: { operation: 'sum', inputColumn: 'v' } };
  const sum = (at) => index.aggregate(output, 0, entries.length, at);
  assert.equal(sum(9000n), 2048);
  times = values = 0;
  assert.equal(sum(4999n), null);
  assert.equal(sum(9000n), 2048);
  assert.equal(times, 0);
  assert.equal(values, 0);
  assert.equal(sum(5000n), 1023.5);
  assert.equal(times, 64);
  assert.equal(values, 63);
  times = 0;
  assert.equal(index.count(0, entries.length, 5000n), 2047);
  assert.equal(times, 64);
});

import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { FeatureStore } from 'chronon-typescript';

const n = Number(process.argv[2] ?? 20000);
const requests = Number(process.argv[3] ?? 500);
const delayMs = Number(process.argv[4] ?? 0);
assert.ok(Number.isSafeInteger(delayMs) && delayMs >= 0, 'Expected a non-negative delay in ms');
const source = { table: 'events', topic: 'live' };
if (delayMs) {
  source.query = { availableAtColumn: 'published' };
}
const events = Array.from({ length: n }, (_, i) => {
  const event = { id: 1, v: i % 13, ts: i };
  if (delayMs) {
    event.published = i + delayMs;
  }
  return event;
});
const definition = {
  groupBys: [
    {
      name: 'orders',
      keys: ['id'],
      sources: [source],
      aggregations: ['count', 'sum', 'average', 'min', 'max', 'last'].map((operation) => ({
        operation,
        inputColumn: 'v',
      })),
    },
  ],
};
const start = performance.now();
const store = new FeatureStore(definition, { events });
const ingested = performance.now();
const fetch = store.reader('groupby', 'orders');
const samples = [];
for (let i = 0; i < requests; i++) {
  const count = n - Math.floor((i * n) / requests / 2);
  // Compare identical visible prefixes. Publication is inclusive and event time is exclusive.
  const at = count + Math.max(0, delayMs - 1);
  const before = performance.now();
  const row = fetch({ id: 1 }, at);
  samples.push(performance.now() - before);
  assert.equal(row.v_count, count);
  assert.equal(row.v_last, (count - 1) % 13);
  const remainder = count % 13;
  const expected = Math.floor(count / 13) * 78 + (remainder * (remainder - 1)) / 2;
  assert.equal(row.v_sum, expected);
  assert.ok(Math.abs(row.v_average - expected / count) < 1e-9);
  assert.equal(row.v_min, 0);
  assert.equal(row.v_max, Math.min(12, count - 1));
}
samples.sort((a, b) => a - b);
console.log({
  events: n,
  requests,
  delayMs,
  ingestMs: Math.round(ingested - start),
  fetchMs: Math.round(performance.now() - ingested),
  medianMs: samples[Math.floor(requests / 2)],
  p95Ms: samples[Math.floor(requests * 0.95)],
});

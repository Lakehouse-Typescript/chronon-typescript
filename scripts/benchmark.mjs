import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { FeatureStore } from 'chronon-typescript';

const n = Number(process.argv[2] ?? 20000);
const requests = Number(process.argv[3] ?? 500);
const events = Array.from({ length: n }, (_, i) => ({ id: 1, v: i % 13, ts: i }));
const definition = {
  groupBys: [
    {
      name: 'orders',
      keys: ['id'],
      sources: [{ table: 'events', topic: 'live' }],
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
  const at = n - Math.floor((i * n) / requests / 2);
  const before = performance.now();
  const row = fetch({ id: 1 }, at);
  samples.push(performance.now() - before);
  assert.equal(row.v_count, at);
  assert.equal(row.v_last, (at - 1) % 13);
  const remainder = at % 13;
  const expected = Math.floor(at / 13) * 78 + (remainder * (remainder - 1)) / 2;
  assert.equal(row.v_sum, expected);
  assert.ok(Math.abs(row.v_average - expected / at) < 1e-9);
}
samples.sort((a, b) => a - b);
console.log({
  events: n,
  requests,
  ingestMs: Math.round(ingested - start),
  fetchMs: Math.round(performance.now() - ingested),
  medianMs: samples[Math.floor(requests / 2)],
  p95Ms: samples[Math.floor(requests * 0.95)],
});

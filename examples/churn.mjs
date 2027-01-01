// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { FeatureStore, parse, stringify } from 'chronon-typescript';

const load = async (name) => parse(await readFile(new URL(name, import.meta.url), 'utf8'));
const store = new FeatureStore(await load('project.json'), await load('data.json'));
const training = store.trainingSet('churn');
const checkpoint = store.checkpoint();

for (const { customer, ts, spent, orders, band } of training.rows) {
  assert.deepEqual(store.fetchJoin('churn', { customer }, ts), { spent, orders, band });
}
store.ingest('orders', [
  {
    order: 5,
    customer: 'ada',
    amount: 12,
    status: 'paid',
    ts: '2026-06-02',
    seen: '2026-06-06',
  },
]);
assert.equal(store.fetchJoin('churn', { customer: 'ada' }, '2026-06-06').spent, 57);
assert.equal(FeatureStore.restore(checkpoint).trainingSet('churn').digest, training.digest);
console.log(stringify(training.rows, 2));

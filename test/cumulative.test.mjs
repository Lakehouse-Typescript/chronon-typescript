import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore, analyze, parse, stringify } from 'chronon-typescript';
import { fingerprint } from '../dist/values.js';

const source = {
  table: 'orders',
  cumulative: true,
  eventId: ['id'],
  query: { partitionColumn: 'published' },
};
const sales = {
  name: 'sales',
  keys: ['customer'],
  accuracy: 'temporal',
  sources: [source],
  aggregations: [{ operation: 'sum', inputColumn: 'amount' }, { operation: 'count' }],
};
const project = { groupBys: [sales] };
const first = { id: 1, customer: 42, amount: 19, ts: 1, published: 1000 };
const iso = { ...first, published: '1970-01-01T01:00:01+01:00' };
const micro = { ...first, published: 1000000n };
const totals = (store, at) => store.fetchGroupBy('sales', { customer: 42 }, at);

test('one publication instant deduplicates across formats while retaining the first raw row', () => {
  const store = new FeatureStore(project);
  assert.deepEqual(
    store.ingestBatch([
      { table: 'orders', rows: [iso, first] },
      { table: 'orders', rows: [micro] },
    ]),
    { accepted: 1, duplicates: 2 },
  );
  assert.deepEqual(parse(store.checkpoint()).tables.orders, [iso]);
  assert.deepEqual(totals(store, 999999n), { count: null, amount_sum: null });
  assert.deepEqual(totals(store, 1000), { count: 1, amount_sum: 19 });
  const next = { ...first, amount: 23, published: 1000001n };
  assert.deepEqual(store.ingest('orders', [next, first]), { accepted: 1, duplicates: 1 });
  const restored = FeatureStore.restore(store.checkpoint(), store.version);
  assert.deepEqual(
    restored.ingest('orders', [micro, { ...next, published: '1970-01-01T00:00:01.000001Z' }]),
    {
      accepted: 0,
      duplicates: 2,
    },
  );
  assert.deepEqual(totals(restored, 1000000n), { count: 1, amount_sum: 19 });
  assert.deepEqual(totals(restored, 1000001n), { count: 1, amount_sum: 23 });
  assert.equal(restored.checkpoint(), store.checkpoint());
});

test('conflicting replays preserve all rows and stream positions until a successful retry', () => {
  const store = new FeatureStore(project);
  store.ingestStream('orders', 'a', [{ offset: 0n, row: first }]);
  const before = store.checkpoint();
  const changes = [
    { table: 'orders', partition: 'b', records: [{ offset: 4n, row: { ...first, id: 2 } }] },
    { table: 'orders', partition: 'a', records: [{ offset: 1n, row: { ...iso, amount: 30 } }] },
  ];
  assert.throws(() => store.ingestStreams(changes), { code: 'CONFLICT' });
  assert.equal(store.checkpoint(), before);
  changes[1].records[0].row = micro;
  assert.deepEqual(store.ingestStreams(changes), { accepted: 1, duplicates: 1 });
  assert.equal(store.offset('orders', 'a'), 1n);
  assert.equal(store.offset('orders', 'b'), 4n);
  const restored = FeatureStore.restore(store.checkpoint());
  assert.deepEqual(restored.ingestStreams(changes), { accepted: 0, duplicates: 2 });
  assert.deepEqual(totals(restored, 1000), { count: 2, amount_sum: 38 });
});

test('legacy checkpoints collapse equivalent publications and surface conflicting payloads', () => {
  function legacy(row) {
    const data = {
      format: 1,
      config: project,
      tables: { orders: [first, row] },
      offsets: [[stringify(['orders', 'a']), 4n]],
    };
    return stringify({ ...data, digest: fingerprint(data) });
  }
  const store = FeatureStore.restore(legacy(iso));
  assert.equal(store.offset('orders', 'a'), 4n);
  assert.deepEqual(parse(store.checkpoint()).tables.orders, [first]);
  assert.deepEqual(totals(store, 1000), { count: 1, amount_sum: 19 });
  assert.throws(() => FeatureStore.restore(legacy({ ...iso, amount: 30 })), { code: 'CONFLICT' });
  assert.throws(
    () => FeatureStore.restore(legacy(iso), fingerprint({ config: project, exactSums: 2 })),
    {
      code: 'INVALID_CHECKPOINT',
    },
  );
});

test('shared tables agree on partition semantics and preserve scalar event ID types', () => {
  const daily = { ...source, query: undefined };
  const group = { ...sales, sources: [daily] };
  const shared = (other) => ({
    groupBys: [group, { ...sales, name: 'other', sources: [other] }],
  });
  const config = shared({ ...daily, eventId: ['ds', 'id'] });
  const store = new FeatureStore(config);
  const row = { id: 1, customer: 42, ts: -1, amount: 2, ds: '1970-01-01' };
  assert.deepEqual(
    store.ingest('orders', [row, ...[1, '1', 1n].map((id) => ({ ...row, id, ds: 0 }))]),
    { accepted: 3, duplicates: 1 },
  );
  for (const name of ['sales', 'other'])
    assert.deepEqual(store.fetchGroupBy(name, { customer: 42 }, 0), { count: 3, amount_sum: 6 });
  for (const other of [source, { table: 'orders', eventId: ['ds', 'id'] }]) {
    for (const groupBys of [shared(other).groupBys, shared(other).groupBys.reverse()]) {
      assert.throws(() => analyze({ groupBys }), { code: 'INVALID_CONFIG' });
      assert.throws(() => new FeatureStore({ groupBys }), { code: 'INVALID_CONFIG' });
    }
  }
});

test('only cumulative sources with an event ID require a new feature version', () => {
  assert.notEqual(analyze(project).version, fingerprint({ config: project, exactSums: 2 }));
  for (const change of [{ eventId: undefined }, { cumulative: false }]) {
    const config = { groupBys: [{ ...sales, sources: [{ ...source, ...change }] }] };
    assert.equal(analyze(config).version, fingerprint({ config, exactSums: 2 }));
  }
});

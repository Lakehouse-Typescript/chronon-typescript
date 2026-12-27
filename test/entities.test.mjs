import test from 'node:test';
import assert from 'node:assert/strict';
import { FeatureStore } from 'chronon-typescript';

const source = {
  kind: 'entities',
  snapshotTable: 'snapshots',
  snapshotTimeColumn: 'snapshot',
  mutationTable: 'changes',
  mutationTimeColumn: 'version',
  mutationTopic: 'db',
  reversalColumn: 'before',
  primaryKey: ['order'],
  query: { timeColumn: 'placed', sequenceColumn: 'seq', wheres: ['active'] },
};
const spec = {
  name: 'orders',
  keys: ['user'],
  sources: [source],
  aggregations: [
    { operation: 'sum', inputColumn: 'v' },
    { operation: 'max', inputColumn: 'v' },
    { operation: 'count' },
  ],
};
const row = (order, user, v, extras = {}) => ({
  order,
  user,
  v,
  seq: 1,
  placed: 0,
  active: true,
  ...extras,
});

test('full snapshots replace missing identities and mutations apply by version, identity, and event time', () => {
  const store = new FeatureStore(
    { groupBys: [spec] },
    {
      snapshots: [
        row('a', 1, 10, { snapshot: 10 }),
        row('b', 1, 20, { snapshot: 10 }),
        row('c', 2, 15, { snapshot: 100 }),
      ],
      changes: [
        row('b', 2, 8, { version: 40, before: false }),
        row('b', 1, 20, { version: 40, before: true }),
        row('a', 1, 2, { version: 25, before: false }),
        { order: 'a', version: 25, before: true, seq: 1 },
        row('d', 1, 7, { version: 50, before: false }),
        row('d', 1, 7, { version: 60, active: false, before: false }),
        { order: 'a', version: 75, before: true, seq: 1 },
      ],
    },
  );
  const check = (at, user, sum, max, count) =>
    assert.deepEqual(store.fetchGroupBy('orders', { user }, at), { v_sum: sum, v_max: max, count });
  check(9, 1, null, null, null);
  check(10, 1, 30, 20, 2);
  check(25, 1, 22, 20, 2);
  check(40, 1, 2, 2, 1);
  check(40, 2, 8, 8, 1);
  check(55, 1, 9, 7, 2);
  check(65, 1, 2, 2, 1);
  check(75, 1, null, null, null);
  check(100, 2, 15, 15, 1);
  assert.deepEqual(store.snapshot('orders', 100), [{ user: 2, v_sum: 15, v_max: 15, count: 1 }]);
});

test('entity updates with earlier event times supersede older versions for the same identity', () => {
  const store = new FeatureStore({
    groupBys: [{ ...spec, aggregations: undefined, fields: ['v'] }],
  });
  store.ingest('changes', [
    row('x', 1, 8, { placed: 15, version: 20, before: false }),
    row('x', 1, 1, { placed: 5, version: 40, before: false }),
  ]);
  assert.deepEqual(store.fetchGroupBy('orders', { user: 1 }, 30), { v: 8 });
  assert.deepEqual(store.fetchGroupBy('orders', { user: 1 }, 40), { v: 1 });
});

test('cumulative sources select one whole published partition with event IDs scoped to partition', () => {
  const store = new FeatureStore(
    {
      groupBys: [
        {
          ...spec,
          sources: [
            {
              table: 'ledger',
              topic: 'live',
              eventId: ['order'],
              cumulative: true,
              query: { partitionColumn: 'published' },
            },
          ],
        },
      ],
    },
    {
      ledger: [
        { user: 1, order: 1, ts: 1, v: 7, published: 10 },
        { user: 1, order: 1, ts: 1, v: 7, published: 20 },
        { user: 1, order: 2, ts: 11, v: 3, published: 20 },
      ],
    },
  );
  assert.equal(store.fetchGroupBy('orders', { user: 1 }, 9).count, null);
  assert.equal(store.fetchGroupBy('orders', { user: 1 }, 19).count, 1);
  assert.equal(store.fetchGroupBy('orders', { user: 1 }, 20).v_sum, 10);
});

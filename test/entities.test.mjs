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

test('windowed entities follow the winning revision across station, visibility and time changes', () => {
  const rides = {
    name: 'rides',
    keys: ['station'],
    accuracy: 'temporal',
    windowMode: 'sliding',
    sources: [
      {
        kind: 'entities',
        primaryKey: ['city', 'trip'],
        snapshotTable: 'base',
        snapshotTimeColumn: 'recorded',
        mutationTable: 'edits',
        mutationTimeColumn: 'recorded',
        reversalColumn: 'deleted',
        query: { timeColumn: 'ended', availableAtColumn: 'known', sequenceColumn: 'revision' },
      },
    ],
    aggregations: [
      { operation: 'count', windows: ['10s', '30s'] },
      { operation: 'sum', inputColumn: 'fare', windows: ['30s'] },
    ],
  };
  const trip = 9007199254740993n;
  const row = (station, ended, recorded, fare, extra = {}) => ({
    station,
    ended,
    recorded,
    known: recorded,
    fare,
    trip,
    city: '東京',
    revision: 1,
    deleted: false,
    ...extra,
  });
  const store = new FeatureStore({ groupBys: [rides] });
  store.ingest('edits', [
    row('east', 4_000, 15_000, 30, { known: 18_000 }),
    row('west', 8_000, 8_010, 10),
    row('west', 9_000, 10_000, 20, { trip: trip - 1n }),
    row('west', 10_000, 10_000, 40, { city: 'Berlin' }),
  ]);
  const at = (s, station, t) => s.fetchGroupBy('rides', { station }, t);
  const result = (recent, total, cents) => ({
    count_10s: recent,
    count_30s: total,
    fare_sum_30s: cents,
  });
  assert.deepEqual(at(store, 'west', 10_000), result(2, 2, 30));
  assert.deepEqual(at(store, 'west', 17_999), result(3, 3, 70));
  assert.deepEqual(at(store, 'east', 17_999), result(null, null, null));
  assert.deepEqual(at(store, 'east', 18_000), result(null, 1, 30));
  assert.deepEqual(at(store, 'west', 18_000), result(2, 2, 60));
  // An older event time in a new correction still displaces the prior version.
  store.ingest('edits', [
    row('east', -20_000, 19_000, 100),
    row('west', 9_000, 19_000, 0, { trip: trip - 1n, deleted: true }),
    row('west', 10_000, 19_000, 70, { city: 'Berlin', revision: 3 }),
    row('west', 10_000, 19_000, 60, { city: 'Berlin', revision: 2 }),
  ]);
  store.ingest('base', [row('east', 17_000, 21_000, 80)]);
  for (const current of [store, FeatureStore.restore(store.checkpoint())]) {
    assert.deepEqual(at(current, 'east', 19_000), result(null, null, null));
    assert.deepEqual(at(current, 'west', 20_000), result(1, 1, 70));
    assert.deepEqual(at(current, 'west', 20_001), result(null, 1, 70));
    assert.deepEqual(current.snapshot('rides', 21_000), [{ station: 'east', ...result(1, 1, 80) }]);
    assert.deepEqual(current.snapshot('rides', 47_000), [
      { station: 'east', ...result(null, 1, 80) },
    ]);
    assert.deepEqual(current.snapshot('rides', 47_001), []);
  }
});

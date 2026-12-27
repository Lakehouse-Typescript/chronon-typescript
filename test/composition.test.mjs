import test from 'node:test';
import assert from 'node:assert/strict';
import { analyze, importChronon, FeatureStore } from 'chronon-typescript';
import { xgboostRows } from 'chronon-typescript/integrations';

const user = {
  name: 'user',
  keys: ['id'],
  sources: [{ table: 'orders', topic: 'live' }],
  aggregations: [{ operation: 'sum', inputColumn: 'amount' }],
};
const activity = { name: 'activity', left: { table: 'visits' }, joinParts: [{ groupBy: 'user' }] };
const data = {
  orders: [
    { id: 1, ts: 0, amount: 10 },
    { id: 1, ts: 5, amount: 4 },
    { id: 2, ts: 3, amount: 6 },
  ],
  visits: [
    { id: 1, request: 1, ts: 5, city: 'berlin' },
    { id: 1, request: 2, ts: 6, city: 'berlin' },
    { id: 2, request: 3, ts: 7, city: 'berlin' },
  ],
};

test('chained features honor each upstream observation time and refresh after late events', () => {
  const city = {
    name: 'city',
    keys: ['city'],
    accuracy: 'temporal',
    sources: [{ kind: 'join', join: 'activity' }],
    aggregations: [{ operation: 'sum', inputColumn: 'user_amount_sum' }],
  };
  const config = { groupBys: [city, user], joins: [activity] };
  const store = new FeatureStore(config, data);
  const fetch = (at) => store.fetchGroupBy('city', { city: 'berlin' }, at).user_amount_sum_sum;
  assert.equal(fetch(5), null);
  assert.equal(fetch(6), 10);
  assert.equal(fetch(7), 24);
  assert.equal(fetch(8), 30);
  const saved = store.checkpoint();
  store.ingest('orders', [{ id: 1, ts: 2, amount: 7 }]);
  assert.equal(fetch(8), 44);
  assert.equal(FeatureStore.restore(saved).snapshot('city', 8)[0].user_amount_sum_sum, 30);
  assert.throws(
    () => analyze({ groupBys: [city], joins: [{ ...activity, joinParts: [{ groupBy: 'city' }] }] }),
    /Cycle/,
  );
});

test('bootstrap preserves logged nulls, skips covered features and leaves online values live', () => {
  const join = {
    ...activity,
    bootstrapParts: [
      {
        table: 'logged',
        keyColumns: ['request'],
        query: { selects: { user_amount_sum: 'value' } },
      },
    ],
  };
  const store = new FeatureStore(
    { groupBys: [user], joins: [join] },
    {
      ...data,
      logged: [
        { request: 1, value: null },
        { request: 2, value: 22 },
      ],
    },
  );
  assert.deepEqual(
    store.backfill('activity').map((r) => r.user_amount_sum),
    [null, 22, 6],
  );
  assert.equal(store.fetchJoin('activity', { id: 1 }, 5).user_amount_sum, 10);
  assert.equal(store.backfill('activity', [{ ts: 5, request: 2 }])[0].user_amount_sum, 22);
  store.ingest('logged', [{ request: 1, value: 4 }]);
  assert.throws(() => store.backfill('activity'), { code: 'CONFLICT' });
});

test('label joins use a separate landing date and never enter online reads or model columns', () => {
  const labels = {
    name: 'outcome',
    keys: ['id'],
    accuracy: 'temporal',
    sources: [{ table: 'purchases' }],
    aggregations: [{ operation: 'count', windows: ['7d'] }],
  };
  const join = {
    ...activity,
    labelPart: { labels: [{ groupBy: 'outcome' }], leftStartOffset: 7, leftEndOffset: 7 },
  };
  const store = new FeatureStore(
    { groupBys: [user, labels], joins: [join] },
    {
      orders: [
        { id: 1, ts: '2026-01-01', amount: 5 },
        { id: 1, ts: '2026-01-03', amount: 100 },
      ],
      purchases: [
        { id: 1, ts: '2026-01-03' },
        { id: 1, ts: '2026-01-09' },
      ],
      visits: [
        { id: 1, ts: '2026-01-01' },
        { id: 1, ts: '2026-01-02' },
        { id: 1, ts: '2026-01-03' },
      ],
    },
  );
  const training = store.trainingSet('activity', undefined, { labelDate: '2026-01-09' });
  assert.deepEqual(training.rows, [
    { id: 1, ts: '2026-01-02', user_amount_sum: 5, outcome_count_7d: 1 },
  ]);
  assert.deepEqual(xgboostRows(training), [{ user_amount_sum: 5 }]);
  assert.deepEqual(store.fetchJoin('activity', { id: 1 }, '2026-01-02'), { user_amount_sum: 5 });
  assert.equal(store.backfill('activity').length, 3);
});

test('compiled JSON maps nested Thrift IDs, query expressions and derived columns', () => {
  const groupBy = {
    metaData: { name: 'team.buy.v1', online: 1 },
    accuracy: 0,
    keyColumns: ['user'],
    sources: [
      {
        events: {
          table: 'purchases',
          query: {
            selects: { user: 'uid', price: 'if(paid, amount, 0)' },
            timeColumn: 'UNIX_TIMESTAMP(created) * 1000',
            setups: [],
          },
        },
      },
    ],
    aggregations: [
      { operation: 7, inputColumn: 'price', windows: [{ length: 1, timeUnit: 1 }] },
      { operation: 12, inputColumn: 'price', argMap: { k: '128', percentiles: '[0.5]' } },
    ],
  };
  const join = {
    metaData: { name: 'team.join' },
    left: { events: { table: 'labels', query: { selects: { id: 'subject' }, timeColumn: 'ts' } } },
    joinParts: [{ groupBy, keyMapping: { id: 'user' } }],
    derivations: [{ name: 'sum', expression: 'team_buy_v1_price_sum_1d' }],
  };
  const config = importChronon([groupBy, join]);
  assert.equal(config.groupBys.length, 1);
  const store = new FeatureStore(config, {
    purchases: [{ uid: 1, created: '2026-01-02 00:00:05', paid: true, amount: 7 }],
    labels: [{ subject: 1, ts: '2026-01-02T00:00:06Z' }],
  });
  assert.deepEqual(store.backfill('team.join'), [{ id: 1, sum: 7 }]);
  assert.throws(() => importChronon({ ...join, modelTransforms: { models: [1] } }), {
    code: 'INVALID_CONFIG',
  });
  assert.throws(() => importChronon([groupBy, { ...groupBy, accuracy: 1 }]), { code: 'CONFLICT' });
  assert.throws(
    () => importChronon({ ...groupBy, sources: [{ entities: { snapshotTable: 's' } }] }),
    /entityKeys/,
  );
});

test('context, external service and historical GroupBy have a common output schema', async () => {
  const external = {
    source: 'orders',
    keys: ['id'],
    fields: ['price'],
    keyMapping: { customer: 'id' },
    offlineGroupBy: 'user',
    offlineMapping: { price: 'amount_sum' },
  };
  const join = {
    name: 'price',
    joinParts: [],
    externalParts: [external, { source: 'contextual', fields: ['factor'], keys: ['factor'] }],
    derivations: [
      { name: 'total', expression: 'ext_orders_price * coalesce(ext_contextual_factor, 1)' },
    ],
  };
  const store = new FeatureStore({ groupBys: [user], joins: [join] }, { orders: data.orders });
  const keys = { customer: 1, ts: 5, factor: 3 };
  assert.deepEqual(store.backfill('price', [keys]), [{ ...keys, total: 30 }]);
  const service = store.onlineReader('price', {
    orders: async (k, at) => {
      assert.deepEqual(k, { id: 1 });
      assert.equal(at, 5000n);
      return { price: 12 };
    },
  });
  assert.deepEqual(await service(keys, 5), { total: 36 });
  assert.deepEqual(await service({ customer: 1 }, 5), { total: 12 });
  await assert.rejects(service(keys, 5, AbortSignal.abort()), { name: 'AbortError' });
  await assert.rejects(store.onlineReader('price', {})(keys, 5), { code: 'INTEGRATION_ERROR' });
  await assert.rejects(
    store.onlineReader('price', {
      orders() {
        throw new Error('provider unavailable');
      },
    })(keys, 5),
    /External provider failed/,
  );
  assert.throws(
    () =>
      analyze({
        groupBys: [user],
        joins: [{ ...join, externalParts: [{ ...external, offlineMapping: undefined }] }],
      }),
    /Supply offlineMapping/,
  );
});

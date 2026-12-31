import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { FeatureStore, materializeDays, parse, stringify } from 'chronon-typescript';
import { fingerprint } from '../dist/values.js';

const sales = {
  name: 'sales',
  keys: ['id'],
  accuracy: 'temporal',
  sources: [{ table: 'orders' }],
  aggregations: [{ operation: 'sum', inputColumn: 'amount' }],
};
const logged = {
  table: 'logged',
  keyColumns: ['request'],
  query: {
    selects: { sales_amount_sum: 'value' },
    availableAtColumn: 'published',
    timeColumn: 'recorded',
  },
};
const checkout = {
  name: 'checkout',
  left: { table: 'visits' },
  joinParts: [{ groupBy: 'sales' }],
  bootstrapParts: [logged],
};
const project = { groupBys: [sales], joins: [checkout] };
const orders = [
  { id: 1, ts: 1, amount: 10 },
  { id: 1, ts: 5, amount: 5 },
];
const visits = [{ id: 1, ts: 3, request: 7 }];
const late = { request: 7, recorded: 2, published: 3001n, value: 999 };

test('backfill chooses the first visible log per field at the prediction instant', async () => {
  const join = {
    ...checkout,
    bootstrapParts: [
      logged,
      { table: 'fallback', keyColumns: ['request'], query: { availableAtColumn: 'seen' } },
    ],
  };
  const store = new FeatureStore(
    { groupBys: [sales], joins: [join] },
    {
      orders,
      logged: [late, { request: 8, recorded: 4, published: 2, value: 31 }],
      fallback: [{ request: 7, seen: 3, sales_amount_sum: null }],
    },
  );
  const input = [
    [7, 3001n],
    [7, 3000n],
    [7, 2999n],
    [8, 3],
    [8, 4],
    [7, 3],
  ].map(([request, ts]) => ({ id: 1, request, ts }));
  for (const source of [store, FeatureStore.restore(store.checkpoint(), store.version)]) {
    const training = source.trainingSet('checkout', input);
    assert.deepEqual(
      training.rows.map((row) => row.sales_amount_sum),
      [999, null, 10, 10, 31, null],
    );
    const stream = source.backfillStream('checkout', input, { batchSize: 2 });
    assert.deepEqual((await Array.fromAsync(stream)).flat(), training.rows);
    assert.equal(source.fetchJoin('checkout', { id: 1 }, 4).sales_amount_sum, 10);
    const [override] = source.backfill('checkout', [{ ...input[0], asOf: 2 }], {
      timeColumn: 'asOf',
    });
    assert.equal(override.sales_amount_sum, 10);
  }
});

test('a chained feature keeps the observation clock and waits for both publication times', () => {
  const left = {
    table: 'visits',
    query: {
      selects: { id: 'id', request: 'request', event: 'event', ready: 'ready' },
      availableAtColumn: 'observed',
    },
  };
  const source = {
    kind: 'join',
    join: 'checkout',
    query: { timeColumn: 'event', availableAtColumn: 'ready' },
  };
  const byVisit = { keys: ['id'], accuracy: 'temporal', sources: [source] };
  const groupBys = [
    sales,
    { ...byVisit, name: 'latest', fields: ['sales_amount_sum'] },
    { ...byVisit, name: 'traffic', aggregations: [{ operation: 'count' }] },
  ];
  const config = { groupBys, joins: [{ ...checkout, left }] };
  const store = new FeatureStore(config, { orders, logged: [late] });
  store.ingest('visits', [
    { id: 1, ts: 8, request: 9, event: 3, observed: 4, ready: 4 },
    { ...visits[0], event: 1, observed: 6, ready: 2 },
    { id: 1, ts: 7, request: 8, event: 2, observed: 5, ready: 9 },
  ]);
  for (const target of [store, FeatureStore.restore(store.checkpoint())]) {
    assert.deepEqual(target.snapshot('latest', 5), []);
    assert.deepEqual(target.snapshot('latest', 6), [{ id: 1, sales_amount_sum: 10 }]);
    assert.deepEqual(target.snapshot('latest', 8), [{ id: 1, sales_amount_sum: 15 }]);
    assert.deepEqual(
      [5, 6, 7, 8, 9].map((t) => target.fetchGroupBy('traffic', { id: 1 }, t).count),
      [null, 1, 1, 2, 3],
    );
  }
});

test('a log with a configured clock needs a valid timestamp on the raw row', () => {
  for (const published of [null, 'yesterday']) {
    const store = new FeatureStore(project, { logged: [{ ...late, published }], visits, orders });
    assert.throws(() => store.trainingSet('checkout'), { code: 'INVALID_TIME' });
  }
  const store = new FeatureStore(project, {
    logged: [{ request: 7, recorded: 2, value: 999 }],
    visits,
    orders,
  });
  assert.throws(() => store.trainingSet('checkout'), { code: 'INVALID_ROW' });
});

test('daily materialization separates earlier timed results and still restores source rows', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'chronon-clock-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const store = new FeatureStore(project, { logged: [late], visits, orders });
  const checkpoint = store.checkpoint();
  const options = { directory, start: '1970-01-01', end: '1970-01-02' };
  const run = () => materializeDays(checkpoint, 'checkout', options);
  const manifest = join(directory, 'manifest.json');
  const old = {
    format: 1,
    source: fingerprint(checkpoint),
    version: fingerprint({ config: project, exactSums: 2 }),
    join: 'checkout',
    labelDate: null,
  };
  await writeFile(manifest, stringify(old));
  await assert.rejects(run(), { code: 'CONFLICT' });
  await rm(manifest);
  assert.equal((await run())[0].status, 'written');
  const day = parse(await readFile(join(directory, '1970-01-01.json'), 'utf8'));
  assert.equal(day.training.rows[0].sales_amount_sum, 10);
  assert.equal((await run())[0].status, 'reused');
  const untimed = {
    groupBys: [sales],
    joins: [{ ...checkout, bootstrapParts: [{ table: 'logged', keyColumns: ['request'] }] }],
  };
  assert.equal(new FeatureStore(untimed).version, fingerprint({ config: untimed, exactSums: 2 }));
});

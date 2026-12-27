import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore, defineProject, importChronon, parse, stringify } from 'chronon-typescript';
import { ingestIceberg, appendTrainingSet, flinkSink } from 'chronon-typescript/integrations';

const project = defineProject({
  groupBys: [
    {
      name: 'g',
      sources: [{ table: 'payments', topic: 'p' }],
      keys: ['id'],
      aggregations: [{ operation: 'sum', inputColumn: 'v' }],
    },
  ],
  joins: [{ name: 'j', joinParts: [{ groupBy: 'g' }] }],
});
const event = { id: 1, v: 10, ts: 0 };
const observation = { id: 1, ts: 1 };

test('malformed data cannot advance stream positions or commit earlier rows of the same poll', () => {
  const store = new FeatureStore(project);
  const input = [
    { offset: 2n, row: event },
    { offset: 3n, row: { ...event, v: '10' } },
  ];
  assert.throws(() => store.ingestStream('payments', '0', input), { code: 'INVALID_ROW' });
  assert.equal(store.offset('payments', '0'), undefined);
  assert.equal(store.stats().tables.payments, 0);
  assert.throws(() => store.ingest('typo', []), { code: 'UNKNOWN_SOURCE' });
  assert.throws(() => store.ingest('payments', [{ ...event, v: Infinity }]), {
    code: 'INVALID_ROW',
  });
  assert.throws(() => parse('{"$bigint":"2.4"}'), { code: 'INVALID_ROW' });
});

test('streamed observations remain distinct when a producer reuses its row object', async () => {
  const store = new FeatureStore(project, { payments: [event] });
  function* reused() {
    const row = { ...observation };
    yield row;
    row.id = 2;
    yield row;
  }
  const [rows] = await Array.fromAsync(store.backfillStream('j', reused()));
  assert.deepEqual(
    rows.map((r) => r.g_v_sum),
    [10, null],
  );
  const stream = store.backfillStream('j', reused(), { batchSize: 1 });
  await stream.next();
  store.ingest('payments', [event]);
  await assert.rejects(stream.next(), { code: 'CONFLICT' });
});

test('partition bounds preserve a preceding baseline when newer history is beyond the end date', () => {
  const store = new FeatureStore(
    {
      groupBys: [
        {
          name: 'g',
          keys: ['id'],
          fields: ['v'],
          sources: [
            {
              kind: 'entities',
              snapshotTable: 'profiles',
              primaryKey: ['id'],
              query: { endPartition: '2026-01-01' },
            },
          ],
        },
      ],
    },
    {
      profiles: [
        { id: 1, v: 1, ds: '2026-01-01' },
        { id: 2, v: 2, ds: '2026-01-02' },
      ],
    },
  );
  assert.deepEqual(store.snapshot('g', '2026-01-03'), [{ id: 1, v: 1 }]);
});

test('Iceberg cancellation honors batch boundaries and mapped rows, and sinks preserve record data', async () => {
  const store = new FeatureStore(project);
  const controller = new AbortController();
  const source = {
    async *scan({ ref }) {
      assert.equal(ref, 'training');
      yield { value: event };
      yield { value: event };
      controller.abort();
      yield { value: event };
    },
  };
  await assert.rejects(
    ingestIceberg(store, 'payments', source, {
      scan: { ref: 'training' },
      signal: controller.signal,
      batchSize: 2,
      map: (x) => x.value,
    }),
    { name: 'AbortError' },
  );
  assert.equal(store.stats().tables.payments, 2);
  await ingestIceberg(store, 'payments', { scan: () => [event] });
  assert.deepEqual(
    await appendTrainingSet(
      { append: async (rows) => rows },
      store.trainingSet('j', [observation]),
      (r) => ({ v: r.g_v_sum }),
    ),
    [{ v: 30 }],
  );
  const updates = flinkSink(store, 'payments');
  const records = async function* () {
    yield { value: event };
  };
  await assert.rejects(updates.write(records(), { signal: controller.signal }), {
    name: 'AbortError',
  });
  assert.deepEqual(await updates.write(records(), { signal: new AbortController().signal }), {
    accepted: 1,
    duplicates: 0,
  });
  assert.deepEqual(
    store
      .fetchMany('join', 'j', [
        { keys: { id: 1 }, at: 1 },
        { keys: { id: 1 }, at: 0 },
      ])
      .map((r) => r.features.g_v_sum),
    [40, null],
  );
});

test('compiled entity keys, external schema, bootstrap and labels round-trip', async () => {
  const group = {
    metaData: { name: 'base' },
    sources: [
      { entities: { snapshotTable: 'records', query: { selects: { id: 'id', score: 'score' } } } },
    ],
    keyColumns: ['id'],
  };
  const struct = (name) => ({ params: [{ name }] });
  const offline = {
    metaData: { name: 'offline' },
    keyColumns: ['id'],
    sources: [{ events: { table: 'history', isCumulative: 0 } }],
    accuracy: 0,
    aggregations: [{ operation: 7, inputColumn: 'n', elementWise: 0 }],
  };
  const config = {
    metaData: { name: 'demo' },
    left: { events: { table: 'labels' } },
    joinParts: [{ groupBy: group }],
    rowIds: ['request'],
    bootstrapParts: [{ table: 'saved' }],
    labelPart: {
      leftStartOffset: 1,
      leftEndOffset: 1,
      labels: [{ groupBy: group, prefix: 'target' }],
    },
    onlineExternalParts: [
      {
        source: {
          metadata: { name: 'model' },
          keySchema: struct('id'),
          valueSchema: struct('count'),
          offlineGroupBy: offline,
        },
      },
    ],
  };
  const entityKeys = { records: ['id'] };
  assert.throws(() => importChronon(config, { entityKeys }), /offlineMapping/);
  const spec = importChronon(config, {
    entityKeys,
    offlineMappings: { model: { count: 'n_sum' } },
  });
  const store = new FeatureStore(parse(stringify(spec)), {
    records: [
      { id: 1, ds: '2026-02-01', score: 3 },
      { id: 1, ds: '2026-02-02', score: 4 },
    ],
    history: [{ id: 1, ts: '2026-01-30', n: 8 }],
    labels: [{ request: 42, id: 1, ts: '2026-02-01' }],
    saved: [{ request: 42, base_score: 2 }],
  });
  const [row] = store.backfill('demo', undefined, { labelDate: '2026-02-02' });
  assert.deepEqual(row, {
    id: 1,
    ts: '2026-02-01',
    request: 42,
    base_score: 2,
    ext_model_count: 8,
    target_base_score: 4,
  });
  assert.deepEqual(
    await store.onlineReader('demo', { model: () => ({ count: 12 }) })({ id: 1 }, '2026-02-01'),
    { base_score: 3, ext_model_count: 12 },
  );
});

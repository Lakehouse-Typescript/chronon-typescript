import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore, compareFeatures, micros, parse, stringify } from 'chronon-typescript';
import { evaluate, History } from '../dist/history.js';
import { compile } from '../dist/plan.js';

test('first_k and last_k stop reading values once both ends of a history are filled', () => {
  const group = {
    name: 'events',
    keys: ['id'],
    sources: [{ table: 'events', topic: 'events' }],
    aggregations: ['first_k', 'last_k'].map((operation) => ({ operation, inputColumn: 'v', k: 3 })),
  };
  const plan = compile({ groupBys: [group] }).groups.get(group.name);
  const history = new History(plan, 0);
  let reads = 0;
  for (let ts = 0; ts < 4096; ts++) {
    const row = {
      id: 1,
      ts,
      get v() {
        reads++;
        return ts;
      },
    };
    history.prepare('events', row, ts)();
  }
  reads = 0;
  assert.deepEqual(evaluate(plan, [history], { id: 1 }, micros(4000)), {
    v_first3: [0, 1, 2],
    v_last3: [3999, 3998, 3997],
  });
  assert.equal(reads, 6);
});

test('first_k and last_k respect publication, window edges and tie order across sources', () => {
  const group = {
    name: 'events',
    keys: ['id'],
    accuracy: 'temporal',
    sources: ['a', 'b'].map((table) => ({
      table,
      query: { sequenceColumn: 'seq', availableAtColumn: 'seen' },
    })),
    aggregations: ['first_k', 'last_k'].flatMap((operation) => [
      { operation, inputColumn: 'v', k: 3, windows: ['1s'] },
      { operation, inputColumn: 'v', k: 1, windows: ['1s'], buckets: ['bucket'] },
    ]),
  };
  const event = (ts, seq, v, seen = ts, bucket = 'x') => ({ id: 1, ts, seq, v, seen, bucket });
  const store = new FeatureStore(
    { groupBys: [group] },
    {
      a: [event(999, 2, ['high']), event(-1, 0, 'old'), event(999, 1, 'a'), event(0, 0, false)],
      b: [
        event(999, 1, 'b'),
        event(999, 1, { n: 1n }, 1000, 'y'),
        event(999, 3, null),
        event(999, 4, 'late', 1001),
        event(1000, 0, 'next'),
      ],
    },
  );
  const read = (at) => store.fetchGroupBy('events', { id: 1 }, at);
  assert.deepEqual(read(1000), {
    v_first3_1s: [false, 'a', 'b'],
    v_last3_1s: [['high'], { n: 1n }, 'b'],
    v_first1_1s_by_bucket: { x: [false], y: [{ n: 1n }] },
    v_last1_1s_by_bucket: { x: [['high']], y: [{ n: 1n }] },
  });
  assert.deepEqual(read(1001).v_last3_1s, ['next', 'late', ['high']]);
  assert.deepEqual(read(1001).v_first3_1s, ['a', 'b', { n: 1n }]);
  assert.deepEqual(read(2000).v_last3_1s, ['next']);
  assert.equal(read(2001).v_last3_1s, null);
});

const config = {
  groupBys: [
    {
      name: 'risk.v1',
      keys: ['id'],
      accuracy: 'temporal',
      fields: ['seq', 'band', 'spend'],
      sources: [
        {
          table: 'vectors',
          query: { timeColumn: 'event_ts', sequenceColumn: 'seq' },
          eventId: ['seq'],
        },
      ],
    },
  ],
  joins: [
    {
      name: 'churn',
      left: { table: 'labels', query: { timeColumn: 'label_ts' } },
      joinParts: [{ groupBy: 'risk.v1', keyMapping: { customer: 'id' } }],
    },
  ],
};
const base = 1709251200000000n;
const vector = (id, t, seq, band) => ({
  id,
  event_ts: base + BigInt(t),
  seq: BigInt(seq),
  band,
  spend: '5.1000',
});
const label = (customer, t) => ({ customer, label_ts: base + BigInt(t), churned: true });
const features = [vector(1, 20, 3, null), vector(1, 10, 1, 'high'), vector(1, 20, 2, 'low')];

test('one complete vector wins at an exact microsecond, including its nulls', () => {
  const labels = [
    label(1, 19),
    label(1, 20),
    label(1, 21),
    label(2, 40),
    label(1, 9),
    label(null, 20),
    label(1, 20),
  ];
  const store = new FeatureStore(config, { vectors: features, labels });
  const rows = store.backfill('churn');
  assert.deepEqual(
    rows.map((r) => r.risk_v1_seq),
    [1n, 3n, 3n, null, null, null, 3n],
  );
  assert.deepEqual(rows[1], {
    ...labels[1],
    risk_v1_seq: 3n,
    risk_v1_band: null,
    risk_v1_spend: '5.1000',
  });
  assert.deepEqual(store.backfill('churn', undefined, { start: base + 20n, end: base + 21n }), [
    rows[1],
    rows[5],
    rows[6],
  ]);
  assert.deepEqual(store.fetchJoin('churn', { customer: 1 }, base + 20n), {
    risk_v1_seq: 3n,
    risk_v1_spend: '5.1000',
    risk_v1_band: null,
  });
  assert.deepEqual(store.snapshot('risk.v1', base + 20n), [
    { id: 1, seq: 3n, band: null, spend: '5.1000' },
  ]);
});

test('randomized as-of joins agree with an independent scan across keys, duplicates and late arrivals', () => {
  let state = 172024;
  const int = (n) => (state = (Math.imul(state, 1664525) + 1013904223) >>> 0) % n;
  const vectors = Array.from({ length: 1300 }, (_, i) =>
    vector(int(29), int(90), i + 1, int(5) ? 'low' : null),
  );
  const labels = Array.from({ length: 850 }, () => label(int(32), int(100)));
  const store = new FeatureStore(config, { vectors: vectors.slice(200).reverse(), labels });
  const snapshot = store.checkpoint();
  const before = store.trainingSet('churn');
  store.ingest('vectors', vectors.slice(0, 200));
  const result = store.trainingSet('churn');
  assert.notEqual(before.digest, result.digest);
  for (const [index, l] of labels.entries()) {
    let best;
    for (const event of vectors) {
      if (event.id !== l.customer || event.event_ts > l.label_ts) continue;
      if (
        !best ||
        event.event_ts > best.event_ts ||
        (event.event_ts === best.event_ts && event.seq > best.seq)
      )
        best = event;
    }
    const expected = {
      risk_v1_seq: best?.seq ?? null,
      risk_v1_band: best?.band ?? null,
      risk_v1_spend: best?.spend ?? null,
    };
    assert.deepEqual(result.rows[index], { ...l, ...expected });
    assert.deepEqual(store.fetchJoin('churn', l, l.label_ts), expected);
  }
  assert.deepEqual(FeatureStore.restore(snapshot, store.version).trainingSet('churn'), before);
  assert.throws(() => FeatureStore.restore(snapshot, 'other'), { code: 'INVALID_CHECKPOINT' });
  assert.throws(() => FeatureStore.restore(snapshot.replace('5.1000', '5.2000')), {
    code: 'INVALID_CHECKPOINT',
  });
});

test('events, offsets, duplicates and failures commit atomically', () => {
  const store = new FeatureStore(config);
  const stream = features.map((row, i) => ({ offset: BigInt(i), row }));
  assert.deepEqual(store.ingestStream('vectors', 'source-0', stream), {
    accepted: 3,
    duplicates: 0,
  });
  const replay = FeatureStore.restore(store.checkpoint());
  assert.deepEqual(replay.ingestStream('vectors', 'source-0', stream), {
    accepted: 0,
    duplicates: 3,
  });
  assert.equal(replay.offset('vectors', 'source-0'), 2n);
  assert.deepEqual(replay.ingest('vectors', features), { accepted: 0, duplicates: 3 });
  const before = replay.checkpoint();
  assert.throws(
    () =>
      replay.ingestBatch([
        { table: 'labels', rows: [label(1, 20)] },
        { table: 'vectors', rows: [vector(3, 2, 1, 'new')] },
      ]),
    { code: 'CONFLICT' },
  );
  assert.throws(
    () =>
      replay.ingestStream('vectors', 'source-0', [
        { offset: 4n, row: vector(4, 1, 8, null) },
        { offset: 5n, row: { id: 5, seq: 10n } },
      ]),
    { code: 'INVALID_ROW' },
  );
  assert.equal(replay.checkpoint(), before);
  assert.throws(() => replay.ingestStream('vectors', 'other', stream.toReversed()), {
    code: 'INVALID_ROW',
  });
});

test('streaming backfills give the same rows in bounded batches and propagate aborts', async () => {
  const store = new FeatureStore(config, { vectors: features });
  const labels = [label(1, 12), label(1, 15), label(1, 19), label(1, 20), label(1, 24)];
  const batches = await Array.fromAsync(store.backfillStream('churn', labels, { batchSize: 2 }));
  assert.deepEqual(
    batches.map((b) => b.length),
    [2, 2, 1],
  );
  assert.deepEqual(batches.flat(), store.backfill('churn', labels));
  await assert.rejects(
    Array.fromAsync(store.backfillStream('churn', labels, { signal: AbortSignal.abort() })),
    { name: 'AbortError' },
  );
});

test('composite keys preserve types, separators, large integers and source isolation', () => {
  const config = {
    groupBys: [
      { name: 'a', sources: [{ table: 'e', topic: 'live' }], fields: ['data'], keys: ['a', 'b'] },
    ],
  };
  const store = new FeatureStore(config);
  const data = [
    { a: 'x|y', b: 'z', ts: 1, data: { n: [1] } },
    { a: 'x', b: 'y|z', ts: 1, data: 2 },
    { a: 1n, b: 'z', ts: 1, data: 3 },
  ];
  store.ingest('e', data);
  data[0].data.n[0] = 9;
  config.groupBys[0].keys.length = 0;
  const result = store.fetchGroupBy('a', data[0], 2);
  assert.deepEqual(result, { data: { n: [1] } });
  result.data.n[0] = 8;
  assert.deepEqual(store.fetchGroupBy('a', data[0], 2), { data: { n: [1] } });
  assert.deepEqual(store.fetchGroupBy('a', { a: 1, b: 'z' }, 2), { data: null });
  assert.deepEqual(store.fetchGroupBy('a', { a: 1n, b: 'z' }, 2), { data: 3 });
  assert.deepEqual(parse(stringify(data)), data);
});

test('accuracy and availability gates include late data only after publication', () => {
  const source = { table: 'e', query: { availableAtColumn: 'seen' } };
  const def = { sources: [source], keys: ['id'], fields: ['v'] };
  const store = new FeatureStore(
    {
      groupBys: [
        { ...def, name: 'live', accuracy: 'temporal' },
        { ...def, name: 'daily' },
      ],
    },
    {
      e: [
        { id: 1, ts: 2, v: 3, seen: 10 },
        { id: 1, ts: 1, v: 2, seen: 1 },
        { id: 1, ts: 6, v: 10, seen: 86400001 },
      ],
    },
  );
  for (const [name, at, v] of [
    ['live', 9, 2],
    ['live', 10, 3],
    ['daily', 100, null],
    ['daily', 86400005, 3],
    ['daily', 172800000, 10],
  ])
    assert.deepEqual(store.fetchGroupBy(name, { id: 1 }, at), { v });
});

test('time parsing preserves offset fractions and rejects ambiguous timestamps', () => {
  assert.equal(micros('2024-03-01T01:00:00.000001+01:00'), base + 1n);
  assert.equal(micros('1969-12-31T23:59:59.999999Z'), -1n);
  assert.equal(micros('1970-01-01'), 0n);
  for (const value of [
    NaN,
    Infinity,
    0.5,
    2 ** 54,
    '2021-02-29',
    '2020-01-01T00:00:00',
    'abc',
    null,
  ])
    assert.throws(() => micros(value), { code: 'INVALID_TIME' });
});

test('skew reports full outer matches, exact decimal tolerance, nulls and missing rows', () => {
  const base = [
    { id: 1, v: null },
    { id: 2, v: 2 },
    { id: 3, v: '123456789123456789.1000' },
    { id: 4, v: [1, 2] },
    { id: 6, v: 42 },
  ];
  const served = [
    { id: 1, v: 1 },
    { id: 2, v: 2 },
    { id: 3, v: '123456789123456789.1050' },
    { id: 4, v: [1, 2.01] },
    { id: 5, v: 0 },
  ];
  const report = compareFeatures(base, served, { keys: ['id'], tolerances: { v: 0.005 } });
  assert.deepEqual(report.totals, {
    match: 1,
    mismatch: 2,
    within_tolerance: 1,
    missing_offline: 1,
    missing_online: 1,
  });
  assert.equal(report.results[2].differences[0].tolerated, true);
  assert.throws(() => compareFeatures(base, [served[0], served[0]], { keys: ['id'] }), {
    code: 'CONFLICT',
  });
});

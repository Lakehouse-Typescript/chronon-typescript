import assert from 'node:assert/strict';
import test from 'node:test';
import { analyze, compileExpression, FeatureStore, Operation } from 'chronon-typescript';

function group(aggregations, overrides = {}) {
  return {
    name: 'events',
    keys: ['user'],
    sources: [{ table: 'events', topic: 'live' }],
    aggregations,
    ...overrides,
  };
}
function run(aggregations, values) {
  const store = new FeatureStore(
    { groupBys: [group(aggregations)] },
    { events: values.map((v, ts) => ({ v, ts, user: 1 })) },
  );
  return store.fetchGroupBy('events', { user: 1 }, values.length);
}

test('all twenty operations follow Chronon naming and skip nulls', () => {
  const aggs = Object.values(Operation).map((operation) => ({
    operation,
    inputColumn: 'v',
    ...(['first_k', 'last_k', 'top_k', 'bottom_k', 'bounded_unique_count'].includes(operation)
      ? { k: 2 }
      : {}),
    ...(operation === 'approx_percentile' ? { percentiles: [0, 0.5, 1] } : {}),
  }));
  const result = run(aggs, [2, 1, null, 2, 3]);
  assert.equal(Object.keys(result).length, 20);
  assert.deepEqual(result, {
    v_min: 1,
    v_max: 3,
    v_first: 2,
    v_last: 3,
    v_unique_count: 3,
    v_approx_unique_count: 3,
    v_count: 4,
    v_sum: 8,
    v_average: 2,
    v_variance: 0.5,
    v_skew: 0,
    v_kurtosis: -1,
    v_approx_percentile: [1, 2, 3],
    v_last2: [3, 2],
    v_first2: [2, 1],
    v_top2: [3, 2],
    v_bottom2: [1, 2],
    v_histogram: { 1: 1, 2: 2, 3: 1 },
    v_approx_histogram_k: { 1: 1, 2: 2, 3: 1 },
    v_bounded_unique_count: 2,
  });
  assert.ok(Object.values(run(aggs, [null, null])).every((v) => v === null));
});

test('large finite inputs retain their mean and constant variance across cached blocks', () => {
  const average = { operation: 'average', inputColumn: 'v' };
  const stats = ['variance', 'skew', 'kurtosis'].map((operation) => ({
    operation,
    inputColumn: 'v',
  }));
  for (const size of [1, 4, 64, 128, 129]) {
    assert.deepEqual(run([average, ...stats], Array(size).fill(1e200)), {
      v_average: 1e200,
      v_variance: 0,
      v_skew: null,
      v_kurtosis: null,
    });
  }
  for (const size of [1, 64]) {
    const values = [...Array(size).fill(1e308), ...Array(size).fill(-1e308)];
    assert.deepEqual(run([average], values), { v_average: 0 });
  }
});

test('small differences survive a large common offset in all four statistics', () => {
  const stats = ['average', 'variance', 'skew', 'kurtosis'].map((operation) => ({
    operation,
    inputColumn: 'v',
  }));
  for (const origin of [1e16, -1e16]) {
    const values = [origin, origin + 2, origin + 4, origin + 6];
    for (const input of [values, values.toReversed()]) {
      const result = run(stats, input);
      assert.equal(result.v_average, origin + 3);
      assert.equal(result.v_variance, 5);
      assert.equal(result.v_skew, 0);
      assert.ok(Math.abs(result.v_kurtosis + 1.36) < 1e-14);
    }
  }
});

test('average rounds once after cancellation, including across cached blocks', () => {
  const avg = [{ operation: 'average', inputColumn: 'v' }];
  const max = Number.MAX_VALUE;
  const min = Number.MIN_VALUE;
  for (const [values, expected] of [
    [[1e16, 1, -1e16], 1 / 3],
    [[1e16, 1e16 + 2, 1e16 + 2], 1e16 + 2],
    [[max, max, 1, -max, -max], 0.2],
    [[max, max, max], max],
    [[min, 0], 0],
    [[min, 2 * min], 2 * min],
    [[-min, -2 * min], -2 * min],
    [[...Array(64).fill(max), 3, ...Array(64).fill(-max)], 3 / 129],
    [[...Array(64).fill(3), ...Array(64).fill(1.5)], 2.25],
  ]) {
    assert.equal(run(avg, values).v_average, expected);
    assert.equal(run(avg, values.toReversed()).v_average, expected);
  }
});

test('sum rounds once after cancellation and rejects only a non-finite final total', () => {
  const sum = [{ operation: 'sum', inputColumn: 'v' }];
  const max = Number.MAX_VALUE;
  const min = Number.MIN_VALUE;
  for (const [values, expected] of [
    [[1e40, 1, 1e16, -1e40, -1e16], 1],
    [[0.1, 0.2, -0.3], 2 ** -55],
    [[max, max, min, -max, -max], min],
    [[max, 2 ** 970, -min], max],
    [[1, 2 ** -53], 1],
    [[1, 2 ** -53, min], 1 + Number.EPSILON],
    [[-1, -(2 ** -53), -min], -1 - Number.EPSILON],
    [[Number.MAX_SAFE_INTEGER, 2, -Number.MAX_SAFE_INTEGER], 2],
    [[Number.MAX_SAFE_INTEGER, 2, 0n], 9007199254740993n],
  ]) {
    assert.equal(run(sum, values).v_sum, expected);
    assert.equal(run(sum, values.toReversed()).v_sum, expected);
  }
  for (const sign of [-1, 1]) {
    assert.throws(() => run(sum, [sign * max, sign * max]), { code: 'INVALID_ROW' });
    assert.throws(() => run(sum, [sign * max, sign * 2 ** 970]), { code: 'INVALID_ROW' });
  }
});

test('vectors, lists, maps, booleans, bigint and sparse buckets', () => {
  const sum = { inputColumn: 'v', operation: 'sum' };
  const avg = { inputColumn: 'v', operation: 'average', elementWise: true };
  assert.deepEqual(
    run(
      [sum, avg],
      [
        [1, 2, 3],
        [4, 5, 6],
      ],
    ),
    { v_sum: 21, v_average: [2.5, 3.5, 4.5] },
  );
  assert.deepEqual(
    run(
      [sum],
      [
        { a: 1, b: 2 },
        { b: 3, c: 4 },
      ],
    ),
    { v_sum: { a: 1, b: 5, c: 4 } },
  );
  assert.throws(() => run([avg], [[1, 2], [1]]), { code: 'INVALID_ROW' });
  assert.throws(() => run([avg], [[1, null]]), { code: 'INVALID_ROW' });
  assert.deepEqual(run([sum], [9007199254740993n, 100n]), { v_sum: 9007199254741093n });
  assert.deepEqual(run([sum], [true, true, false, null]), { v_sum: 2 });
  assert.deepEqual(run([sum], [1e16, 1, -1e16]), { v_sum: 1 });
  assert.deepEqual(run([{ inputColumn: 'v', operation: 'last' }], [[1, 2], null]), {
    v_last: [1, 2],
  });
  const store = new FeatureStore(
    { groupBys: [group([{ ...sum, buckets: ['channel', 'device'], windows: ['1h', '1d'] }])] },
    {
      events: [
        { user: 1, v: 2, ts: 0, channel: '__proto__', device: 'mobile' },
        { user: 1, v: 5, ts: 3_600_000, channel: 'ads', device: null },
      ],
    },
  );
  const row = store.fetchGroupBy('events', { user: 1 }, 3_900_000);
  assert.deepEqual(row, {
    v_sum_1h_by_channel: { ads: 5 },
    v_sum_1d_by_channel: { ['__proto__']: 2, ads: 5 },
    v_sum_1h_by_device: null,
    v_sum_1d_by_device: { mobile: 2 },
  });
});

test('sliding and sawtooth windows honor distinct lower bounds and strict head including pre-epoch', () => {
  const agg = [{ operation: 'count', windows: ['1h', '12h', '12d', '1s'] }];
  const t = 3_742_000;
  const times = [
    -12 * 86400000 + 3600000,
    3600000 - 43200000,
    0,
    141999,
    142000,
    t - 1000,
    t - 1,
    t,
  ];
  const store = new FeatureStore(
    { groupBys: [group(agg), group(agg, { name: 'exact', windowMode: 'sliding' })] },
    { events: times.map((ts) => ({ ts, user: 1 })) },
  );
  assert.deepEqual(store.fetchGroupBy('events', { user: 1 }, t), {
    count_1h: 5,
    count_12h: 6,
    count_12d: 7,
    count_1s: 2,
  });
  assert.deepEqual(store.fetchGroupBy('exact', { user: 1 }, t), {
    count_1h: 3,
    count_12h: 5,
    count_12d: 6,
    count_1s: 2,
  });
  assert.deepEqual(store.fetchGroupBy('events', { user: 1 }, 0).count_1h, null);
});

test('windowed aggregates match a raw scan over shuffled data including delayed visibility', () => {
  let seed = 41;
  const random = (n) => (seed = Math.imul(seed, 48271) >>> 0) % n;
  const events = Array.from({ length: 1500 }, (_, seq) => {
    const ts = random(20000) - 10000;
    return { ts, seen: ts + random(300), seq, user: random(5), v: random(10) };
  });
  const def = group(
    ['sum', 'count', 'last_k'].map((operation) => ({
      operation,
      inputColumn: 'v',
      windows: ['2s'],
      ...(operation === 'last_k' ? { k: 3 } : {}),
    })),
    {
      sources: [
        {
          table: 'events',
          topic: 'live',
          query: { availableAtColumn: 'seen', sequenceColumn: 'seq' },
        },
      ],
    },
  );
  const store = new FeatureStore({ groupBys: [def] }, { events: events.toReversed() });
  for (let i = 0; i < 250; i++) {
    const at = random(22000) - 11000,
      user = random(6);
    const list = events
      .filter((e) => e.user === user && e.ts >= at - 2000 && e.ts < at && e.seen <= at)
      .sort((a, b) => a.ts - b.ts || a.seq - b.seq);
    assert.deepEqual(store.fetchGroupBy('events', { user }, at), {
      v_sum_2s: list.length ? list.reduce((s, e) => s + e.v, 0) : null,
      v_count_2s: list.length || null,
      v_last3_2s: list.length
        ? list
            .slice(-3)
            .reverse()
            .map((e) => e.v)
        : null,
    });
  }
});

test('sketch updates are deterministic across checkpoint recovery and accurate at scale', () => {
  const aggs = [
    { operation: 'approx_unique_count', inputColumn: 'v', k: 13 },
    { operation: 'approx_percentile', inputColumn: 'v', k: 200 },
  ];
  const events = Array.from({ length: 15000 }, (_, v) => ({ v, ts: v, user: 1 }));
  const store = new FeatureStore({ groupBys: [group(aggs)] }, { events });
  const result = store.fetchGroupBy('events', { user: 1 }, 20000);
  assert.ok(Math.abs(result.v_approx_unique_count - 15000) < 700);
  assert.ok(Math.abs(result.v_approx_percentile[0] - 7500) < 300);
  assert.deepEqual(
    FeatureStore.restore(store.checkpoint()).fetchGroupBy('events', { user: 1 }, 20000),
    result,
  );
});

test('SQL projections, filters, ordering across sources, context and derived keys are shared by online and offline', () => {
  const spec = group(
    [
      { operation: 'last_k', inputColumn: 'price', k: 3 },
      { operation: 'sum', inputColumn: 'price' },
    ],
    {
      sources: ['a', 'b'].map((table) => ({
        table,
        topic: table,
        query: {
          selects: { user: 'uid', price: 'cast(amount as double)' },
          wheres: ["action = 'buy' AND attrs['active'] = true"],
          startPartition: '2024-01-01',
        },
      })),
      derivations: [
        { name: '*', expression: '*' },
        { name: 'discount', expression: 'price_sum / 2' },
      ],
    },
  );
  const join = {
    name: 'basket',
    joinParts: [{ groupBy: 'events', prefix: 'buyer', keyMapping: { id: 'user' } }],
    context: ['factor'],
    derivations: [
      { name: 'recent', expression: 'buyer_events_price_last3[0]' },
      { name: 'score', expression: 'coalesce(buyer_events_discount,0) * factor' },
    ],
  };
  const e = (ts, price, action = 'buy') => ({
    uid: 1,
    action,
    ts,
    amount: String(price),
    ds: '2024-02-15',
    attrs: { active: true },
  });
  const store = new FeatureStore(
    { groupBys: [spec], joins: [join] },
    { a: [e(5, 6), e(1, 10), e(8, 7, 'cancel')], b: [e(3, 2), { ...e(6, 10), ds: '2023-12-31' }] },
  );
  const keys = { id: 1, ts: 10, factor: 3 };
  assert.deepEqual(store.fetchJoin('basket', keys, 10), { score: 27, recent: 6 });
  assert.deepEqual(store.backfill('basket', [keys]), [{ ...keys, score: 27, recent: 6 }]);
  assert.deepEqual(store.fetchJoin('basket', { id: 2, factor: 4 }, 10), { score: 0, recent: null });
  assert.throws(() => store.backfill('basket', [{ ...keys, score: 1 }]), { code: 'CONFLICT' });
});

test('SQL resolves nulls, lazy branches, arithmetic, quoting, and only declared inputs', () => {
  for (const [sql, expected] of [
    ['null and false', false],
    ['null OR true', true],
    ['not (null or false)', null],
    ["case when x is null then 'it''s fine' else absent end", "it's fine"],
    ['if(false, missing, 3 + 4 * 5)', 23],
    ['sqrt(-1)', null],
    ['1 / 0', null],
    ['coalesce(x, 0)', 0],
    ['cast(`a b` as int)', 3],
    ['greatest(1, null, 4)', 4],
    ["concat(lower('A'), upper('b'))", 'aB'],
    ["attrs['missing']", null],
    ['attrs.count', 2],
  ])
    assert.equal(
      compileExpression(sql)({ x: null, 'a b': '3', attrs: { count: 2 } }),
      expected,
      sql,
    );
  for (const sql of [
    'x; select 2',
    '1 +',
    'new Date()',
    'globalThis()',
    '(1',
    'avg(x)',
    'x is true',
    'x = 2 more',
    '',
  ])
    assert.throws(() => compileExpression(sql), { code: 'INVALID_EXPRESSION' }, sql);
  assert.throws(() => compileExpression('label + 1', new Set(['safe'])), {
    code: 'INVALID_EXPRESSION',
  });
});

test('definition errors fail before any reads', () => {
  const sum = { operation: 'sum', inputColumn: 'v' };
  for (const g of [
    group([]),
    group([sum, sum]),
    group([{ ...sum, windows: ['0h'] }]),
    group([{ operation: 'first_k', inputColumn: 'v' }]),
    group([sum], { keys: [] }),
    group([sum], { fields: ['v'] }),
    group([sum], { accurracy: 'snapshot' }),
    group([{ operation: 'approx_percentile', inputColumn: 'v', percentiles: [2] }]),
  ])
    assert.throws(() => analyze({ groupBys: [g] }), { code: 'INVALID_CONFIG' });
  assert.throws(
    () =>
      analyze({
        groupBys: [group([sum])],
        joins: [{ name: 'x', joinParts: [{ groupBy: 'events', keyMapping: { id: 'unknown' } }] }],
      }),
    { code: 'INVALID_CONFIG' },
  );
});

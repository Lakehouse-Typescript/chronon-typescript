import assert from 'node:assert/strict';
import test from 'node:test';
import { analyze, compileExpression, FeatureStore } from 'chronon-typescript';
import { fingerprint } from '../dist/values.js';

const id = 9007199254740993n;

test('integer literals and filters distinguish adjacent keys above 2^53', () => {
  for (const value of [id, -id, 2n ** 63n - 1n, -(2n ** 63n), 2n ** 127n - 1n]) {
    for (const delta of [-1n, 0n, 1n]) {
      const row = { key: value + delta };
      assert.equal(compileExpression('key = ' + value)(row), delta === 0n);
      assert.equal(compileExpression('key < ' + value)(row), delta < 0n);
      assert.equal(compileExpression('key >= ' + value)(row), delta >= 0n);
    }
    assert.equal(compileExpression('cast(' + value + ' as bigint)')({}), value);
  }
  assert.equal(compileExpression('9007199254740991')({}), Number.MAX_SAFE_INTEGER);
  assert.equal(compileExpression('1.25e2')({}), 125);
  assert.equal(compileExpression("'9007199254740993'")({}), String(id));
  assert.throws(() => compileExpression('1e500'), { code: 'INVALID_EXPRESSION' });
});

test('integer calculations retain exact values, including nulls and signed remainders', () => {
  for (const [sql, expected] of [
    ['id + 1', id + 1n],
    ['1 - id', 1n - id],
    ['-id * 10', -id * 10n],
    ['-id % 10', -3n],
    ['id % 0', null],
    ['id / 0', null],
    ['id + null', null],
    ['least(id, 9007199254740994, null)', id],
    ['greatest(id, 1, null)', id],
    ['least(id, 0.25)', 0.25],
    ['abs(-id)', id],
    ['round(id)', id],
    ['floor(id)', id],
    ['ceil(id)', id],
    ['nullif(id - 9007199254740993, 0)', null],
    ['nullif(1, cast(1 as bigint))', null],
    ['nullif(1, 1.25)', 1],
    ['cast(cast(1 as bigint) as boolean)', true],
    ['cast(cast(0 as bigint) as boolean)', false],
    ['cast(3 as bigint) / 2', 1.5],
    ['cast(3 as bigint) + 0.5', 3.5],
    ['cast(9007199254740993 as int)', null],
    ['cast(9007199254740991 + 2 as bigint)', null],
    ['cast(9007199254740991 as bigint) + 2', id],
    ['least(id, 1)', 1n],
    ['greatest(1, cast(1 as bigint))', 1n],
    ['least(null, null)', null],
  ])
    assert.equal(compileExpression(sql)({ id }), expected, sql);
  assert.throws(() => compileExpression('id + 0.5')({ id }), { code: 'INVALID_ROW' });
  assert.throws(() => compileExpression('greatest(id, true)')({ id }), { code: 'INVALID_ROW' });
  const items = ['first', 'second'];
  assert.equal(compileExpression('items[id % 2]')({ id, items }), 'second');
  assert.equal(compileExpression('items[id]')({ id, items }), null);
  assert.throws(() => compileExpression('items[-id]')({ id, items }), { code: 'INVALID_ROW' });
});

test('capped bigint totals keep their type when a different argument wins', () => {
  const selects = {
    capped: 'least(cast(units as bigint), 100)',
    floor: 'greatest(100, cast(units as bigint))',
  };
  const group = {
    name: 'sales',
    keys: ['store'],
    accuracy: 'temporal',
    sources: [{ table: 'orders', query: { selects } }],
    aggregations: Object.keys(selects).map((inputColumn) => ({ operation: 'sum', inputColumn })),
  };
  const orders = Array.from({ length: 300 }, (_, i) => ({
    store: 1,
    ts: i,
    units: String(99 + (i % 3)),
  }));
  for (const rows of [orders, orders.toReversed()]) {
    const store = new FeatureStore({ groupBys: [group] }, { orders: rows });
    assert.deepEqual(store.fetchGroupBy('sales', { store: 1 }, 300), {
      capped_sum: 29900n,
      floor_sum: 30100n,
    });
  }
});

test('bigint sums accept integer defaults and preserve corrected cached subtotals', () => {
  const total = (values, expression) => {
    const source = { table: 'sales' };
    if (expression) source.query = { selects: { v: expression } };
    const group = {
      name: 'sales',
      keys: ['id'],
      accuracy: 'temporal',
      sources: [source],
      aggregations: [{ operation: 'sum', inputColumn: 'v' }],
    };
    const sales = values.map((v, ts) => ({ id: 1, ts, v }));
    const store = new FeatureStore({ groupBys: [group] }, { sales });
    return store.fetchGroupBy('sales', { id: 1 }, sales.length).v_sum;
  };
  assert.equal(total(['3', null], 'coalesce(cast(v as bigint) * 2, 0)'), 6n);
  const block = Array(128).fill(Number.MAX_SAFE_INTEGER);
  block[0] = 2;
  const wide = Array(128).fill(-id);
  for (const values of [
    [...block, ...wide],
    [...wide, ...block],
  ]) {
    const expected = values.reduce((sum, n) => sum + BigInt(n), 0n);
    assert.equal(total(values), expected);
    assert.equal(total(values.toReversed()), expected);
  }
  assert.equal(total([1, 2, 3]), 6);
  for (const values of [
    [id, 0.5],
    [0.5, 0.5, id],
    [id, 1e16],
    [1e16, id],
  ])
    assert.throws(() => total(values), { code: 'INVALID_ROW' });
});

test('only the selected account funds the feature across a restart, replay and backfill', () => {
  const query = {
    wheres: ['cast(ref as bigint) = 9007199254740993'],
    selects: { total: 'cast(units as bigint) * 100' },
  };
  const group = {
    name: 'sales',
    keys: ['store'],
    sources: [{ table: 'orders', topic: 'orders', query }],
    aggregations: [{ operation: 'sum', inputColumn: 'total' }],
  };
  const plan = {
    groupBys: [group],
    joins: [
      {
        name: 'report',
        joinParts: [{ groupBy: 'sales' }],
        derivations: [{ name: 'net', expression: 'sales_total_sum - 99' }],
      },
    ],
  };
  const rows = [id - 1n, id, id + 1n].map((ref, i) => ({
    offset: BigInt(i),
    row: { store: 4, ref: String(ref), ts: 1, units: i === 1 ? String(id) : '1' },
  }));
  const store = new FeatureStore(plan);
  store.ingestStream('orders', '0', rows);
  const checkpoint = store.checkpoint();
  const restored = FeatureStore.restore(checkpoint, analyze(plan).version);
  assert.deepEqual(restored.ingestStream('orders', '0', rows), { accepted: 0, duplicates: 3 });
  const net = id * 100n - 99n;
  for (const target of [store, restored]) {
    assert.deepEqual(target.fetchJoin('report', { store: 4 }, 2), { net });
    assert.deepEqual(target.trainingSet('report', [{ store: 4, ts: 2 }]).rows, [
      { store: 4, ts: 2, net },
    ]);
  }
  assert.throws(() => FeatureStore.restore(checkpoint, fingerprint(plan)), {
    code: 'INVALID_CHECKPOINT',
  });
});

test('computed fields get a fresh cache version while simple projections keep their version', () => {
  const source = { table: 'orders' };
  const group = { name: 'sales', keys: ['store'], fields: ['v'], sources: [source] };
  const project = (query) => ({ groupBys: [{ ...group, sources: [{ ...source, query }] }] });
  for (const query of [{}, { selects: { v: 'amount' }, timeColumn: 'created' }]) {
    const plan = project(query);
    assert.equal(analyze(plan).version, fingerprint(plan));
  }
  for (const query of [
    { selects: { v: 'amount + 1' } },
    { wheres: ['id = 9007199254740993'] },
    { timeColumn: 'ts - 1' },
  ]) {
    const plan = project(query);
    assert.notEqual(analyze(plan).version, fingerprint(plan));
  }
  const join = { name: 'report', joinParts: [{ groupBy: 'sales' }] };
  const query = { wheres: ['id = 9007199254740993'] };
  for (const extra of [
    { derivations: [{ name: 'net', expression: 'sales_v - 1' }] },
    { left: { table: 'requests', query } },
    { bootstrapParts: [{ table: 'logs', keyColumns: ['request'], query }] },
  ]) {
    const plan = { groupBys: [group], joins: [{ ...join, ...extra }] };
    assert.notEqual(analyze(plan).version, fingerprint(plan));
  }
});

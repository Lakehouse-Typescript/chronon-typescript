import assert from 'node:assert/strict';
import test from 'node:test';
import { analyze, compileExpression, FeatureStore, importChronon } from 'chronon-typescript';
import { fingerprint } from '../dist/values.js';

test('round breaks ties away from zero without moving adjacent doubles across the tie', () => {
  const round = compileExpression('round(amount)');
  for (const [amount, expected] of [
    [-2.5, -3],
    [-0.5, -1],
    [-0.49999999999999994, 0],
    [-0, 0],
    [0.49999999999999994, 0],
    [0.5, 1],
    [2.5, 3],
    [-9007199254740993n, -9007199254740993n],
    [null, null],
  ])
    assert.equal(round({ amount }), expected);
});

test('length counts Unicode code points in strings and entries in arrays', () => {
  const length = compileExpression('length(label)');
  for (const [label, expected] of [
    ['', 0],
    ['A🚀', 2],
    ['e\u0301', 2],
    ['👩🏽‍💻', 4],
    [['A🚀', null, ''], 3],
    [null, null],
  ])
    assert.equal(length({ label }), expected);
  assert.throws(() => length({ label: 42 }), { code: 'INVALID_ROW' });
});

test('quoted nested fields decode each segment and retain missing and null map semantics', () => {
  const read = compileExpression('`a b`.`x.y`[0].`last``key`', new Set(['a b']));
  const data = { 'last`key': 'correct', '`last``key`': 'decoy' };
  assert.equal(read({ 'a b': { 'x.y': [data] } }), 'correct');
  for (const value of [null, {}, { 'x.y': [] }, { 'x.y': [{}] }])
    assert.equal(read({ 'a b': value }), null);
  assert.equal(compileExpression("a['`x`']")({ a: { '`x`': 2, x: 1 } }), 2);
  assert.throws(() => compileExpression('a.`x`', new Set(['x'])), { code: 'INVALID_EXPRESSION' });
  assert.throws(() => compileExpression("a.'x'"), { code: 'INVALID_EXPRESSION' });
});

test('boolean predicates recognize numeric flags and the SQL text forms', () => {
  const flag = compileExpression('cast(value as boolean)');
  for (const value of [true, -1, 0.125, 2n ** 90n, '  TrUE ', 't', 'Y', 'yes', '1'])
    assert.equal(flag({ value }), true);
  for (const value of [false, -0, 0n, 'false', ' F\n', 'n', 'NO', '0'])
    assert.equal(flag({ value }), false);
  for (const value of [null, '', '2', 'on', 'off', 'other']) assert.equal(flag({ value }), null);
});

test('float converts to binary32 while double retains binary64 precision', () => {
  const cast = compileExpression('cast(value as float)');
  assert.equal(cast({ value: 0.1 }), 0.10000000149011612);
  assert.equal(cast({ value: '16777217' }), 16777216);
  assert.equal(cast({ value: 16777219 }), 16777220);
  assert.equal(cast({ value: 1e-47 }), 0);
  assert.equal(cast({ value: 3.5e38 }), null);
  assert.equal(cast({ value: null }), null);
  for (const value of ['', 'yes', '0b10', '0x10', '1.0.0', 'e4'])
    assert.equal(cast({ value }), null);
  assert.equal(compileExpression('cast(0.1 as double)')({}), 0.1);
  // The closest double to all three inputs is exactly between two floats.
  const halfway = 2n ** 53n + 2n ** 29n;
  for (const sign of [1n, -1n]) {
    const low = Number(sign) * 2 ** 53;
    const high = Number(sign) * (2 ** 53 + 2 ** 30);
    assert.equal(cast({ value: sign * (halfway - 1n) }), low);
    assert.equal(cast({ value: sign * halfway }), low);
    assert.equal(cast({ value: sign * (halfway + 1n) }), high);
    assert.equal(cast({ value: String(sign * (halfway + 1n)) }), high);
  }
});

test('float casts round decimal text once, including subnormal and overflow boundaries', () => {
  const cast = compileExpression('cast(value as float)');
  assert.equal(cast({ value: '16777217.0000000001' }), 16777218);
  assert.equal(cast({ value: '-9.007199791611905e15' }), -9007200328482816);
  assert.equal(cast({ value: '1.000000059604644775390625' }), 1);
  assert.equal(cast({ value: '1.000000059604644775390626' }), 1 + 2 ** -23);
  const halfMin = 5n ** 150n;
  assert.equal(cast({ value: String(halfMin) + 'e-150' }), 0);
  assert.equal(cast({ value: String(halfMin + 1n) + 'e-150' }), 2 ** -149);
  const overflow = 2n ** 128n - 2n ** 103n;
  assert.equal(cast({ value: overflow - 1n }), 2 ** 128 - 2 ** 104);
  assert.equal(cast({ value: overflow }), null);
});

test('imported filters agree across serving, historical reads and source checkpoint restore', () => {
  const query = {
    wheres: ['length(label) = 2', "payload.`account.id` = 'north'", 'cast(active as boolean)'],
    selects: { net: 'round(amount)' },
  };
  const groupBy = {
    metaData: { name: 'refunds' },
    accuracy: 0,
    keyColumns: ['id'],
    sources: [{ events: { table: 'sales', query } }],
    aggregations: [{ operation: 6 }, { operation: 7, inputColumn: 'net' }],
  };
  const project = importChronon({
    metaData: { name: 'observations' },
    left: { events: { table: 'requests' } },
    joinParts: [{ groupBy }],
  });
  const sale = (ts, label, amount, account, active = 'Y') => ({
    id: 1,
    ts,
    label,
    amount,
    payload: { 'account.id': account },
    active,
  });
  const requests = [
    { id: 1, ts: 3 },
    { id: 1, ts: 7 },
  ];
  const store = new FeatureStore(project, {
    requests,
    sales: [
      sale(1, 'A🚀', -2.5, 'north'),
      sale(2, 'AB', -1.5, 'south'),
      sale(3, 'AB', -0.5, 'north'),
      sale(4, 'A🚀X', -3.5, 'north'),
      sale(5, 'XY', 0.5, 'north'),
      sale(6, 'AZ', 99, 'north', 'n'),
    ],
  });
  const checkpoint = store.checkpoint();
  const oldVersion = fingerprint({ config: project, integerExpressions: 2 });
  assert.throws(() => FeatureStore.restore(checkpoint, oldVersion), { code: 'INVALID_CHECKPOINT' });
  for (const source of [store, FeatureStore.restore(checkpoint)]) {
    assert.equal(source.version, analyze(project).version);
    assert.deepEqual(source.fetchGroupBy('refunds', { id: 1 }, 7), { count: 3, net_sum: -3 });
    assert.deepEqual(source.backfill('observations'), [
      { ...requests[0], refunds_count: 1, refunds_net_sum: -3 },
      { ...requests[1], refunds_count: 3, refunds_net_sum: -3 },
    ]);
  }
});

test('only projects using the corrected SQL operations change feature version', () => {
  const source = { table: 'events' };
  const group = { name: 'scores', keys: ['id'], fields: ['v'], sources: [source] };
  const join = { name: 'summary', joinParts: [{ groupBy: 'scores' }] };
  const withQuery = (query) => ({ groupBys: [{ ...group, sources: [{ ...source, query }] }] });
  const oldVersion = (config) => fingerprint({ config, integerExpressions: 2 });
  for (const v of ["concat('round(x)', value)", '`length(x)` + 1', 'cast(v as double)', 'v + 1']) {
    const project = withQuery({ selects: { v } });
    assert.equal(analyze(project).version, oldVersion(project));
  }
  const direct = withQuery({ selects: { v: '`round(x)`' } });
  assert.equal(analyze(direct).version, fingerprint(direct));
  const query = { wheres: ['CAST(flag AS BOOLEAN)'] };
  for (const project of [
    withQuery({ selects: { v: 'CAST (s AS FLOAT)' } }),
    withQuery({ wheres: ['LENGTH (label) > 0'] }),
    withQuery({ timeColumn: 'Round (ts)' }),
    withQuery({ selects: { v: 'payload . `field name`' } }),
    { groupBys: [{ ...group, derivations: [{ name: 'x', expression: 'round(v)' }] }] },
    { groupBys: [group], joins: [{ ...join, left: { table: 'requests', query } }] },
    {
      groupBys: [group],
      joins: [{ ...join, derivations: [{ name: 'x', expression: 'round(scores_v)' }] }],
    },
    {
      groupBys: [group],
      joins: [{ ...join, bootstrapParts: [{ table: 'logs', keyColumns: ['id'], query }] }],
    },
  ])
    assert.notEqual(analyze(project).version, oldVersion(project));
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore } from 'chronon-typescript';

test('cached ranges match direct calculations through out-of-order inserts, growing tails, nulls, and recovery', () => {
  const aggs = ['count', 'sum', 'average', 'variance', 'min', 'max', 'first', 'last'].map(
    (operation) => ({ operation, inputColumn: 'v', windows: ['1s', '2s'] }),
  );
  const config = {
    groupBys: [
      {
        name: 'g',
        keys: ['id'],
        sources: [{ table: 'rows', topic: 'r' }],
        aggregations: [...aggs, { operation: 'sum', inputColumn: 'large' }],
      },
    ],
  };
  const store = new FeatureStore(config);
  const rows = [];
  const make = (ts) => ({
    ts,
    id: 1,
    v: ts % 17 === 0 ? null : (ts % 13) - 4,
    large: BigInt(ts) * 1000000000000000000n,
  });
  function verify(target, at) {
    const result = target.fetchGroupBy('g', { id: 1 }, at);
    const history = rows.filter((r) => r.ts < at).sort((a, b) => a.ts - b.ts);
    assert.equal(
      result.large_sum,
      history.length ? history.reduce((s, v) => s + v.large, 0n) : null,
    );
    for (const seconds of [1, 2]) {
      const values = history
        .filter((r) => r.ts >= at - 1000 * seconds && r.v !== null)
        .map((r) => r.v);
      const suffix = '_' + seconds + 's';
      const n = values.length;
      const sum = values.reduce((s, v) => s + v, 0);
      const avg = sum / n;
      const variance = values.reduce((s, v) => s + (v - avg) ** 2, 0) / n;
      const expected = {
        count: n,
        sum,
        average: avg,
        variance,
        min: Math.min(...values),
        max: Math.max(...values),
        last: values.at(-1),
        first: values[0],
      };
      for (const [op, value] of Object.entries(expected)) {
        const found = result['v_' + op + suffix];
        if (!n) assert.equal(found, null);
        else assert.ok(Math.abs(found - value) < 1e-10, JSON.stringify({ op, at, value, found }));
      }
    }
  }
  for (const [size, start, step] of [
    [2100, 0, 2],
    [317, 4200, 1],
    [900, 1, 2],
    [110, 4100, 1],
  ]) {
    const added = Array.from({ length: size }, (_, i) => make(start + step * i));
    rows.push(...added);
    store.ingest('rows', added);
    for (const at of [0, 10, 128, 129, 255, 256, 300, 999, 1217, 2999, 4000, 4201, 4600, 8000])
      verify(store, at);
  }
  verify(FeatureStore.restore(store.checkpoint()), 4107);
});

test('snapshot membership follows visible inputs even for all-null rows or non-null defaults', () => {
  const base = { keys: ['id'], accuracy: 'temporal', sources: [{ table: 'rows' }] };
  const store = new FeatureStore(
    {
      groupBys: [
        { ...base, name: 'latest', fields: ['v'] },
        {
          ...base,
          name: 'stats',
          aggregations: [{ inputColumn: 'v', operation: 'sum', windows: ['1s'] }],
          derivations: [{ name: 'total', expression: 'coalesce(v_sum_1s,0)' }],
        },
      ],
    },
    {
      rows: [
        { id: 1, ts: 0, v: null },
        { id: 2, ts: 2000, v: 1 },
      ],
    },
  );
  assert.deepEqual(store.snapshot('latest', 1), [{ id: 1, v: null }]);
  assert.deepEqual(store.snapshot('stats', 1), [{ id: 1, total: 0 }]);
  assert.deepEqual(store.snapshot('stats', 2000), []);
  assert.deepEqual(store.snapshot('stats', 2001), [{ id: 2, total: 1 }]);
});

test('snapshot entity aggregates are visible at their publication midnight', () => {
  const spec = {
    name: 'ratings',
    keys: ['sku'],
    sources: [{ kind: 'entities', snapshotTable: 'items', primaryKey: ['review'] }],
    aggregations: [{ inputColumn: 'rating', operation: 'average' }],
  };
  const store = new FeatureStore(
    { groupBys: [spec] },
    {
      items: [
        { ds: '2026-06-01', sku: 1, review: 'a', rating: 3 },
        { ds: '2026-06-01', sku: 1, review: 'b', rating: 5 },
      ],
    },
  );
  assert.equal(store.fetchGroupBy('ratings', { sku: 1 }, '2026-06-01').rating_average, 4);
});

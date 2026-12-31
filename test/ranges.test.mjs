import assert from 'node:assert/strict';
import test from 'node:test';
import { analyze, FeatureStore } from 'chronon-typescript';
import { fingerprint } from '../dist/values.js';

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

test('completing a cached block with zero preserves a finite sum across overflow and restore', () => {
  const group = {
    name: 'g',
    keys: ['id'],
    sources: [{ table: 'rows', topic: 'r' }],
    aggregations: [{ operation: 'sum', inputColumn: 'v' }],
  };
  const rows = Array.from({ length: 127 }, (_, ts) => ({ id: 1, ts, v: 0 }));
  rows[0].v = -Number.MAX_VALUE;
  rows[64].v = rows[65].v = Number.MAX_VALUE;
  const store = new FeatureStore({ groupBys: [group] }, { rows });
  const sum = (target, at) => target.fetchGroupBy('g', { id: 1 }, at).v_sum;
  assert.equal(sum(store, 127), Number.MAX_VALUE);
  store.ingest('rows', [{ id: 1, ts: 127, v: 0 }]);
  for (const target of [store, FeatureStore.restore(store.checkpoint())]) {
    assert.equal(sum(target, 128), Number.MAX_VALUE);
    assert.equal(sum(target, 65), 0);
    assert.equal(sum(target, 128), Number.MAX_VALUE);
  }
});

test('shifted statistics agree across cached blocks, partial windows, late rows and restore', () => {
  const origin = 1e16;
  const aggregations = ['average', 'variance', 'skew', 'kurtosis'].map((operation) => ({
    operation,
    inputColumn: 'v',
    windows: ['1s'],
  }));
  const config = {
    groupBys: ['cached', 'direct'].map((name) => ({
      name,
      keys: ['id'],
      aggregations,
      sources: [
        {
          table: 'rows',
          topic: 'r',
          ...(name === 'direct' && { query: { availableAtColumn: 'seen' } }),
        },
      ],
    })),
  };
  const store = new FeatureStore(config);
  const rows = [];
  function verify(target, at) {
    const values = rows
      .filter((r) => r.ts >= at - 1000 && r.ts < at && r.v !== null)
      .map((r) => r.v - origin);
    const n = values.length;
    const mean = values.reduce((s, x) => s + x, 0) / n;
    const moment = (k) => values.reduce((s, x) => s + (x - mean) ** k, 0) / n;
    const variance = moment(2);
    for (const name of ['cached', 'direct']) {
      const result = target.fetchGroupBy(name, { id: 1 }, at);
      assert.equal(result.v_average_1s, origin + mean);
      assert.ok(Math.abs(result.v_variance_1s - variance) < 1e-10);
      assert.ok(Math.abs(result.v_skew_1s - moment(3) / variance ** 1.5) < 1e-12);
      assert.ok(Math.abs(result.v_kurtosis_1s - (moment(4) / variance ** 2 - 3)) < 1e-12);
    }
  }
  for (const offset of [0, 1]) {
    const added = Array.from({ length: 700 }, (_, i) => {
      const ts = 2 * i + offset;
      const v = ts % 29 === 0 ? null : origin + 2 * ((i % 7) + Math.floor(i / 64));
      return { id: 1, ts, seen: ts + 1, v };
    });
    rows.push(...added);
    store.ingest('rows', added);
    for (const at of [128, 256, 512, 1027, 1273, 1400, 1027]) verify(store, at);
    verify(FeatureStore.restore(store.checkpoint()), 1273);
  }
});

test('only affected projects get a new statistics version when restoring source checkpoints', () => {
  for (const operation of ['min', 'average', 'variance', 'skew', 'kurtosis']) {
    const group = {
      name: 'stats',
      keys: ['id'],
      sources: [{ table: 'rows', topic: 'r' }],
      aggregations: [{ inputColumn: 'v', operation }],
    };
    for (const timed of [false, true]) {
      const join = {
        name: 'score',
        joinParts: [{ groupBy: 'stats' }],
        bootstrapParts: [{ table: 'log', keyColumns: ['id'], query: { timeColumn: 'recorded' } }],
      };
      const config = { groupBys: [group], joins: timed ? [join] : [] };
      const previous = fingerprint(timed ? { config, joinVisibility: 2 } : config);
      const { version } = analyze(config);
      const store = new FeatureStore(config, { rows: [{ id: 1, v: 7, ts: 0 }] });
      const checkpoint = store.checkpoint();
      const restored = FeatureStore.restore(checkpoint, version);
      assert.equal(restored.version, version);
      assert.deepEqual(
        restored.fetchGroupBy('stats', { id: 1 }, 1),
        store.fetchGroupBy('stats', { id: 1 }, 1),
      );
      if (operation === 'min') {
        assert.equal(version, previous);
      } else {
        assert.notEqual(version, previous);
        assert.throws(() => FeatureStore.restore(checkpoint, previous), {
          code: 'INVALID_CHECKPOINT',
        });
      }
    }
  }
});

test('sum refreshes the feature version even alongside an existing statistics version', () => {
  for (const stats of [false, true]) {
    const group = {
      name: 'g',
      keys: ['id'],
      sources: [{ table: 'rows', topic: 'r' }],
      aggregations: [{ operation: 'sum', inputColumn: 'v' }],
    };
    if (stats) {
      group.aggregations.push({ operation: 'average', inputColumn: 'v' });
    }
    const config = { groupBys: [group] };
    const previous = fingerprint(stats ? { config, statistics: 2 } : config);
    const store = new FeatureStore(config, { rows: [{ id: 1, ts: 0, v: 1.5 }] });
    const checkpoint = store.checkpoint();
    assert.throws(() => FeatureStore.restore(checkpoint, previous), { code: 'INVALID_CHECKPOINT' });
    const restored = FeatureStore.restore(checkpoint, analyze(config).version);
    assert.equal(restored.fetchGroupBy('g', { id: 1 }, 1).v_sum, 1.5);
  }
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

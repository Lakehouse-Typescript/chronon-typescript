import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore, parse } from 'chronon-typescript';
import { flinkSink, ingestIceberg, ingestRows } from 'chronon-typescript/integrations';

function features() {
  return new FeatureStore({
    groupBys: [
      {
        name: 'sales',
        keys: ['user'],
        accuracy: 'temporal',
        sources: [{ table: 'orders', eventId: ['id'] }],
        aggregations: [{ operation: 'sum', inputColumn: 'amount' }],
      },
    ],
  });
}

const event = { id: 9007199254740993n, user: 1, amount: 4, ts: 0 };

test('row snapshots isolate nested values and keep scalar ID types distinct across restore', async () => {
  const store = features();
  const shared = { list: [1n, 'first'] };
  const item = Object.assign(Object.create(null), event, { id: 1, value: shared, other: shared });
  function* source() {
    yield item;
    shared.list[1] = 'second';
    item.id = '1';
    yield item;
    shared.list.length = 0;
    yield { ...event, id: 1n, value: null };
  }
  assert.deepEqual(await ingestRows(store, 'orders', source()), { accepted: 3, duplicates: 0 });
  const checkpoint = store.checkpoint();
  const rows = parse(checkpoint).tables.orders;
  assert.deepEqual(
    rows.map((r) => [r.id, r.value]),
    [
      [1, { list: [1n, 'first'] }],
      ['1', { list: [1n, 'second'] }],
      [1n, null],
    ],
  );
  const restored = FeatureStore.restore(checkpoint);
  assert.deepEqual(restored.ingest('orders', rows), { accepted: 0, duplicates: 3 });
  assert.equal(restored.checkpoint(), checkpoint);
});

test('ingestRows snapshots reused records, flushes the tail and counts duplicates on replay', async () => {
  const store = features();
  function* rows() {
    const row = { ...event };
    for (let i = 0; i < 3; i++) {
      yield { data: row };
      row.id++;
      row.amount++;
    }
  }
  const ingest = () =>
    ingestRows(store, 'orders', rows(), { batchSize: 2, map: (item) => item.data });
  assert.deepEqual(await ingest(), { accepted: 3, duplicates: 0 });
  assert.deepEqual(await ingest(), { accepted: 0, duplicates: 3 });
  assert.equal(store.fetchGroupBy('sales', { user: 1 }, 1).amount_sum, 15);
  assert.deepEqual(await ingestRows(store, 'orders', []), { accepted: 0, duplicates: 0 });
});

test('a failed batch closes its input and retains only earlier commits', async () => {
  const store = features();
  let closed = false;
  async function* source() {
    try {
      for (let i = 0n; i < 3n; i++) yield { ...event, id: i };
      yield { ...event, id: 3n, amount: Infinity };
      assert.fail('read past an invalid row');
    } finally {
      closed = true;
    }
  }
  await assert.rejects(ingestRows(store, 'orders', source(), { batchSize: 2 }), {
    code: 'INVALID_ROW',
  });
  assert.ok(closed);
  assert.equal(store.stats().tables.orders, 2);
});

test('cancellation and invalid options stop work before opening a source or committing a batch', async () => {
  const store = features();
  const stop = new AbortController();
  const reason = new Error('cancel training');
  const { signal } = stop;
  await assert.rejects(
    ingestRows(store, 'orders', [event], {
      batchSize: 1,
      signal,
      map(row) {
        stop.abort(reason);
        return row;
      },
    }),
    (error) => error === reason,
  );
  assert.equal(store.stats().tables.orders, 0);
  const unopened = { [Symbol.iterator]: assert.fail };
  await assert.rejects(
    ingestRows(store, 'orders', unopened, { signal }),
    (error) => error === reason,
  );
  await assert.rejects(ingestRows(store, 'orders', unopened, { batchSize: 0 }), {
    code: 'INVALID_REQUEST',
  });
  await assert.rejects(
    ingestIceberg(store, 'orders', { scan: assert.fail }, { signal }),
    (error) => error === reason,
  );
});

test('the Flink sink batches reused values and commits a final partial batch', async () => {
  for (const batchSize of [undefined, 2]) {
    const batches = [];
    const store = features();
    const target = {
      ingest(table, rows) {
        batches.push(rows);
        return store.ingest(table, rows);
      },
    };
    const sink = flinkSink(target, 'orders', { batchSize });
    async function* records() {
      const value = { ...event };
      for (const id of [1n, 2n, 3n]) {
        value.id = id;
        yield { value };
      }
    }
    const write = () => sink.write(records(), { signal: new AbortController().signal });
    assert.deepEqual(await write(), { accepted: 3, duplicates: 0 });
    const ids = batches.map((rows) => rows.map((row) => row.id));
    assert.deepEqual(ids, batchSize ? [[1n, 2n], [3n]] : [[1n], [2n], [3n]]);
    assert.deepEqual(await write(), { accepted: 0, duplicates: 3 });
  }
});

test('a stopped Flink sink leaves the next record with the source', async () => {
  const stop = new AbortController();
  const reason = new Error('pause');
  const target = {
    ingest() {
      stop.abort(reason);
      return { accepted: 1, duplicates: 0 };
    },
  };
  let opened = 0;
  async function* records() {
    opened++;
    yield { value: event };
    assert.fail('read past cancellation');
  }
  const sink = flinkSink(target, 'orders');
  for (let i = 0; i < 2; i++) {
    await assert.rejects(sink.write(records(), stop), (error) => error === reason);
  }
  assert.equal(opened, 1);
});

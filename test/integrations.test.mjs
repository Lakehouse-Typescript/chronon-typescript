import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore, parse } from 'chronon-typescript';
import {
  appendTrainingSet,
  decodeKafka,
  ingestKafka,
  pollKafka,
  RedisFeatures,
  xgboostRows,
  logTrainingSet,
} from 'chronon-typescript/integrations';
const config = {
  groupBys: [
    {
      name: 'count',
      keys: ['user'],
      sources: [{ table: 'events', topic: 'events' }],
      aggregations: [{ operation: 'count' }],
    },
  ],
  joins: [{ name: 'train', joinParts: [{ groupBy: 'count' }] }],
};
const record = (partition, offset, row = { user: 1, ts: 0 }) => ({
  topic: 'events',
  partition,
  offset,
  value: Buffer.from(JSON.stringify(row)),
});

test('Kafka JSON decoding preserves escaped bigint keys and resets between messages', () => {
  const decode = (raw) => decodeKafka({ ...record(0, 0n), value: Buffer.from(raw) });
  assert.deepEqual(decode('{"name":"東京","n":2}'), { name: '東京', n: 2 });
  assert.deepEqual(decode('{"id":{"\\u0024bi\\u0067int":"9007199254740993"}}'), {
    id: 9007199254740993n,
  });
  assert.throws(() => decode('{"id":{"\\u0024bigint":"1.5"}}'), { code: 'INVALID_ROW' });
  assert.throws(() => decode([0xc3]), TypeError);
  assert.deepEqual(decode('\uFEFF{"name":"München"}'), { name: 'München' });
  assert.throws(() => decode('{"amount":1e999}'), { code: 'INVALID_ROW' });
});

test('Kafka saves before commit, retries idempotently and rolls back failed multi-partition batches', async () => {
  const store = new FeatureStore(config);
  const records = [record(0, 1n), record(1, 0n), record(0, 2n)];
  const calls = [];
  const consumer = { poll: async () => records, commit: async () => calls.push('commit') };
  await assert.rejects(
    pollKafka(store, 'events', consumer, async () => {
      throw new Error('disk full');
    }),
    /disk full/,
  );
  assert.deepEqual(calls, []);
  let saved;
  const result = await pollKafka(store, 'events', consumer, async (state) => {
    saved = state;
    calls.push('save');
  });
  assert.deepEqual(calls, ['save', 'commit']);
  assert.deepEqual(result, { accepted: 0, duplicates: 3 });
  assert.equal(FeatureStore.restore(saved).fetchGroupBy('count', { user: 1 }, 1).count, 3);
  assert.throws(() => ingestKafka(store, 'events', [record(0, 3n), record(1, 4n, { bad: true })]), {
    code: 'INVALID_ROW',
  });
  assert.equal(store.checkpoint(), saved);
  assert.throws(
    () => ingestKafka(store, 'events', [{ ...record(0, 3n), value: null }]),
    /tombstones/,
  );
});

test('a reusable Kafka decoder preserves each customer through checkpoint, restart and replay', async () => {
  const store = new FeatureStore(config);
  const records = [record(0, 1n), record(1, 5n), record(0, 2n)];
  const scratch = { user: 0, ts: 0, details: { offsets: [0n] } };
  function decode({ partition, offset }) {
    scratch.user = partition + 1;
    scratch.details.offsets[0] = offset;
    return scratch;
  }
  let saved;
  const consumer = { poll: async () => records, commit: async () => assert.ok(saved) };
  const result = await pollKafka(
    store,
    'events',
    consumer,
    async (state) => {
      saved = state;
    },
    decode,
  );
  assert.deepEqual(result, { accepted: 3, duplicates: 0 });
  scratch.details.offsets[0] = -1n;
  assert.deepEqual(
    parse(saved).tables.events.map((row) => [row.user, ...row.details.offsets]),
    [
      [1, 1n],
      [1, 2n],
      [2, 5n],
    ],
  );
  const restored = FeatureStore.restore(saved);
  assert.equal(restored.fetchJoin('train', { user: 1 }, 1).count_count, 2);
  assert.equal(restored.fetchJoin('train', { user: 2 }, 1).count_count, 1);
  assert.deepEqual(ingestKafka(restored, 'events', records, decode), {
    accepted: 0,
    duplicates: 3,
  });
  assert.equal(restored.checkpoint(), saved);
});

test('a later decode cannot hide an invalid record or advance a partition', () => {
  const store = new FeatureStore(config);
  const before = store.checkpoint();
  const row = { user: 1, ts: 0 };
  assert.throws(
    () =>
      ingestKafka(store, 'events', [record(0, 1n), record(1, 2n)], ({ partition }) => {
        row.user = partition ? 2 : NaN;
        return row;
      }),
    { code: 'INVALID_ROW' },
  );
  assert.equal(store.checkpoint(), before);
});

test('training export captures each mapped row and isolates the training data', async () => {
  const store = new FeatureStore(config);
  const training = store.trainingSet('train', [
    { user: 1, ts: 1, labels: [11n] },
    { user: 2, ts: 1, labels: [22n] },
  ]);
  const before = structuredClone(training);
  const scratch = { user: 0, values: new Map(), bytes: new Uint8Array(1) };
  const written = await appendTrainingSet({ append: async (rows) => rows }, training, (row) => {
    scratch.user = row.user;
    scratch.bytes[0] = row.user;
    scratch.values.set('target', row.labels.pop());
    return scratch;
  });
  scratch.values.clear();
  scratch.bytes.fill(0);
  assert.deepEqual(
    written.map((r) => [r.user, r.values.get('target'), r.bytes[0]]),
    [
      [1, 11n, 1],
      [2, 22n, 2],
    ],
  );
  assert.deepEqual(training, before);
});

test('a destination can supply its own copy operation for class instances', async () => {
  class Entry {
    constructor(user) {
      this.user = user;
    }
  }
  const data = new FeatureStore(config).trainingSet('train', [{ user: 8, ts: 1 }]);
  const rows = await appendTrainingSet(
    { append: async (rows) => rows },
    data,
    (row) => new Entry(row.user),
    (entry) => new Entry(entry.user),
  );
  assert.deepEqual(rows, [new Entry(8)]);
});

test('Redis preserves exact keys, timestamps, versions and large integer features', async () => {
  const mem = new Map();
  const redis = new RedisFeatures({
    async sendCommand([cmd, key, value, ...opts]) {
      if (cmd === 'GET') return mem.get(key) ?? null;
      assert.deepEqual(opts, ['EX', '90']);
      mem.set(key, value);
      return 'OK';
    },
  });
  const store = { version: 'v1', reader: () => () => ({ value: 2n ** 60n }) };
  await redis.publish(store, 'join', { a: 1, b: 2 }, 1, 90);
  assert.deepEqual(await redis.fetch('v1', 'join', { b: 2, a: 1 }, 1000n), { value: 2n ** 60n });
  assert.equal(await redis.fetch('v2', 'join', { b: 2, a: 1 }, 1000n), null);
  assert.equal(await redis.fetch('v1', 'join', { b: 2, a: 1 }, 1001n), null);
});

test('model inputs exclude target columns and MLflow rejects altered data', async () => {
  assert.deepEqual(xgboostRows({ features: ['a', 'b'], rows: [{ a: 2n, b: true, label: 4 }] }), [
    { a: 2, b: 1 },
  ]);
  assert.throws(() => xgboostRows({ features: ['a'], rows: [{ a: 2n ** 60n }] }), /safe number/);
  const data = new FeatureStore(config).trainingSet('train', [{ user: 1, ts: 1 }]);
  data.rows[0].user = 2;
  await assert.rejects(logTrainingSet({}, 'x', data), { code: 'CONFLICT' });
});

test('dataset tracking keeps values private and captures counts before the first write', async () => {
  const data = new FeatureStore(config).trainingSet('train', [
    { user: 1, ts: 1, label: 'private' },
  ]);
  const calls = [];
  const client = {
    async logInputs(run, input) {
      calls.push([run, input]);
      data.rows.length = 0;
    },
    async logBatch(run, batch) {
      calls.push([run, batch]);
    },
  };
  await logTrainingSet(client, 'x', data, 12);
  assert.equal(calls.length, 1);
  assert.equal(calls.pop()[1].metrics[0].timestamp, 12);
  await assert.rejects(logTrainingSet(client, 'x', data, { dataset: true, timestamp: 1.5 }), {
    code: 'INVALID_REQUEST',
  });
  await assert.rejects(
    logTrainingSet({ logBatch: client.logBatch }, 'x', data, { dataset: true }),
    {
      code: 'INTEGRATION_ERROR',
    },
  );
  await logTrainingSet(client, 'x', data, { dataset: true, timestamp: 15 });
  assert.equal(calls.length, 2);
  assert.equal(calls[0][0], 'x');
  assert.deepEqual(calls[0][1].datasets, [
    {
      dataset: {
        name: 'train',
        digest: data.digest,
        source_type: 'chronon',
        source: JSON.stringify({ join: 'train', version: data.version }),
      },
      tags: [{ key: 'mlflow.data.context', value: 'training' }],
    },
  ]);
  assert.deepEqual(calls[1][1].metrics[0], { key: 'chronon.rows', value: 1, timestamp: 15 });
  assert.doesNotMatch(JSON.stringify(calls), /private/);
  await assert.rejects(logTrainingSet(client, 'x', data, { dataset: true }), { code: 'CONFLICT' });
  assert.equal(calls.length, 2);
});

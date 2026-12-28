import assert from 'node:assert/strict';
import test from 'node:test';
import { FeatureStore } from 'chronon-typescript';
import {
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

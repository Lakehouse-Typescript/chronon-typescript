import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { FeatureStore } from 'chronon-typescript';
import {
  appendTrainingSet,
  bindXGBoost,
  flinkSink,
  ingestIceberg,
  logTrainingSet,
  pollKafka,
  RedisFeatures,
  xgboostReader,
  xgboostColumns,
  xgboostRows,
} from 'chronon-typescript/integrations';

function sibling(name, entry = '') {
  const resolve = createRequire(new URL(`../../../${name}/package.json`, import.meta.url)).resolve;
  return import(pathToFileURL(resolve(name + entry)).href);
}
async function temp(t) {
  const dir = await mkdtemp(join(tmpdir(), 'chronon-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

const config = {
  groupBys: [
    {
      name: 'buy',
      keys: ['user'],
      sources: [{ table: 'orders', topic: 'orders', eventId: ['id'] }],
      aggregations: [{ operation: 'sum', inputColumn: 'value' }, { operation: 'count' }],
    },
  ],
  joins: [{ name: 'score', joinParts: [{ groupBy: 'buy' }] }],
};
const orders = Array.from({ length: 8 }, (_, i) => ({
  user: i + 1,
  id: i + 1,
  value: i + 1,
  ts: 10,
}));
const labels = orders.map(({ user, value }) => ({ user, ts: 20, y: Number(value > 4) }));
function training() {
  return new FeatureStore(config, { orders }).trainingSet('score', labels);
}

test('Iceberg reads a pinned snapshot with microsecond fidelity and writes joined vectors', async (t) => {
  const dir = await temp(t);
  const { defineSchema, required } = await sibling('iceberg-typescript');
  const { LocalTable } = await sibling('iceberg-typescript', '/table');
  const schema = defineSchema([
    required('user', 'int'),
    required('ts', 'timestamptz'),
    required('id', 'int'),
    required('value', 'int'),
  ]);
  const original = await LocalTable.create(join(dir, 'orders'), schema);
  const batch = await original.append(orders.map((row) => ({ ...row, ts: 10001n })));
  const latest = await batch.append([{ user: 1, id: 9, value: 99, ts: 10002n }]);
  const store = new FeatureStore(config);
  assert.equal(
    (
      await ingestIceberg(store, 'orders', latest, {
        scan: { snapshotId: batch.currentSnapshot()['snapshot-id'] },
        batchSize: 3,
      })
    ).accepted,
    8,
  );
  assert.equal(store.fetchJoin('score', { user: 1 }, 10001n).buy_count, null);
  assert.equal(store.fetchJoin('score', { user: 1 }, 10002n).buy_count, 1);
  const data = store.trainingSet('score', labels);
  assert.deepEqual(data.rows, training().rows);
  const out = await LocalTable.create(
    join(dir, 'training'),
    defineSchema([required('user', 'int'), required('total', 'int')]),
  );
  const written = await appendTrainingSet(out, data, (r) => ({
    user: r.user,
    total: r.buy_value_sum,
  }));
  assert.deepEqual(
    await Array.fromAsync(written.scan()),
    orders.map((r) => ({ user: r.user, total: r.value })),
  );
});

test('Flink sink writes through a real streaming job and accepts replay', async () => {
  const { StreamExecutionEnvironment } = await sibling('flink-typescript');
  const store = new FeatureStore(config);
  for (let i = 0; i < 2; i++) {
    const env = new StreamExecutionEnvironment();
    env.fromElements(...orders).sinkTo(flinkSink(store, 'orders'));
    await env.execute('features');
  }
  assert.deepEqual(store.trainingSet('score', labels), training());
});

test('Redis publishes an as-of vector through a RESP client and server', async (t) => {
  const {
    RedisProtocolClient,
    createRedisProtocolServer,
    bulkString,
    nullBulkString,
    simpleString,
    simpleError,
  } = await sibling('redis-platform');
  const kv = new Map();
  const server = createRedisProtocolServer({
    host: '127.0.0.1',
    port: 0,
    execute: ({ name, args }) => {
      const key = args[0].toString();
      if (name === 'SET') {
        kv.set(key, args[1]);
        return simpleString('OK');
      }
      if (name === 'GET') return kv.has(key) ? bulkString(kv.get(key)) : nullBulkString();
      return simpleError('ERR unexpected command');
    },
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  const client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
  try {
    const store = new FeatureStore(config, { orders });
    const redis = new RedisFeatures(client);
    const features = await redis.publish(store, 'score', { user: 3 }, 20);
    assert.deepEqual(features, { buy_value_sum: 3, buy_count: 1 });
    assert.deepEqual(await redis.fetch(store.version, 'score', { user: 3 }, 20), features);
    assert.equal(await redis.fetch(store.version, 'score', { user: 3 }, 19), null);
  } finally {
    await client.close();
  }
});

test('XGBoost trains on the feature columns and predicts from online values', async () => {
  const { XGBClassifier } = await sibling('xgboost-typescript');
  const data = training();
  const model = new XGBClassifier({ nEstimators: 20, maxDepth: 2, minChildWeight: 0 });
  const rows = xgboostRows(data);
  assert.deepEqual(Object.keys(rows[0]), ['buy_value_sum', 'buy_count']);
  model.fit(
    rows,
    data.rows.map((r) => r.y),
  );
  bindXGBoost(model.booster, data);
  const store = new FeatureStore(config, { orders });
  const requests = [1, 8].map((user) => ({ keys: { user }, at: 20 }));
  assert.deepEqual(model.predict(xgboostColumns(data)), model.predict(rows));
  for (const format of ['json', 'ubj']) {
    const loaded = XGBClassifier.load(model.save(format));
    const reader = xgboostReader(store, loaded.booster);
    assert.equal(reader.digest, data.digest);
    assert.deepEqual(loaded.predict(reader.columns(requests)), [0, 1]);
  }
});

test('MLflow records the training digest and row count on an isolated SQLite run', async (t) => {
  const { createMlflowServer } = await sibling('mlflow-typescript');
  const { MlflowClient } = await sibling('mlflow-typescript', '/client');
  const dir = await temp(t);
  const server = createMlflowServer({
    port: 0,
    databasePath: join(dir, 'runs.db'),
    artifactRoot: join(dir, 'artifacts'),
    webhookSecretKeyPath: join(dir, 'webhook-key'),
  });
  try {
    const client = new MlflowClient({ trackingUri: await server.listen() });
    const experiment = await client.createExperiment('training');
    const run = await client.createRun(experiment);
    const data = training();
    await logTrainingSet(client, run.info.run_id, data);
    const saved = await client.getRun(run.info.run_id);
    assert.equal(saved.data.tags.find((t) => t.key === 'chronon.digest').value, data.digest);
    assert.equal(saved.data.metrics.find((m) => m.key === 'chronon.rows').value, 8);
    assert.deepEqual(await client.searchDatasets([experiment]), []);
    const smaller = new FeatureStore(config, { orders }).trainingSet('score', labels.slice(1));
    for (const snapshot of [data, smaller, data]) {
      await logTrainingSet(client, run.info.run_id, snapshot, { dataset: true });
    }
    const summaries = await client.searchDatasets([experiment]);
    assert.deepEqual(summaries.map((s) => s.digest).sort(), [data.digest, smaller.digest].sort());
    assert.ok(summaries.every((s) => s.name === 'score' && s.context === 'training'));
    const inputs = (await client.getRun(run.info.run_id)).inputs.dataset_inputs;
    assert.equal(inputs.length, 2);
    for (const { dataset } of inputs) {
      assert.equal(dataset.source_type, 'chronon');
      assert.deepEqual(JSON.parse(dataset.source), { join: 'score', version: data.version });
    }
  } finally {
    await server.close();
  }
});

test(
  'Kafka consumer saves a restorable checkpoint before committing the poll',
  { timeout: 30000 },
  async (t) => {
    const { KafkaBrokerServer, formatKafkaStorage } = await sibling('kafka-platform');
    const { KafkaClient } = await sibling('kafka-platform', '/client');
    const logDirectory = await temp(t);
    const broker = new KafkaBrokerServer({
      host: '127.0.0.1',
      port: 0,
      logDirectory,
      offsetsTopicPartitions: 1,
      transactionStateTopicPartitions: 1,
    });
    await formatKafkaStorage({
      logDirectory,
      clusterId: randomBytes(16).toString('base64url'),
      nodeId: 1,
    });
    const { host, port } = await broker.start();
    try {
      const kafka = new KafkaClient({ brokers: [`${host}:${port}`] });
      const consumer = kafka.consumer({ groupId: 'chronon', autoOffsetReset: 'earliest' });
      try {
        await kafka.send({
          topic: 'orders',
          messages: orders.map((o) => ({ key: 'one-partition', value: JSON.stringify(o) })),
        });
        await consumer.subscribe(['orders']);
        let checkpoint,
          received = 0;
        const store = new FeatureStore(config);
        const end = Date.now() + 15000;
        while (received < orders.length && Date.now() < end) {
          const result = await pollKafka(store, 'orders', consumer, async (state) => {
            checkpoint = state;
          });
          received += result.accepted;
        }
        assert.equal(received, orders.length);
        assert.deepEqual(FeatureStore.restore(checkpoint).trainingSet('score', labels), training());
      } finally {
        await consumer.close().finally(() => kafka.disconnectAsync());
      }
    } finally {
      await broker.close();
    }
  },
);

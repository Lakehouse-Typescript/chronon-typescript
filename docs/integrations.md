# Connecting the local packages

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Row streams](#row-streams) · [Iceberg](#iceberg) · [Kafka](#kafka) · [Flink](#flink) · [Redis](#redis) · [XGBoost and MLflow](#xgboost-and-mlflow)

The adapters in `chronon-typescript/integrations` accept table handles, clients and model rows. Your application creates the connections and owns their lifetime. Install the packages for the connections you choose.

## Row streams

Pass any iterable or async iterable of records to `ingestRows`. A Beam collection, a Daft DataFrame,
a DuckDB row stream and the result of Lakeflow's `pipeline.rows(dataset)` all work directly.

```js
import { ingestRows } from 'chronon-typescript/integrations';

export async function loadOrders(store, rows, signal) {
  const { accepted, duplicates } = await ingestRows(store, 'orders', rows, {
    batchSize: 512,
    signal,
  });
  return { accepted, duplicates };
}
```

Use `map: item => item.payload` for envelopes. Each batch commits together. The default batch size
is 4,096 records. A failure or cancellation preserves earlier batches, so use stable `eventId`
columns when replaying a stream. Pass the signal to the producer as well to cancel pending reads.

## Iceberg

Use an open `iceberg-typescript` table and the snapshot ID recorded for the training run. An Iceberg `timestamptz` represented as bigint microseconds passes directly to the feature engine.

```js
import { ingestIceberg, appendTrainingSet } from 'chronon-typescript/integrations';

export async function build(store, orders, labels, destination, snapshotId) {
  await ingestIceberg(store, 'orders', orders, {
    scan: { snapshotId },
    batchSize: 4096,
  });
  const training = store.trainingSet('churn', labels);
  const table = await appendTrainingSet(destination, training, row => ({
    customer: row.customer,
    spent: row.spent,
    orders: row.orders,
    band: row.band,
  }));
  return { table, training };
}
```

The optional `map` function converts a scanned row to the declared input shape. Each batch commits together. For a retryable full scan, use stable event IDs or refresh from a checkpoint taken before the scan. Keep the updated handle returned by the append.

`appendTrainingSet` gives the mapper a private copy of each training row and captures its
output with `structuredClone` before mapping the next row. You can reuse a working object
across calls. For a destination that needs class instances or Node.js Buffers, pass a fourth
argument such as `row => new Example(row.id, Buffer.from(row.bytes))` to copy each output
in the destination's native format.

## Kafka

Provide a subscribed `kafka-platform` consumer with manual commits. Process one poll at a time.

```js
import { writeAtomic } from 'chronon-typescript';
import { pollKafka } from 'chronon-typescript/integrations';

export async function consume(store, consumer, checkpointPath) {
  const save = state => writeAtomic(checkpointPath, state, { replace: true });
  return pollKafka(store, 'orders', consumer, save);
}
```

The adapter decodes UTF-8 JSON, validates the whole poll across partitions, applies new offsets, awaits the checkpoint write and then commits consumer progress. Each stream position is the last applied offset. Read it with `store.offset('orders', 'orders:0')`. A retry with already applied offsets counts those messages as duplicates. Stop polling after a failure and resume from the durable checkpoint and committed consumer position. Keep one checkpoint writer per owned partition set.

Pass a custom decoder as the fifth argument to map application envelopes or deletion records. `ingestKafka` accepts records directly when the application owns polling and acknowledgments.

Each custom decoder result is captured as soon as it returns. One decoder can reuse nested
objects and arrays across partitions. Each checkpoint keeps the values for that record's offset.

## Flink

Register the adapter on a `flink-typescript` stream.

```js
import { flinkSink } from 'chronon-typescript/integrations';

export async function update(env, stream, store) {
  stream.sinkTo(flinkSink(store, 'orders'));
  return env.execute('purchase-features');
}
```

The sink commits each record by default. For higher throughput, use
`flinkSink(store, 'orders', { batchSize: 256 })` to commit up to 256 records together.
Each completed batch becomes visible immediately. The final partial batch commits when the stream ends.

The sink targets one in-process writer and offers at-least-once delivery. Declare stable `eventId` columns to absorb replay. Keep the live store and its persistence lifecycle in the writer process.

## Redis

`RedisFeatures` writes one materialized Join result through a `redis-platform` client. The cache key includes namespace, feature version, Join, request keys and exact time.

```js
import { RedisFeatures } from 'chronon-typescript/integrations';

export async function cacheVector(store, client, runId) {
  const redis = new RedisFeatures(client, 'churn-' + runId);
  const keys = { customer: 'ada' };
  const at = '2026-06-05';
  await redis.publish(store, 'churn', keys, at, 3600);
  return redis.fetch(store.version, 'churn', keys, at);
}
```

The optional TTL is in seconds. A miss returns null. Use separate namespaces for independent source snapshots or republish affected request times after a late backfill.

## XGBoost and MLflow

`xgboostRows` selects the declared feature columns in training order. Numbers and strings pass through. Booleans and safe bigint values become numbers. Null represents a missing value. Derive scalar columns for maps, arrays and large integer units.

```js
import { XGBClassifier } from 'xgboost-typescript';
import { logTrainingSet, xgboostRows } from 'chronon-typescript/integrations';

export async function train(store, labels, trackingClient, runId) {
  const data = store.trainingSet('churn', labels);
  const model = new XGBClassifier({ nEstimators: 20, minChildWeight: 0 });
  model.fit(xgboostRows(data), data.rows.map(row => Number(row.churned)));
  await logTrainingSet(trackingClient, runId, data);
  return { model, features: data.features, version: data.version };
}
```

Pass an existing `mlflow-typescript` client and run ID. The adapter verifies the training digest, then logs the Join, version, digest, row count and feature count. For inference, call `xgboostRows({ features, rows: [store.fetchJoin('churn', keys, at)] })` with the saved training column order.

### Find every snapshot used by a run

Use `{ dataset: true }` to keep a searchable history alongside the latest run tags.

```js
await logTrainingSet(trackingClient, runId, data, { dataset: true });
const snapshots = await trackingClient.searchDatasets([experimentId]);
const inputs = (await trackingClient.getRun(runId)).inputs.dataset_inputs;
```

Each distinct Join and digest identifies one dataset input for the run. The source records the Join and project version, and the context is `training`. Feature values and labels stay local. The adapter writes the input first, then sends the tags and counts. Retrying the same snapshot reuses its dataset entry. For a reproducible metric timestamp, pass `{ dataset: true, timestamp }` with a time in milliseconds.

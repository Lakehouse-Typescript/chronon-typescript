# Serving and recovery

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Checkpoints](#checkpoints) · [Daily backfills](#daily-backfills) · [Online serving](#online-serving) · [External sources](#external-sources) · [Training and serving consistency](#training-and-serving-consistency)

## Checkpoints

A checkpoint contains the project, raw source rows, per-partition stream offsets and a digest. A training set contains the enriched rows, Join name, feature names, definition version and its own digest. Keep the checkpoint alongside the model run to replay a point-in-time dataset.

```js
import { readFile } from 'node:fs/promises';
import { FeatureStore, writeAtomic } from 'chronon-typescript';

export async function saveAndReload(store, path) {
  await writeAtomic(path, store.checkpoint(), { replace: true });
  return FeatureStore.restore(await readFile(path, 'utf8'), store.version);
}
```

Use unique paths for permanent versions. `writeAtomic` publishes a complete private file with mode `0600`. By default an existing destination raises `EEXIST`. Set `replace` for a rolling recovery file. Keep checkpoints in trusted storage with the same access controls as the input tables.

A checkpoint restore validates the digest and optionally the expected definition version. The version identifies the project. A new source row changes the checkpoint and may change a training digest while the project version stays stable.

## Daily backfills

From a built checkout, save the example rows, then compute June 3 through June 5.

```sh
node dist/cli.js checkpoint examples/project.json --data examples/data.json --output churn.json
node dist/cli.js materialize churn.json churn --directory training-v1 --start 2026-06-03 --end 2026-06-06
```

Run the second command again to verify and reuse each day. Start is inclusive and end is exclusive. The directory contains a manifest and one JSON result per UTC day, including days with zero observations. Each result includes `training.rows` and `training.digest`. The manifest binds the run to its source checkpoint, Join and optional label date. Use a new directory for a new version. For recovery, keep verified days and rerun the desired range to fill missing files. A checksum mismatch identifies the file to inspect.

For an observation stream, `store.backfillStream(name, observations, { batchSize: 1024, signal })` accepts synchronous or asynchronous iterables and yields arrays in input order. Use a restored store for a fixed historical view. A change in source data during iteration raises `CONFLICT`, so a consumer can restart from a consistent checkpoint.

## Online serving

The CLI binds to `127.0.0.1`. For an application-owned service, pass a store to `createFeatureServer` and ingest rows into the same instance as they arrive.

```js
import { createFeatureServer, FeatureClient } from 'chronon-typescript/server';
import { once } from 'node:events';

export async function checkService(store) {
  const server = createFeatureServer(store, { maxBatch: 100, maxBytes: 262144 });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const client = new FeatureClient('http://127.0.0.1:' + server.address().port);
    return await client.fetch('join', 'churn', [{ customer: 'ada' }], { at: '2026-06-05' });
  } finally {
    server.close();
  }
}
```

| Endpoint | Contract |
| --- | --- |
| `GET /ping` | Returns `pong` |
| `GET /config` | Lists definition version, feature names, keys and dependencies |
| `GET /metrics` | Reports requests, successes, failures, source rows, keys and lag in microseconds |
| `POST /v1/features/groupby/{name}` | Accepts a JSON array of key objects |
| `POST /v1/features/join/{name}` | Accepts keys and any declared request context |

URL-encode the full name. Both POST endpoints evaluate one instant per batch. Supply `?at=2026-06-05`, epoch milliseconds or a microsecond value suffixed with `us` for historical reads. Each result retains `entityKeys` and has either `status: 'Success'` and `features`, or `status: 'Failure'` and `error`. The default limits are 1,000 requests per batch and 1 MiB per body.

`FeatureClient.fetch` captures the request when you call it. It checks each result against the original keys and position, including duplicate requests, bigint IDs and nested context. A malformed or reordered batch raises `INTEGRATION_ERROR`. Individual lookup failures keep their place in a valid batch.

Use an authenticated gateway for shared deployments. Scope access to historical requests, configuration and metrics. Use `onFetch` for controlled logging and `onError` for internal diagnostics. Select the fields you need before storing customer data.

### Benchmark delayed events

Run `npm run benchmark -- 20000 500 20` to measure 500 lookups over 20,000 events with a 20 ms publication delay. Set the last argument to `0` for immediate publication of the same visible rows. The benchmark checks all six feature values and reports median and p95 lookup times.

The first lookup builds summaries for the requested range. Later lookups can reuse fully published blocks and skip unpublished ones. If a block contains both, the store checks individual publication times. Floating-point sums reuse exact block totals even for delayed events. Delayed variance keeps its original evaluation order so rounding stays consistent.

## External sources

Declare `externalParts` on a Join. A part such as `{ source: 'pricing', keys: ['sku'], fields: ['price'], offlineGroupBy: 'prices', offlineMapping: { price: 'amount_last' } }` produces `ext_pricing_price`. Supply the same keys in the historical GroupBy. Backfills and synchronous `fetchJoin` use the configured historical data. An external field with only a live provider starts as null in a backfill and can be supplied by a bootstrap row.

Pass callbacks through `createFeatureServer(store, { providers })` or call `store.onlineReader(joinName, providers)`. Each callback receives the mapped keys, an instant in microseconds and an optional abort signal. It can return a row or a promise for a row. Configure deadlines in service clients. The special source `contextual` takes its fields from the request. The same Join derivations run after these lookups.

Synchronous providers can reuse a working row, including nested objects and arrays. Each lookup captures its values before the next call. For concurrent asynchronous lookups, resolve each promise with its own row. The reader captures that row as soon as it receives it, while other providers can still be running.

## Training and serving consistency

Compare a sample of logged results against a replay at the original request times. Use a stable request ID or a composite key that identifies one observation per side. Compare raw observed inputs with a feature replay before applying bootstrap overrides for that sample.

```js
import { compareFeatures } from 'chronon-typescript';

const report = compareFeatures(
  [{ request: 'a', spent: '15.0000' }],
  [{ request: 'a', spent: '15.0001' }],
  { keys: ['request'], features: ['spent'], tolerances: { spent: 0.005 } },
);
console.log(report.totals.within_tolerance); // 1
```

Each result has a status of `match`, `within_tolerance`, `mismatch`, `missing_online` or `missing_offline`. The report includes both values for changed columns. For numeric inputs, the allowed difference is the larger of the absolute tolerance and the relative tolerance times the larger magnitude. Set a column tolerance to opt decimal strings into absolute comparisons. Null values compare exactly.

Decimal strings keep every digit, including inside arrays and objects. With `tolerances: { spent: 0.01 }`, the values `"100.00"` and `"100.01"` are within tolerance. A value of `"100.0100000000000000001"` compared with `"100.00"` counts as a mismatch.

For the CLI, pass two arrays and a configuration object as JSON files to `chronon compare offline.json served.json options.json`.

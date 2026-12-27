# Chronon TypeScript — Historical and real-time features

Define a feature once, then compute it for historical observations and live requests. A GroupBy collects features for a key. A Join combines GroupBys into the inputs for a model.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](FEATURES.md) · [Examples](examples) · [Development](#development) · [License](#license)

## Quick start

From the checkout, run the churn example to compare historical and live results.
Use Ada’s two observations to check which purchases are visible at each date.

```sh
npm ci
npm run demo
```

Each of the three rows matches a live lookup at the same observation time.

| Customer | Observation date | Spent | Orders | Risk band |
| --- | --- | ---: | ---: | --- |
| Ada | June 4 | 30 | 1 | `low` |
| Ada | June 5 | 45 | 2 | `null` |
| Sam | June 4 | 0 | 0 | `null` |

Ada’s second purchase becomes visible on June 5. Two profile updates share that timestamp. The later sequence carries a null risk band, which the Join preserves.

The [project](examples/project.json), [input rows](examples/data.json) and [runnable example](examples/churn.mjs) also show how to save a checkpoint and reproduce the training digest.

## Define a feature

Use the package from a built checkout or install the tarball produced by `npm pack`. This example uses milliseconds since the Unix epoch.

```js
import { FeatureStore, defineProject } from 'chronon-typescript';

const project = defineProject({
  groupBys: [{
    name: 'orders',
    keys: ['customer'],
    sources: [{ table: 'payments', eventId: ['id'] }],
    accuracy: 'temporal',
    windowMode: 'sliding',
    aggregations: [{ operation: 'sum', inputColumn: 'amount', windows: ['1h'] }],
  }],
  joins: [{
    name: 'churn',
    joinParts: [{ groupBy: 'orders' }],
    derivations: [{ name: 'spent', expression: 'coalesce(orders_amount_sum_1h, 0)' }],
  }],
});

const store = new FeatureStore(project);
store.ingest('payments', [
  { id: 1, customer: 'ada', ts: 1000, amount: 30 },
  { id: 2, customer: 'ada', ts: 2000, amount: 15 },
]);

const observations = [{ customer: 'ada', ts: 2000, churned: false }];
const training = store.trainingSet('churn', observations);
console.log(training.rows[0].spent);                         // 30
console.log(store.fetchJoin('churn', { customer: 'ada' }, 2000)); // { spent: 30 }
console.log(store.fetchJoin('churn', { customer: 'ada' }, 2001)); // { spent: 45 }
```

The second payment is at the observation timestamp. Aggregate windows close just before that instant. For a published feature vector, use `fields` to retrieve the latest complete row at or before the timestamp.

## Use the CLI

Run these commands after `npm run build` in the checkout. The installed aliases are `chronon`, `chronon-ts` and `chronon-typescript`.

```sh
node dist/cli.js analyze examples/project.json
node dist/cli.js backfill examples/project.json churn --data examples/data.json --training-set
node dist/cli.js fetch examples/project.json join churn '{"customer":"ada"}' --data examples/data.json --at 2026-06-05
node dist/cli.js serve examples/project.json --data examples/data.json --port 9000
```

With the server running, request both customers in one batch.

```sh
curl -sS 'http://127.0.0.1:9000/v1/features/join/churn?at=2026-06-05' \
  -H 'Content-Type: application/json' -d '[{"customer":"ada"},{"customer":"sam"}]'
```

## Choose a workflow

| Task | Start here |
| --- | --- |
| Model events, database changes or existing vectors | [Sources and time](docs/semantics.md) |
| Reuse a compiled Chronon definition | [Import named-field JSON](FEATURES.md#compiled-definitions) |
| Restore a checkpoint or complete a date range | [Backfill operations](docs/operations.md#daily-backfills) |
| Fetch a batch, serve an external feature or compare results | [Online serving](docs/operations.md#online-serving) |
| Use Iceberg, Kafka, Flink, Redis, MLflow or XGBoost | [Integration guide](docs/integrations.md) |

The engine keeps source histories and indexes in one Node.js process. Choose an input slice that fits memory. Use immutable table snapshots and checkpoints for replay, and stream the observation side in bounded batches for large training sets.

## Guides

[Time and data semantics](docs/semantics.md) · [Serving and recovery](docs/operations.md) · [Integrations](docs/integrations.md)

## Development

`npm run check` runs formatting checks, type checks, tests and an isolated tarball installation. `npm run test:ecosystem` uses the six built sibling packages. `npm run benchmark -- 20000 500` exercises repeated requests against one busy key. [Verification](FEATURES.md#verification) explains the upstream fixture check.

## License

This independent implementation follows [Chronon's feature model](https://chronon.ai/Concepts.html). See the [Apache License 2.0](LICENSE) and [NOTICE](NOTICE) for attribution.

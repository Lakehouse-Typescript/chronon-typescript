# Chronon CLI and feature serving

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Workflows](#choose-a-workflow) · [Development](#development)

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

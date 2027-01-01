# Source and time semantics

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Choose the clock](#choose-the-clock) · [Events](#events) · [Mutable entities](#mutable-entities) · [Keys, containers and snapshots](#keys-containers-and-snapshots) · [Compose features](#compose-features)

## Choose the clock

Use integer epoch milliseconds as numbers, epoch microseconds as bigints, or zoned ISO timestamps with up to six fractional digits. A date such as `2026-06-05` means midnight UTC. `micros` converts all forms to a bigint. Use `stringify` and `parse` for portable JSON. A bigint is encoded as `{"$bigint":"1709251200000001"}`, with `$bigint` reserved for this purpose.

| Question | Rule |
| --- | --- |
| Which aggregate events count at time T? | Event time is at least the window start and strictly before T. |
| Which published vector wins? | Choose one complete row with event time at or before T. Greater sequence wins ties, then later source declaration and ingestion order. |
| When was it knowable? | `availableAtColumn` must be at or before T. With this column omitted, events become available at their event time. |
| What is T for a batch feature? | `snapshot` floors the request to midnight UTC. `temporal` uses the request instant. A topic or mutation topic selects temporal accuracy by default. Other sources default to snapshot accuracy. |
| What happens for an empty history? | Raw outputs are null. A derivation such as `coalesce(orders_count, 0)` can supply a business default. |

A one-hour sliding window ending at 14:27 UTC starts at 13:27. The default sawtooth window rounds the start down to 13:25 and keeps the same end. For durations of at least 12 days the hop is one day. It is one hour from 12 hours, and five minutes from one hour. Shorter durations use a sliding start. Choose `windowMode: 'sliding'` for exact boundaries throughout. Omit `windows` for a lifetime aggregate.

## Events

Use `{ table: 'orders', topic: 'orders', eventId: ['order_id'] }` for immutable inputs. A topic names the stream and selects the default accuracy. The application connects its own consumer. A repeated ID with identical data is counted as a duplicate. Different data under the same ID raises `CONFLICT`. Include every component needed to identify an event.

`query.timeColumn` defaults to `ts` and accepts a column or SQL expression. `query.sequenceColumn` names an integer tie breaker. `query.selects` projects feature columns and `query.wheres` filters raw rows. Grouping keys pass through automatically unless projected under a new expression. `startPartition` and `endPartition` are inclusive dates on `partitionColumn`, which defaults to `ds`.

For `cumulative: true`, each partition is a complete history. Publish a partition with its availability instant in `partitionColumn` (default `ds`). Each request uses the most recent published partition. Event IDs are scoped to the publication instant, down to the microsecond. For example, `1000`, `1000000n` and `"1970-01-01T00:00:01Z"` identify the same partition. Replaying the same event keeps the first row in its original form. A change to another field under the same ID raises `CONFLICT` and keeps the previous stream offsets.

GroupBys sharing a table share its event IDs. Use the same partition column and event ID fields across declarations. Projects with cumulative event IDs receive a new feature version. Restore earlier checkpoints with `FeatureStore.restore(checkpoint)` to consolidate equivalent replays, then materialize training days in a fresh directory. For conflicting rows, reconcile the original events before rebuilding the checkpoint.

## Mutable entities

Each full snapshot establishes a baseline. A mutation changes a row identified by its physical `primaryKey`. That identity stays stable even when the row moves to a different group.

```js
const ratings = {
  name: 'ratings',
  keys: ['item'],
  sources: [{
    kind: 'entities',
    primaryKey: ['review_id'],
    snapshotTable: 'reviews_daily',
    snapshotTimeColumn: 'published',
    mutationTable: 'review_changes',
    mutationTopic: 'review_changes',
    mutationTimeColumn: 'changed',
    reversalColumn: 'before',
    query: { timeColumn: 'created', sequenceColumn: 'seq' },
  }],
  aggregations: [{ operation: 'average', inputColumn: 'rating', windows: ['90d'] }],
};
```

Supply the baseline publication time in `snapshotTimeColumn`, default `ds`. A full baseline supersedes earlier identities. Submit a complete partition in one ingestion batch. Supply upserts with `before: false` and deletions with `before: true`. An update may contain a before and after image at the same change time. The after image wins a sequence tie. The history index resolves versions by change time, then applies the aggregation window to the selected row's event time.

When every aggregation has a finite window, a per-key event-time index limits the search to the widest window. The store checks each candidate against the full revision history of its primary key. A trip moved from one station to another therefore contributes once, at the station known at observation time.

With `timeColumn` omitted, a baseline represents the interval just closed, and a mutation uses its change time. For an existing feature table, use `fields: ['risk', 'credit_limit']` in place of `aggregations`. A null field in the selected vector stays null. `last` as an aggregation selects the most recent present value of its input.

## Keys, containers and snapshots

Keys are ordered tuples of scalar values. A string, a number and a bigint identify distinct keys. A null key has an empty history. An absent required column produces a structured error. Supply plain objects with finite numbers, booleans, strings, bigints, arrays, maps and nulls.

Simple aggregations flatten list inputs. `elementWise: true` keeps positions separate and requires equally sized vectors of present values. Map inputs aggregate independently by map key. Bucketing produces a map for each requested bucket column. Pairing multiple buckets and windows expands their Cartesian product.

`store.snapshot(group, at)` emits keys with a visible row in the widest active window. This includes visible all-null rows. The key set comes from the underlying history before derived defaults are applied.

## Compose features

`keyMapping` runs from observation column to GroupBy key. For example `{ customer: 'id' }` reads `customer` from the request and looks up `id` in the group. Each JoinPart prefixes the group's feature names with its normalized group name and an optional leading prefix.

A source such as `{ kind: 'join', join: 'visits_with_spend' }` feeds an upstream Join into another GroupBy. Configure the upstream left table. Each row is enriched at its own observation time. If a visit at 10:00 arrives at 10:05, downstream features can use it from 10:05 and its spend stays fixed at the 10:00 prediction. A later availability time on the Join source also applies. The engine builds this history on first access and refreshes it after ingestion. The compiler checks the dependency graph for cycles.

Use `bootstrapParts: [{ table: 'served', keyColumns: ['request_id'] }]` to reuse historical feature logs. Supply raw, prefixed feature names in the logged table. Earlier parts take priority, including explicit nulls. The engine computes remaining fields before applying Join derivations. Choose keys unique to the prediction request for point-in-time correctness.

For a delayed log, set `query: { timeColumn: 'recorded', availableAtColumn: 'published' }` on the bootstrap part. The engine reads each configured timestamp from the source row, including columns omitted from `selects`. A logged value becomes eligible when the observation reaches both timestamps. Until then the next eligible part supplies the value, followed by a calculation from source history. Logs keyed by request alone keep their original behavior.

Projects using timed bootstrap logs, a custom event time on a Join source or delayed upstream observations receive a new feature version. Restore the original source checkpoint with `FeatureStore.restore(checkpoint)`, verify `store.version` against `analyze(project).version`, and materialize corrected days into a fresh directory. Use the new version for cached results.

Use `labelPart: { labels: [{ groupBy: 'conversion' }], leftStartOffset: 7, leftEndOffset: 7 }` and `trainingSet(name, rows, { labelDate: '2026-06-12' })` to attach outcomes to June 5 observations. The feature clock stays at each observation. Labels use June 12 midnight UTC. The training set lists only prediction inputs in `features`. Different start and end offsets include every UTC day in that age range.

# Feature reference

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Aggregations](#aggregations) · [Query expressions](#query-expressions) · [Compiled definitions](#compiled-definitions) · [Verification](#verification)

[Semantics](docs/semantics.md) · [Operations](docs/operations.md) · [Integrations](docs/integrations.md)

## Aggregations

Choose an `inputColumn` for each aggregation. Omitting it for `count` counts rows. Each output starts with the input and operation or a custom `name`. A window adds a suffix such as `_7d`. A bucket adds `_by_channel`. `analyze(project)` lists every output before ingestion.

| Operation | Result | Options |
| --- | --- | --- |
| `count`, `sum`, `average` | Count, total, arithmetic mean | Boolean sums count true values. Bigint sums keep integer precision. |
| `min`, `max` | Ordered extremes | Comparable scalar values |
| `variance`, `skew`, `kurtosis` | Population variance, standardized third moment, excess kurtosis | A one-pass update maintains central moments. Undefined moments yield null. |
| `first`, `last` | Earliest or latest present value | Preserves arrays and objects as single values |
| `first_k`, `last_k` | First or last k present values in selection order | Positive `k`, newest first for `last_k` |
| `top_k`, `bottom_k` | Largest or smallest k, retaining ties | Positive `k` |
| `unique_count`, `bounded_unique_count` | Exact cardinality or cardinality capped at k | Bounded default is 8 |
| `histogram` | Frequency map ordered by descending count with stable tie handling | Optional `k` limits the result |
| `approx_unique_count` | Rounded HyperLogLog estimate | `k` is log₂ of the register count, 4–21, default 8 |
| `approx_percentile` | KLL quantiles in requested order | `percentiles` defaults to `[0.5]`, `k` ranges from 8 to 65535, default 128 |
| `approx_histogram_k` | Up to k frequent items and their estimated counts | `k` defaults to 8 |

For number inputs, `sum` and `average` combine exact totals across cached ranges and round once at the end. For example, `[1e40, 1, 1e16, -1e40, -1e16]` sums to `1`. A partial sum can exceed `Number.MAX_VALUE` and later cancel. If the final sum rounds to infinity, the lookup raises `INVALID_ROW`.

Projects with `sum` receive a new feature version. Restore your source checkpoint with `FeatureStore.restore(checkpoint)`, refresh cached features under `store.version` and materialize training days in a fresh directory.

Variance, skew and kurtosis track differences from a local reference value. For readings of `1e16`, `1e16 + 2`, `1e16 + 4` and `1e16 + 6`, the population variance is `5`, skew is `0` and excess kurtosis is approximately `-1.36`.

The earlier update to `average`, `variance`, `skew` and `kurtosis` uses a separate feature version. Follow the same upgrade steps if you are upgrading from before that change.

The approximate operations use [DataSketches](https://github.com/Lakehouse-Typescript/datasketches). The percentile sketch uses a fixed seed for repeatable reads. Statistical estimates can vary between runtimes. For feature parity checks, choose tolerances appropriate to the estimator and dataset.

In an unbucketed window, `first_k` reads from the start of the window and `last_k` reads from the end. Both stop once they find `k` visible, non-null values across all sources. With buckets, they scan the whole window to find every bucket.

For example, `{ operation: 'last_k', inputColumn: 'sku', k: 3, windows: ['1h', '7d'], buckets: ['channel'] }` produces `sku_last3_1h_by_channel` and `sku_last3_7d_by_channel`.

## Query expressions

The expression evaluator supports column references, backtick quoting, nested map and array access, string literals with doubled apostrophes, numeric and boolean literals, null, arithmetic, comparisons, `and`, `or`, `not`, `is null`, `is not null` and searched `case when` expressions. Array indexes begin at zero.

Functions include `if`, `coalesce`, `nullif`, `concat`, `lower`, `upper`, `length`, `abs`, `sqrt`, `log`, `exp`, `round`, `floor`, `ceil`, `pow`, `least`, `greatest` and `unix_timestamp`. `cast` accepts `int`, `bigint`, `float`, `double`, `boolean` and `string`. Each expression can contain up to 512 tokens and 16,384 characters. Filters retain true results. Division by zero yields null.

Source expressions evaluate raw columns. GroupBy derivations read raw aggregates or vector fields. Join derivations read prefixed features and declared `context` values. Include `{ name: '*', expression: '*' }` to retain raw features alongside derived ones. Write transformations that depend on earlier derived outputs as a chain of Joins and GroupBys.

| Expression | Result |
| --- | --- |
| `` payload.`account.id` `` | Reads the literal key `account.id`, just like `payload['account.id']`. Double a backtick inside a quoted key to include it. |
| `length('A🚀')` | Returns `2`. Strings count Unicode code points and arrays count entries. |
| `round(-2.5)` | Returns `-3`. Halfway values round away from zero. |
| `cast(active as boolean)` | Numeric zero is false and other numbers are true. Text accepts `true`, `t`, `yes`, `y`, `1` and `false`, `f`, `no`, `n`, `0` regardless of case. Other text yields null. |
| `cast(16777217 as float)` | Returns `16777216` at 32-bit precision. Use `double` for 64-bit precision. Float casts accept decimal text and return null on overflow. |

### Filter on exact IDs

Use `cast(ref as bigint) = 9007199254740993` to select a decimal ID supplied as text. Plain integer literals beyond JavaScript’s safe range use bigint. Decimal and exponent literals use numbers. For JSON input, send large IDs as strings or use the [bigint encoding](docs/semantics.md#choose-the-clock).

With a bigint and another bigint or safe integer, `+`, `-`, `*` and `%` return an exact bigint. For example, `cast(units as bigint) * 100 - 1` keeps every cent. Division uses numbers and requires both operands to fit the numeric conversion. Use an explicit `cast(... as double)` when approximate arithmetic suits the feature.

Cast before arithmetic when both inputs are numbers and the result could exceed the safe range. A sum can combine bigint values with safe integer defaults, as in `coalesce(cast(units as bigint), 0)`. The sum returns a bigint when the window includes a bigint value. Integer casts return null for unsafe number inputs. In `timeColumn`, a bigint result represents microseconds and a number represents milliseconds.

Computed SQL expressions have a dedicated feature version for exact integer arithmetic. This update refreshes the version for projects using quoted fields after a dot, `length`, `round` or casts to `boolean` or `float`. Restore your source checkpoint with `FeatureStore.restore(checkpoint)`, refresh cached features under `store.version` and materialize training days in a fresh directory. Other projects keep their existing version.

## Compiled definitions

`importChronon(value, options)` reads one or several named-field JSON files produced by the upstream compiler. It maps nested GroupBys and Joins, numeric operation IDs, hour and day windows, key mappings, queries, derivations, bootstrap rows, external schemas and label offsets into the native project format.

```sh
node dist/cli.js import compiled.json --entity-keys keys.json --output project.json
node dist/cli.js analyze project.json
```

Supply physical entity identities in `keys.json`, for example `{"catalog.ratings":["review_id"]}`. Use the snapshot table name or the mutation table name for a changes-only source. For an external source with different historical names, the library accepts `offlineMappings: { pricing: { price: 'price_last' } }`.

The execution target is the local TypeScript engine. Use upstream tooling for Python authoring, arbitrary Spark SQL, setup statements, warehouse scheduling, model transforms and JVM deployment. Import reports incompatible expressions and mismatched external fields during validation. Keep storage types aligned with the declared online schema when preparing input rows.

## Verification

The reference revision is [airbnb/chronon at 63cfdf2](https://github.com/airbnb/chronon/tree/63cfdf26c91022763504805eacf8dee910a25d61). Compare the [Thrift API](https://github.com/airbnb/chronon/blob/63cfdf26c91022763504805eacf8dee910a25d61/api/thrift/api.thrift), [window resolution](https://github.com/airbnb/chronon/blob/63cfdf26c91022763504805eacf8dee910a25d61/aggregator/src/main/scala/ai/chronon/aggregator/windowing/Resolution.scala) and [external schema validation](https://github.com/airbnb/chronon/blob/63cfdf26c91022763504805eacf8dee910a25d61/spark/src/main/scala/ai/chronon/spark/Analyzer.scala#L972-L1008).

Run `npm run check:upstream -- /path/to/chronon` against that checkout. The fixture check loads and restores 11 GroupBy and 26 Join definitions with supplied entity identities. Two further Join fixtures exercise the expected external schema mismatch. This check covers configuration translation and checkpoint restoration. The local tests exercise feature values, time boundaries, mutation replay and independent scan comparisons.

Run `npm run test:ecosystem` with built sibling checkouts of `iceberg-typescript`, `kafka-platform`, `flink-typescript`, `redis-platform`, `mlflow-typescript` and `xgboost-typescript`. The suite starts temporary local services and removes its data after execution.

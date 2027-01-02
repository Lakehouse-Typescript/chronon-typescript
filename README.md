# Chronon TypeScript - Build ML features for training and live predictions

Define a feature such as a customer’s spending over the past week, then use it for both historical training data and live predictions. This independent implementation follows [Chronon’s feature model](https://chronon.ai/Concepts.html). A `GroupBy` aggregates events by key, and a `Join` combines features for a model.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/chronon-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/chronon-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Run the [churn example](examples/churn.mjs) from the repository root. It checks that training and live lookups agree at each observation time.

```sh
npm ci
npm run demo
```

Ada’s `spent` total rises from `30` on June 4 to `45` on June 5, when the store learns about her second payment. Sam’s total on June 4 is `0`.

### Check when a payment enters the total

Now move the observation time by one millisecond. Save this as `payments.mjs` in the same directory and run `node payments.mjs`.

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

The second payment lands at 2,000 ms. The one-hour window ends just before the observation time, so training and serving both return `30` at 2,000 ms. At 2,001 ms, that payment counts and the total is `45`.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `chronon`.

Check the feature definitions against the sample tables with `node dist/cli.js validate examples/project.json --data examples/data.json`. The [dispatch example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/order-eligibility.md) compares five historical lookups with live features.

[CLI guide](GUIDE.md) · [Time semantics](docs/semantics.md) · [Online serving](docs/operations.md) · [Integrations](docs/integrations.md)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `chronon`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `chronon` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/chronon" --version
```

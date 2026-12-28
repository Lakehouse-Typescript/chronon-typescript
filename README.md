# Chronon TypeScript — Feature store for training and real-time serving

Define features once and compute them at the time of each training observation or live request. This independent TypeScript implementation follows [Chronon’s feature model](https://chronon.ai/Concepts.html). A GroupBy aggregates events by key and a Join combines the results for a model.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/chronon-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/chronon-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

In this checkout, the [churn example](examples/churn.mjs) compares historical features with live lookups at the same timestamps.

```sh
npm ci
npm run demo
```

The three observations show spending totals of 30, 45 and 0. This smaller example shows exactly when Ada’s second payment enters the total. Save it as `payments.mjs` and run `node payments.mjs` after the demo.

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

Aggregate windows close just before the observation timestamp. At 2,000 ms, training and serving both return 30. At 2,001 ms, the second payment brings the total to 45.

[CLI guide](GUIDE.md) · [Time semantics](docs/semantics.md) · [Online serving](docs/operations.md) · [Integrations](docs/integrations.md)

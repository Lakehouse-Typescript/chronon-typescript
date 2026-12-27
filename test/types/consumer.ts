import {
  Accuracy,
  FeatureStore,
  Operation,
  defineProject,
  type Project,
  type Row,
} from 'chronon-typescript';
import { createFeatureServer } from 'chronon-typescript/server';
import {
  ingestRows,
  RedisFeatures,
  type RedisClient,
  xgboostRows,
} from 'chronon-typescript/integrations';

const project = defineProject({
  groupBys: [
    {
      name: 'spend',
      sources: [{ table: 'orders' }],
      keys: ['id', 'country'],
      accuracy: Accuracy.TEMPORAL,
      aggregations: [{ operation: Operation.SUM, inputColumn: 'amount', windows: ['24h'] }],
    },
  ],
  joins: [
    {
      name: 'score',
      joinParts: [{ groupBy: 'spend', keyMapping: { customer: 'id' } }],
      context: ['factor'],
    },
  ],
});
const store = new FeatureStore(project);
declare const stream: AsyncIterable<{ payload: Row }>;
await ingestRows(store, 'orders', stream, { map: (item) => item.payload });
await ingestRows(store, 'orders', [{ id: 1n }]);
// @ts-expect-error A mapper must produce a row.
await ingestRows(store, 'orders', stream, { map: (item) => item.payload.id });
const keys = { customer: 'abc', country: 'DE', factor: 3 };
store.fetchJoin('score', keys, 0);
store.fetchGroupBy('spend', { id: 'abc', country: 'DE' }, 1n);
createFeatureServer(store);
declare const redis: RedisClient;
new RedisFeatures(redis).publish(store, 'score', keys, 0);
xgboostRows(store.trainingSet('score', [{ ...keys, ts: 42 }]));
// @ts-expect-error unknown Join
store.fetchJoin('unknown', keys);
// @ts-expect-error missing GroupBy key
store.fetchGroupBy('spend', { id: 'abc' });
// @ts-expect-error use the mapped key and supply context
store.fetchJoin('score', { id: 'abc', country: 'DE' });
// @ts-expect-error missing request context
store.fetchJoin('score', { customer: 'abc', country: 'DE' });
defineProject({
  // @ts-expect-error unsupported operation
  groupBys: [{ name: 'g', sources: [], keys: [], aggregations: [{ operation: 'unknown' }] }],
});

declare const dynamic: Project;
declare const row: Row;
new FeatureStore(dynamic).fetchJoin('dynamic', row);
FeatureStore.restore(store.checkpoint()).fetchGroupBy('spend', row);

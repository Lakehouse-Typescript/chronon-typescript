import { FeatureStore, type Project } from 'chronon-typescript';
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
import type { LocalTable } from '../../../iceberg-typescript/dist/entrypoints/table.js';
import type { KafkaConsumer } from '../../../kafka-platform/dist/client/index.js';
import type { RedisProtocolClient } from '../../../redis-platform/dist/index.js';
import type { MlflowClient } from '../../../mlflow-typescript/dist/client.js';
import { StreamExecutionEnvironment } from '../../../flink-typescript/dist/index.js';
import { XGBClassifier } from '../../../xgboost-typescript/dist/index.js';
declare const config: Project;
declare const table: LocalTable;
declare const client: RedisProtocolClient;
declare const kafka: KafkaConsumer;
declare const tracker: MlflowClient;
const store = new FeatureStore(config);
const data = store.trainingSet('score');
await ingestIceberg(store, 'orders', table);
await ingestIceberg(store, 'orders', table, { scan: { snapshotId: 123n } });
await appendTrainingSet(table, data, (row) => ({ amount: Number(row.amount) }));
await new RedisFeatures(client).publish(store, 'score', { id: 1 }, 0);
await logTrainingSet(tracker, 'run', data);
await logTrainingSet(tracker, 'run', data, { dataset: true });
await pollKafka(store, 'orders', kafka, async (state) => {
  FeatureStore.restore(state);
});
new StreamExecutionEnvironment().fromElements({ id: 1, ts: 0 }).sinkTo(flinkSink(store, 'events'));
const model = new XGBClassifier();
model.fit(
  xgboostRows(data),
  data.rows.map((r) => Number(r.y)),
);
bindXGBoost(model.booster, data);
model.predict(xgboostReader(store, model.booster).columns([{ keys: { user: 1 }, at: 20 }]));
model.predict(xgboostColumns(data));

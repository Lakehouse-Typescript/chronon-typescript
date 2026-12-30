import { check, ChrononError } from './errors.js';
import type { FeatureStore, TrainingSet } from './store.js';
import type { IngestResult, Observation, Row, Timestamp } from './types.js';
import {
  fingerprint,
  isRecord,
  micros,
  parse,
  required,
  snapshotRow,
  stringify,
  validateRow,
} from './values.js';

type IngestTarget = Pick<FeatureStore, 'ingest'>;

export interface IngestRowsOptions<T> {
  map?: (value: T) => Row;
  batchSize?: number;
  signal?: AbortSignal;
}

/** Consume a row stream in bounded batches. Each completed batch commits independently. */
export function ingestRows<T>(
  store: IngestTarget,
  name: string,
  input: Iterable<T> | AsyncIterable<T>,
  options: IngestRowsOptions<T> = {},
): Promise<IngestResult> {
  return ingestBatches(store, name, () => input, options);
}

/** Scan an open table handle. The caller controls the snapshot and schema projection. */
export function ingestIceberg<T, O = undefined>(
  store: IngestTarget,
  name: string,
  table: { scan(options?: O): AsyncIterable<T> | Iterable<T> },
  options: IngestRowsOptions<T> & { scan?: O } = {},
): Promise<IngestResult> {
  return ingestBatches(store, name, () => table.scan(options.scan), options);
}

async function ingestBatches<T>(
  store: IngestTarget,
  name: string,
  open: () => Iterable<T> | AsyncIterable<T>,
  options: IngestRowsOptions<T>,
): Promise<IngestResult> {
  const size = options.batchSize ?? 4096;
  check(
    Number.isSafeInteger(size) && size > 0,
    'INVALID_REQUEST',
    'Expected a positive batch size',
  );
  const result = { accepted: 0, duplicates: 0 };
  let rows: Row[] = [];
  const flush = () => {
    options.signal?.throwIfAborted();
    const batch = store.ingest(name, rows);
    result.accepted += batch.accepted;
    result.duplicates += batch.duplicates;
    rows = [];
  };
  options.signal?.throwIfAborted();
  for await (const item of open()) {
    options.signal?.throwIfAborted();
    const row = options.map ? options.map(item) : item;
    rows.push(snapshotRow(row));
    if (rows.length === size) flush();
    options.signal?.throwIfAborted();
  }
  options.signal?.throwIfAborted();
  if (rows.length) flush();
  return result;
}

/** Copy each destination row before the mapper reuses its working storage. */
export function appendTrainingSet<T extends object, R>(
  table: { append(rows: T[]): Promise<R> },
  data: TrainingSet,
  map: (row: Row) => T,
  copy: (row: T) => T = structuredClone,
): Promise<R> {
  return table.append(data.rows.map((row) => copy(map(snapshotRow(row)))));
}

export interface KafkaRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly value: Uint8Array | null;
}

const kafkaText = new TextDecoder('utf-8', { fatal: true });

export function decodeKafka(record: KafkaRecord): Row {
  check(record.value !== null, 'INVALID_ROW', 'Supply a decoder for Kafka tombstones');
  const row = parse(kafkaText.decode(record.value));
  validateRow(row);
  return row;
}

/** Apply a full poll atomically, tracking the consumed offsets inside the store. */
export function ingestKafka<R extends KafkaRecord>(
  store: Pick<FeatureStore, 'ingestStreams'>,
  table: string,
  records: readonly R[],
  decode: (record: R) => Row = decodeKafka,
): IngestResult {
  const streams = new Map<string, { offset: bigint; row: Row }[]>();
  for (const record of records) {
    check(
      Number.isSafeInteger(record.partition) && record.partition >= 0 && record.topic.length,
      'INVALID_ROW',
      'Invalid Kafka topic or partition',
    );
    const id = `${record.topic}:${record.partition}`;
    const stream = streams.get(id) ?? [];
    // The built-in decoder already owns a fresh JSON tree. Custom decoders
    // can reuse the same object across records and even across partitions.
    const { offset } = record;
    const row = decode(record);
    stream.push({ offset, row: decode === decodeKafka ? row : snapshotRow(row) });
    streams.set(id, stream);
  }
  return store.ingestStreams(
    [...streams].map(([partition, records]) => ({ table, partition, records })),
  );
}

/** Persist the rows and positions before acknowledging a consumer batch. */
export async function pollKafka<R extends KafkaRecord>(
  store: Pick<FeatureStore, 'ingestStreams' | 'checkpoint'>,
  table: string,
  consumer: { poll(): Promise<readonly R[]>; commit(): Promise<unknown> },
  save: (checkpoint: string) => Promise<unknown>,
  decode?: (record: R) => Row,
): Promise<IngestResult> {
  const records = await consumer.poll();
  if (records.length === 0) return { accepted: 0, duplicates: 0 };
  const result = ingestKafka(store, table, records, decode);
  await save(store.checkpoint());
  await consumer.commit();
  return result;
}

/** A single-writer Flink sink. Configure eventId on the source for replay-safe writes. */
export function flinkSink<T extends Row = Row>(
  store: IngestTarget,
  table: string,
  { batchSize = 1 }: { batchSize?: number } = {},
) {
  return {
    name: `Chronon ${table}`,
    deliveryGuarantee: 'at-least-once' as const,
    write(
      records: AsyncIterable<{ readonly value: T }>,
      context: { readonly signal: AbortSignal },
    ): Promise<IngestResult> {
      return ingestRows(store, table, records, {
        batchSize,
        signal: context.signal,
        map: (record) => record.value,
      });
    },
  };
}

export interface RedisClient {
  sendCommand(args: string[]): Promise<unknown>;
}

/** A versioned, time-specific materialization. Keys include every request field. */
export class RedisFeatures {
  readonly #client: RedisClient;
  readonly #prefix: string;
  constructor(client: RedisClient, namespace = 'chronon') {
    this.#client = client;
    this.#prefix = namespace;
  }
  #key(version: string, join: string, keys: Row, at: Timestamp) {
    validateRow(keys);
    return this.#prefix + ':' + fingerprint([version, join, keys, micros(at)]);
  }
  async publish(
    store: Pick<FeatureStore, 'reader' | 'version'>,
    join: string,
    keys: Row,
    at: Timestamp,
    ttlSeconds?: number,
  ) {
    const values = store.reader('join', join)(keys, at);
    const args = ['SET', this.#key(store.version, join, keys, at), stringify(values)];
    if (ttlSeconds !== undefined) {
      check(
        Number.isSafeInteger(ttlSeconds) && ttlSeconds > 0,
        'INVALID_REQUEST',
        'Expected a positive TTL',
      );
      args.push('EX', String(ttlSeconds));
    }
    const reply = await this.#client.sendCommand(args);
    check(
      reply === 'OK' ||
        (isRecord(reply) && reply.kind === 'simple-string' && String(reply.value) === 'OK'),
      'INTEGRATION_ERROR',
      'Redis SET did not return OK',
    );
    return values;
  }
  async fetch(version: string, join: string, keys: Row, at: Timestamp): Promise<Row | null> {
    const reply = await this.#client.sendCommand(['GET', this.#key(version, join, keys, at)]);
    if (
      reply === null ||
      (isRecord(reply) && (reply.kind === 'null' || reply.kind === 'null-bulk-string'))
    )
      return null;
    const value = isRecord(reply) && reply.kind === 'bulk-string' ? reply.value : reply;
    check(
      typeof value === 'string' || value instanceof Uint8Array,
      'INTEGRATION_ERROR',
      'Unexpected Redis GET response',
    );
    const data = parse(
      typeof value === 'string' ? value : new TextDecoder('utf-8', { fatal: true }).decode(value),
    );
    validateRow(data);
    return data;
  }
}

type ModelValue = string | number | null;

function modelValue(row: Row, name: string): ModelValue {
  const value = required(row, name);
  check(
    typeof value !== 'object' || value === null,
    'INVALID_ROW',
    `Derive a scalar feature for ${name}`,
  );
  check(
    typeof value !== 'bigint' || Number.isSafeInteger(Number(value)),
    'INVALID_ROW',
    `Scale ${name} into the safe number range`,
  );
  return typeof value === 'bigint' || typeof value === 'boolean' ? Number(value) : value;
}

/** Keep the model input schema in training order. Labels and observation IDs stay separate. */
export function xgboostRows(
  data: Pick<TrainingSet, 'features' | 'rows'>,
): Record<string, ModelValue>[] {
  return data.rows.map((row) =>
    Object.fromEntries(data.features.map((name) => [name, modelValue(row, name)])),
  );
}

function projectColumns<T>(
  names: readonly string[],
  input: readonly T[],
  lookup: (item: T) => Row,
) {
  const columns = names.map(() => new Array<ModelValue>(input.length));
  for (let i = 0; i < input.length; i++) {
    const row = lookup(input[i]!);
    for (let j = 0; j < names.length; j++) columns[j]![i] = modelValue(row, names[j]!);
  }
  return { columns: Object.fromEntries(names.map((name, j) => [name, columns[j]!])) };
}

/** Build XGBoost named columns directly, with one array per model feature. */
export function xgboostColumns(data: Pick<TrainingSet, 'features' | 'rows'>) {
  return projectColumns(data.features, data.rows, (row) => row);
}

function verifyTraining(training: TrainingSet) {
  const { digest, ...data } = training;
  check(fingerprint(data) === digest, 'CONFLICT', 'Training data changed after materialization');
}

interface XGBoostModel {
  readonly featureNames: readonly string[] | null;
  readonly attributes: Map<string, string>;
}

const trainingAttribute = 'chronon.training';

function checkFeatures(model: XGBoostModel, features: readonly string[]) {
  const names = model.featureNames;
  check(
    names && names.length === features.length && features.every((name, i) => name === names[i]),
    'CONFLICT',
    'XGBoost feature names and order must match training',
  );
}

/** Store the verified training identity in a fitted Booster before saving it. */
export function bindXGBoost(model: XGBoostModel, training: TrainingSet): void {
  verifyTraining(training);
  const { join, version, digest, features } = training;
  checkFeatures(model, features);
  const metadata = JSON.stringify({ format: 1, join, version, digest, features });
  const prior = model.attributes.get(trainingAttribute);
  check(
    prior === undefined || prior === metadata,
    'CONFLICT',
    'Model already identifies a different training set',
  );
  model.attributes.set(trainingAttribute, metadata);
}

/** Validate a saved Booster once, then read each batch in observation order at explicit times. */
export function xgboostReader(
  store: Pick<FeatureStore, 'version' | 'reader'>,
  model: XGBoostModel,
) {
  const raw = model.attributes.get(trainingAttribute);
  check(raw, 'INTEGRATION_ERROR', 'Use bindXGBoost before saving the model');
  let data: unknown;
  try {
    data = JSON.parse(raw);
  } catch {
    throw new ChrononError('INTEGRATION_ERROR', 'Invalid Chronon training metadata');
  }
  check(
    isRecord(data) &&
      data.format === 1 &&
      typeof data.join === 'string' &&
      data.join.length > 0 &&
      typeof data.digest === 'string' &&
      /^[0-9a-f]{64}$/.test(data.digest) &&
      typeof data.version === 'string' &&
      Array.isArray(data.features) &&
      data.features.every((name) => typeof name === 'string'),
    'INTEGRATION_ERROR',
    'Invalid Chronon training metadata',
  );
  const { join, digest, version } = data;
  const features: readonly string[] = Object.freeze(data.features);
  check(version === store.version, 'CONFLICT', 'Feature definition version mismatch');
  checkFeatures(model, features);
  const read = store.reader('join', join);
  return {
    join,
    version,
    digest,
    features,
    columns(requests: readonly Observation[]) {
      return projectColumns(features, requests, ({ keys, at }) => {
        check(at !== undefined, 'INVALID_TIME', 'Supply an observation time for each prediction');
        return read(keys, at);
      });
    },
  };
}

export interface TrackingClient {
  logBatch(
    runId: string,
    data: {
      tags: { key: string; value: string }[];
      metrics: { key: string; value: number; timestamp: number }[];
    },
  ): Promise<unknown>;
}

export interface DatasetTrackingClient extends TrackingClient {
  logInputs(
    runId: string,
    data: {
      datasets: {
        dataset: { name: string; digest: string; source_type: string; source: string };
        tags: { key: string; value: string }[];
      }[];
    },
  ): Promise<unknown>;
}

export interface DatasetLogOptions {
  dataset: true;
  timestamp?: number;
}

/** Record each distinct training snapshot as a searchable MLflow dataset input. */
export function logTrainingSet(
  client: DatasetTrackingClient,
  runId: string,
  training: TrainingSet,
  options: DatasetLogOptions,
): Promise<void>;
/** Log identifiers and counts to an existing run. Feature values stay with the caller. */
export function logTrainingSet(
  client: TrackingClient,
  runId: string,
  training: TrainingSet,
  timestamp?: number,
): Promise<void>;
export async function logTrainingSet(
  client: TrackingClient | DatasetTrackingClient,
  runId: string,
  training: TrainingSet,
  options: number | DatasetLogOptions = Date.now(),
): Promise<void> {
  verifyTraining(training);
  const { digest } = training;
  const timestamp = typeof options === 'number' ? options : (options?.timestamp ?? Date.now());
  const batch = {
    tags: [
      { key: 'chronon.join', value: training.join },
      { key: 'chronon.version', value: training.version },
      { key: 'chronon.digest', value: digest },
    ],
    metrics: [
      { key: 'chronon.rows', value: training.rows.length, timestamp },
      { key: 'chronon.features', value: training.features.length, timestamp },
    ],
  };
  if (typeof options !== 'number') {
    check(options?.dataset === true, 'INVALID_REQUEST', 'Set dataset to true to record an input');
    check(
      Number.isSafeInteger(timestamp),
      'INVALID_REQUEST',
      'Use an integer millisecond timestamp',
    );
    check(
      'logInputs' in client && typeof client.logInputs === 'function',
      'INTEGRATION_ERROR',
      'Use a tracking client with logInputs to record a dataset',
    );
    await client.logInputs(runId, {
      datasets: [
        {
          dataset: {
            name: training.join,
            digest,
            source_type: 'chronon',
            source: JSON.stringify({ join: training.join, version: training.version }),
          },
          tags: [{ key: 'mlflow.data.context', value: 'training' }],
        },
      ],
    });
  }
  await client.logBatch(runId, batch);
}

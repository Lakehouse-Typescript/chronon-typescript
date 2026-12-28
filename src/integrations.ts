import { check } from './errors.js';
import type { FeatureStore, TrainingSet } from './store.js';
import type { IngestResult, Row, Timestamp } from './types.js';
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

/** Keep the model input schema in training order. Labels and observation IDs stay separate. */
export function xgboostRows(
  data: Pick<TrainingSet, 'features' | 'rows'>,
): Record<string, string | number | null>[] {
  return data.rows.map((row) =>
    Object.fromEntries(
      data.features.map((name) => {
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
        return [
          name,
          typeof value === 'bigint' || typeof value === 'boolean' ? Number(value) : value,
        ];
      }),
    ),
  );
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
  const { digest, ...data } = training;
  check(fingerprint(data) === digest, 'CONFLICT', 'Training data changed after materialization');
  const timestamp = typeof options === 'number' ? options : (options?.timestamp ?? Date.now());
  const batch = {
    tags: [
      { key: 'chronon.join', value: data.join },
      { key: 'chronon.version', value: data.version },
      { key: 'chronon.digest', value: digest },
    ],
    metrics: [
      { key: 'chronon.rows', value: data.rows.length, timestamp },
      { key: 'chronon.features', value: data.features.length, timestamp },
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
            name: data.join,
            digest,
            source_type: 'chronon',
            source: JSON.stringify({ join: data.join, version: data.version }),
          },
          tags: [{ key: 'mlflow.data.context', value: 'training' }],
        },
      ],
    });
  }
  await client.logBatch(runId, batch);
}

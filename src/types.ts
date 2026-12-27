/** Numbers are epoch milliseconds. Bigints are epoch microseconds. */
export type Timestamp = number | bigint | string;
export type Scalar = number | bigint | string | boolean;
export type Value = Scalar | null | readonly Value[] | { readonly [key: string]: Value };
export type Row = Readonly<Record<string, Value>>;
export type Features = Record<string, Value>;
export type Tables = Readonly<Record<string, readonly Row[]>>;

export const Operation = {
  MIN: 'min',
  MAX: 'max',
  FIRST: 'first',
  LAST: 'last',
  UNIQUE_COUNT: 'unique_count',
  APPROX_UNIQUE_COUNT: 'approx_unique_count',
  COUNT: 'count',
  SUM: 'sum',
  AVERAGE: 'average',
  VARIANCE: 'variance',
  SKEW: 'skew',
  KURTOSIS: 'kurtosis',
  APPROX_PERCENTILE: 'approx_percentile',
  LAST_K: 'last_k',
  FIRST_K: 'first_k',
  TOP_K: 'top_k',
  BOTTOM_K: 'bottom_k',
  HISTOGRAM: 'histogram',
  APPROX_HISTOGRAM_K: 'approx_histogram_k',
  BOUNDED_UNIQUE_COUNT: 'bounded_unique_count',
} as const;
export type Operation = (typeof Operation)[keyof typeof Operation];
export const Accuracy = { TEMPORAL: 'temporal', SNAPSHOT: 'snapshot' } as const;
export type Accuracy = (typeof Accuracy)[keyof typeof Accuracy];
export type Window = `${number}${'h' | 'd' | 'm' | 's'}`;

export interface Query {
  /** Expressions evaluated on raw input. Source keys pass through automatically. */
  selects?: Readonly<Record<string, string>>;
  wheres?: readonly string[];
  timeColumn?: string;
  /** Earliest instant at which the data could have been observed. */
  availableAtColumn?: string;
  sequenceColumn?: string;
  partitionColumn?: string;
  startPartition?: string;
  endPartition?: string;
}

export interface EventSource {
  kind?: 'events';
  table: string;
  topic?: string;
  query?: Query;
  /** Each partition contains a complete history as of its publication time. */
  cumulative?: boolean;
  /** Idempotency key for streaming and batch overlap. */
  eventId?: readonly string[];
}

export interface EntitySource {
  kind: 'entities';
  /** Each full snapshot has a visibility timestamp in snapshotTimeColumn. */
  snapshotTable?: string;
  snapshotTimeColumn?: string;
  mutationTable?: string;
  mutationTopic?: string;
  mutationTimeColumn?: string;
  reversalColumn?: string;
  /** Identity of the mutable row, independent of its grouping keys. */
  primaryKey: readonly string[];
  query?: Query;
}

export interface JoinSource {
  kind: 'join';
  /** Upstream Join with a configured left table, evaluated as of each left row. */
  join: string;
  query?: Query;
}

export type Source = EventSource | EntitySource | JoinSource;

export interface Aggregation {
  operation: Operation;
  /** Omit for count(*). */
  inputColumn?: string;
  windows?: readonly Window[];
  buckets?: readonly string[];
  k?: number;
  percentiles?: readonly number[];
  elementWise?: boolean;
  /** Replaces the input and operation portion of the output name. */
  name?: string;
}

export interface Derivation {
  name: string;
  expression: string;
}

export interface GroupBy {
  name: string;
  sources: readonly Source[];
  keys: readonly string[];
  /** Choose aggregations or the fields of the latest complete row. */
  aggregations?: readonly Aggregation[];
  fields?: readonly string[];
  accuracy?: Accuracy;
  windowMode?: 'sawtooth' | 'sliding';
  derivations?: readonly Derivation[];
}

export interface JoinPart {
  groupBy: string;
  /** Left column to GroupBy key. Unmapped keys retain their names. */
  keyMapping?: Readonly<Record<string, string>>;
  prefix?: string;
}

export interface BootstrapPart {
  table: string;
  keyColumns: readonly string[];
  query?: Query;
}

export interface LabelPart {
  labels: readonly JoinPart[];
  /** Include observations between these offsets (UTC days before the label date). */
  leftStartOffset: number;
  leftEndOffset: number;
}

export interface ExternalPart {
  /** Use contextual to take values directly from a request. */
  source: string;
  keys: readonly string[];
  fields: readonly string[];
  prefix?: string;
  keyMapping?: Readonly<Record<string, string>>;
  offlineGroupBy?: string;
  /** External field to historical GroupBy output name. */
  offlineMapping?: Readonly<Record<string, string>>;
}
export type ExternalProviders = Readonly<
  Record<string, (keys: Row, at: bigint, signal?: AbortSignal) => Row | Promise<Row>>
>;

export interface Join {
  name: string;
  left?: { table: string; query?: Query };
  joinParts: readonly JoinPart[];
  bootstrapParts?: readonly BootstrapPart[];
  labelPart?: LabelPart;
  externalParts?: readonly ExternalPart[];
  derivations?: readonly Derivation[];
  /** Explicit request columns available to derivations in both modes. */
  context?: readonly string[];
}

export interface Project {
  groupBys: readonly GroupBy[];
  joins?: readonly Join[];
}

/** Retain literal names for type-safe requests. */
export function defineProject<const P extends Project>(project: P): P {
  return project;
}

export type GroupName<P extends Project> = P['groupBys'][number]['name'];
export type JoinName<P extends Project> = P extends { joins: readonly Join[] }
  ? P['joins'][number]['name']
  : string;
type NamedGroup<P extends Project, Name extends string> = Extract<
  P['groupBys'][number],
  { name: Name }
>;
type NamedJoin<P extends Project, Name extends string> = Extract<
  NonNullable<P['joins']>[number],
  { name: Name }
>;
type KeyRow<Keys extends string> = string extends Keys
  ? Row
  : Row & Readonly<Record<Keys, Scalar | null>>;
type MappedKeys<Keys extends string, Part> = Part extends { keyMapping: infer Map }
  ? Exclude<Keys, Map[keyof Map]> | (keyof Map & string)
  : Keys;
type PartKeys<P extends Project, Part> = Part extends { groupBy: infer Name extends string }
  ? MappedKeys<NamedGroup<P, Name>['keys'][number], Part>
  : never;
type ContextKeys<Spec> = Spec extends { context: readonly (infer Key extends string)[] }
  ? Key
  : never;
export type GroupKeys<P extends Project, Name extends string> = KeyRow<
  NamedGroup<P, Name>['keys'][number]
>;
export type JoinKeys<P extends Project, Name extends string> = KeyRow<
  PartKeys<P, NamedJoin<P, Name>['joinParts'][number]>
> &
  Readonly<Record<ContextKeys<NamedJoin<P, Name>>, Value>>;

export interface Observation {
  keys: Row;
  at: Timestamp;
}
export interface IngestBatch {
  table: string;
  rows: readonly Row[];
}
export interface IngestResult {
  accepted: number;
  duplicates: number;
}

import { check, ChrononError } from './errors.js';
import { evaluate, History } from './history.js';
import {
  analyze,
  compile,
  type GroupPlan,
  type JoinPlan,
  type BootstrapPlan,
  type PartPlan,
  type Plan,
} from './plan.js';
import type {
  ExternalProviders,
  Features,
  GroupKeys,
  JoinKeys,
  GroupName,
  IngestBatch,
  IngestResult,
  JoinName,
  Observation,
  Project,
  Row,
  Tables,
  Timestamp,
} from './types.js';
import {
  DAY,
  floorTime,
  canonical,
  fingerprint,
  isRecord,
  keyFor,
  micros,
  parse,
  project,
  read,
  required,
  snapshotRow,
  stringify,
  timeAt,
  validateRow,
} from './values.js';

interface Table {
  rows: Row[];
  histories: History[];
  ids: Map<string, Row>;
}

// Compare publication instants on the same clock as History. Keep the original row for queries.
function eventIdentityRow(row: Row, partition?: string): Row {
  return partition ? { ...row, [partition]: timeAt(row, partition) } : row;
}

export interface BackfillOptions {
  /** Inclusive lower and exclusive upper bound on left timestamps. */
  start?: Timestamp;
  end?: Timestamp;
  timeColumn?: string;
  /** Attach labels as of this UTC date for eligible observations. */
  labelDate?: Timestamp;
}

export interface TrainingSet {
  version: string;
  join: string;
  features: string[];
  rows: Row[];
  digest: string;
}

export interface LookupResult {
  entityKeys: Row;
  features: Features;
}

function combine(left: Row, features: Features, passthrough = false): Row {
  for (const name of Object.keys(features))
    check(
      !Object.hasOwn(left, name) ||
        (passthrough && canonical(left[name]) === canonical(features[name])),
      'CONFLICT',
      `Feature would overwrite observation column ${name}`,
    );
  return { ...left, ...features };
}

function bounds(options: BackfillOptions) {
  const start = options.start === undefined ? undefined : micros(options.start);
  const end = options.end === undefined ? undefined : micros(options.end);
  check(
    start === undefined || end === undefined || start <= end,
    'INVALID_REQUEST',
    'Backfill range is reversed',
  );
  return (t: bigint) => (start === undefined || t >= start) && (end === undefined || t < end);
}

/** A versioned set of source histories shared by historical and live queries. */
export class FeatureStore<const P extends Project = Project> {
  readonly #plan: Plan;
  #revision = 0;
  readonly #tables = new Map<string, Table>();
  readonly #histories = new Map<GroupPlan, History[]>();
  readonly #bootstrap = new Map<BootstrapPlan, Map<string, { row: Row; visibleAt?: bigint }>>();
  readonly #materialized = new Set<GroupPlan>();
  readonly #offsets = new Map<string, bigint>();
  readonly version: string;

  constructor(config: P, tables: Tables = {}) {
    this.#plan = compile(structuredClone(config));
    this.version = this.#plan.version;
    for (const table of this.#plan.tables)
      this.#tables.set(table, { rows: [], histories: [], ids: new Map() });
    for (const group of this.#plan.groups.values()) {
      const histories = group.sources.map((plan, i) => {
        const history = new History(group, i);
        for (const name of plan.tables) this.#tables.get(name)!.histories.push(history);
        return history;
      });
      this.#histories.set(group, histories);
    }
    check(isRecord(tables), 'INVALID_ROW', 'Expected a map of table names to rows');
    this.ingestBatch(Object.entries(tables).map(([table, rows]) => ({ table, rows })));
  }

  describe() {
    return structuredClone(analyze(this.#plan.config));
  }

  #group(name: string): GroupPlan {
    const group = this.#plan.groups.get(name);
    check(group, 'UNKNOWN_FEATURE', `Unknown GroupBy ${name}`);
    return group;
  }

  #join(name: string): JoinPlan {
    const join = this.#plan.joins.get(name);
    check(join, 'UNKNOWN_FEATURE', `Unknown Join ${name}`);
    return join;
  }

  ingest(table: string, rows: readonly Row[]): IngestResult {
    return this.ingestBatch([{ table, rows }]);
  }

  /** Stage rows and index changes before committing them as one synchronous transaction. */
  ingestBatch(batches: readonly IngestBatch[]): IngestResult {
    const changes: (() => void)[] = [];
    const staged = new Map<Table, Map<string, Row>>();
    const sizes = new Map<Table, number>();
    let accepted = 0,
      duplicates = 0;
    for (const batch of batches) {
      const table = this.#tables.get(batch.table);
      check(table, 'UNKNOWN_SOURCE', `Unknown table ${batch.table}`);
      check(Array.isArray(batch.rows), 'INVALID_ROW', `Expected rows for ${batch.table}`);
      const eventId = this.#plan.eventIds.get(batch.table);
      for (const input of batch.rows) {
        const row = snapshotRow(input);
        if (eventId) {
          const identity = eventIdentityRow(row, eventId.partition);
          const id = keyFor(identity, eventId.columns);
          check(id !== null, 'INVALID_ROW', 'Event IDs must be non-null');
          const pending = staged.get(table) ?? new Map<string, Row>();
          const prior = pending.get(id) ?? table.ids.get(id);
          if (prior) {
            check(
              canonical(eventIdentityRow(prior, eventId.partition)) === canonical(identity),
              'CONFLICT',
              `Conflicting event ID in ${batch.table}`,
            );
            duplicates++;
            continue;
          }
          pending.set(id, row);
          staged.set(table, pending);
        }
        const order = sizes.get(table) ?? table.rows.length;
        for (const history of table.histories)
          changes.push(history.prepare(batch.table, row, order));
        changes.push(() => table.rows.push(row));
        sizes.set(table, order + 1);
        accepted++;
      }
    }
    if (accepted) {
      this.#revision++;
      this.#materialized.clear();
      this.#bootstrap.clear();
    }
    for (const change of changes) change();
    for (const [table, rows] of staged) for (const [id, row] of rows) table.ids.set(id, row);
    return { accepted, duplicates };
  }

  /** Replay-safe ordered batches. The offset is the last applied record in a stream partition. */
  ingestStream(
    table: string,
    partition: string,
    records: readonly { offset: bigint; row: Row }[],
  ): IngestResult {
    return this.ingestStreams([{ table, partition, records }]);
  }

  ingestStreams(
    streams: readonly {
      table: string;
      partition: string;
      records: readonly { offset: bigint; row: Row }[];
    }[],
  ): IngestResult {
    const positions = new Map<string, bigint>();
    let replayed = 0;
    const batches = streams.map(({ table, partition, records }) => {
      check(
        typeof partition === 'string' && partition.length,
        'INVALID_REQUEST',
        'Expected a stream partition',
      );
      const id = stringify([table, partition]);
      check(!positions.has(id), 'INVALID_REQUEST', 'Group records by stream partition');
      let last = this.#offsets.get(id) ?? -1n;
      let previous = -1n;
      const rows: Row[] = [];
      for (const record of records) {
        check(
          typeof record.offset === 'bigint' && record.offset > previous,
          'INVALID_ROW',
          'Stream offsets must increase within each batch',
        );
        previous = record.offset;
        if (record.offset > last) {
          rows.push(record.row);
          last = record.offset;
        } else replayed++;
      }
      positions.set(id, last);
      return { table, rows };
    });
    const result = this.ingestBatch(batches);
    for (const [id, last] of positions) if (last >= 0n) this.#offsets.set(id, last);
    return { accepted: result.accepted, duplicates: result.duplicates + replayed };
  }

  offset(table: string, partition: string): bigint | undefined {
    return this.#offsets.get(stringify([table, partition]));
  }

  #resolve(group: GroupPlan): History[] {
    const histories = this.#histories.get(group)!;
    if (this.#materialized.has(group)) return histories;
    for (const [i, source] of group.sources.entries()) {
      if (source.spec.kind !== 'join') continue;
      const upstream = this.#join(source.spec.join);
      const left = upstream.spec.left!;
      const history = new History(group, i);
      for (const [order, raw] of this.#tables.get(left.table)!.rows.entries()) {
        const row = upstream.transform(raw);
        if (!row) continue;
        const at = upstream.time(raw);
        // Enrich at prediction time, then publish once the observation itself is available.
        const column = left.query?.availableAtColumn;
        const available = column ? timeAt(raw, column) : at;
        const enriched = combine(
          row,
          this.#lookup(upstream, row, at, this.#precomputed(upstream, row, at)),
          true,
        );
        const event = source.spec.query?.timeColumn ? enriched : { ...enriched, ts: at };
        history.prepare(left.table, event, order, available > at ? available : at)();
      }
      histories[i] = history;
    }
    this.#materialized.add(group);
    return histories;
  }

  #evaluate(group: GroupPlan, keys: Row, at: bigint): Features {
    return evaluate(group, this.#resolve(group), keys, at);
  }

  #precomputed(join: JoinPlan, row: Row, at: bigint): Features {
    const covered: Features = {};
    for (const part of join.bootstrap) {
      let index = this.#bootstrap.get(part);
      if (!index) {
        index = new Map();
        for (const raw of this.#tables.get(part.table)!.rows) {
          const saved = part.transform(raw);
          if (!saved) continue;
          const id = keyFor(saved, part.keys);
          check(
            id !== null && !index.has(id),
            'CONFLICT',
            'Bootstrap keys must be unique and non-null in ' + part.table,
          );
          index.set(id, { row: saved, visibleAt: part.visibleAt?.(raw) });
        }
        this.#bootstrap.set(part, index);
      }
      if (!index.size) continue;
      const id = keyFor(row, part.keys);
      const saved = id === null ? undefined : index.get(id);
      if (!saved || (saved.visibleAt !== undefined && saved.visibleAt > at)) continue;
      for (const name of join.raw)
        if (!Object.hasOwn(covered, name) && Object.hasOwn(saved.row, name))
          covered[name] = saved.row[name]!;
    }
    return covered;
  }

  #parts(parts: PartPlan[], row: Row, at: bigint, raw: Features): Features {
    for (const { group, prefix, mapping } of parts) {
      if (group.projection.names.every((name) => Object.hasOwn(raw, prefix + name))) continue;
      const keys = Object.fromEntries(mapping.map(([left, right]) => [right, required(row, left)]));
      const result = this.#evaluate(group, keys, at);
      for (const [name, value] of Object.entries(result))
        if (!Object.hasOwn(raw, prefix + name)) raw[prefix + name] = value;
    }
    return raw;
  }

  #lookup(join: JoinPlan, row: Row, at: bigint, raw: Features = {}): Features {
    this.#parts(join.parts, row, at, raw);
    for (const { spec, mapping, prefix, offline } of join.external) {
      if (spec.fields.every((k) => Object.hasOwn(raw, prefix + k))) continue;
      const context = spec.source === 'contextual';
      const keys = Object.fromEntries(
        mapping.map(([left, right]) => [
          right,
          context ? read(row, left) : offline ? required(row, left) : null,
        ]),
      );
      const values = offline ? this.#evaluate(offline, keys, at) : keys;
      for (const field of spec.fields) {
        if (Object.hasOwn(raw, prefix + field)) continue;
        const name =
          spec.offlineMapping && Object.hasOwn(spec.offlineMapping, field)
            ? spec.offlineMapping[field]!
            : field;
        raw[prefix + field] = offline || context ? required(values, name) : null;
      }
    }
    return join.projection.apply(
      raw,
      join.spec.context ? project(row, join.spec.context) : undefined,
    );
  }

  /** Fetch service-backed fields in parallel, with the same derivations as historical reads. */
  onlineReader(name: string, providers: ExternalProviders) {
    const join = this.#join(name);
    return async (
      input: Row,
      time: Timestamp = Date.now(),
      signal?: AbortSignal,
    ): Promise<Features> => {
      validateRow(input);
      signal?.throwIfAborted();
      const row = structuredClone(input);
      const at = micros(time);
      const raw = this.#parts(join.parts, row, at, {});
      await Promise.all(
        join.external.map(async ({ spec, mapping, prefix }) => {
          if (spec.source === 'contextual') return;
          const provider = Object.hasOwn(providers, spec.source)
            ? providers[spec.source]
            : undefined;
          check(provider, 'INTEGRATION_ERROR', 'Missing provider for ' + spec.source);
          const keys = Object.fromEntries(
            mapping.map(([left, right]) => [right, required(row, left)]),
          );
          let result: unknown;
          try {
            const output = provider(structuredClone(keys), at, signal);
            // Awaiting a plain row would let the next call reuse its storage first.
            result = typeof output?.then === 'function' ? await output : output;
          } catch (cause) {
            signal?.throwIfAborted();
            throw new ChrononError(
              'INTEGRATION_ERROR',
              'External provider failed for ' + spec.source,
              { cause },
            );
          }
          const values = snapshotRow(result);
          for (const field of spec.fields) raw[prefix + field] = required(values, field);
        }),
      );
      signal?.throwIfAborted();
      return structuredClone(this.#lookup(join, row, at, raw));
    };
  }

  fetchGroupBy<N extends GroupName<P>>(
    name: N,
    keys: GroupKeys<P, NoInfer<N>>,
    at: Timestamp = Date.now(),
  ): Features {
    validateRow(keys);
    return structuredClone(this.#evaluate(this.#group(name), keys, micros(at)));
  }

  fetchJoin<N extends JoinName<P>>(
    name: N,
    keys: JoinKeys<P, NoInfer<N>>,
    at: Timestamp = Date.now(),
  ): Features {
    validateRow(keys);
    return structuredClone(this.#lookup(this.#join(name), keys, micros(at)));
  }

  fetchMany(
    kind: 'groupby' | 'join',
    name: string,
    requests: readonly Observation[],
  ): LookupResult[] {
    const lookup = this.reader(kind, name);
    return requests.map(({ keys, at }) => ({
      entityKeys: structuredClone(keys),
      features: lookup(keys, at),
    }));
  }

  /** Bind a validated feature name for servers handling dynamic requests. */
  reader(kind: 'groupby' | 'join', name: string): (keys: Row, at?: Timestamp) => Features {
    check(kind === 'groupby' || kind === 'join', 'INVALID_REQUEST', 'Expected groupby or join');
    const group = kind === 'groupby' ? this.#group(name) : undefined;
    const join = kind === 'join' ? this.#join(name) : undefined;
    return (keys, at = Date.now()) => {
      validateRow(keys);
      const time = micros(at);
      return structuredClone(
        group ? this.#evaluate(group, keys, time) : this.#lookup(join!, keys, time),
      );
    };
  }

  /** Preserve left order and multiplicity. Read the configured left table when observations are omitted. */
  backfill(name: JoinName<P>, observations?: readonly Row[], options: BackfillOptions = {}): Row[] {
    const join = this.#join(name);
    const left = join.spec.left;
    const input = observations ?? (left && this.#tables.get(left.table)!.rows);
    check(Array.isArray(input), 'INVALID_REQUEST', 'Supply observations or configure a left table');
    const within = bounds(options);
    const output: Row[] = [];
    const labelAt =
      options.labelDate === undefined ? undefined : floorTime(micros(options.labelDate), DAY);
    check(
      labelAt === undefined || join.spec.labelPart,
      'INVALID_REQUEST',
      'Configure labelPart before supplying labelDate',
    );
    for (const raw of input) {
      validateRow(raw);
      const row = join.transform(raw);
      if (!row) continue;
      const time = options.timeColumn ? timeAt(raw, options.timeColumn) : join.time(raw);
      if (!within(time)) continue;
      let labels: Features = {};
      if (labelAt !== undefined) {
        const age = (labelAt - floorTime(time, DAY)) / DAY;
        const { leftStartOffset, leftEndOffset } = join.spec.labelPart!;
        if (age < BigInt(leftEndOffset) || age > BigInt(leftStartOffset)) continue;
        labels = this.#parts(join.labels, row, labelAt, {});
      }
      const features = this.#lookup(join, row, time, this.#precomputed(join, row, time));
      output.push(combine(combine(row, features, true), labels));
    }
    return structuredClone(output);
  }

  /** Yield bounded batches from an external observation stream. */
  async *backfillStream(
    name: JoinName<P>,
    input: AsyncIterable<Row> | Iterable<Row>,
    options: BackfillOptions & { batchSize?: number; signal?: AbortSignal } = {},
  ): AsyncGenerator<Row[]> {
    const revision = this.#revision;
    const stable = () =>
      check(
        this.#revision === revision,
        'CONFLICT',
        'Source data changed during streamed backfill. Use a restored checkpoint for a fixed view',
      );
    const size = options.batchSize ?? 1024;
    check(
      Number.isSafeInteger(size) && size > 0,
      'INVALID_REQUEST',
      'Expected a positive batch size',
    );
    this.#join(name);
    bounds(options);
    let rows: Row[] = [];
    for await (const row of input) {
      options.signal?.throwIfAborted();
      stable();
      validateRow(row);
      rows.push(structuredClone(row));
      if (rows.length === size) {
        const batch = this.backfill(name, rows, options);
        if (batch.length) yield batch;
        rows = [];
      }
    }
    options.signal?.throwIfAborted();
    stable();
    if (rows.length) {
      const batch = this.backfill(name, rows, options);
      if (batch.length) yield batch;
    }
  }

  snapshot(name: GroupName<P>, at: Timestamp): Row[] {
    const group = this.#group(name);
    const keys = new Map<string, Row>();
    for (const h of this.#resolve(group)) for (const [id, key] of h.keys) keys.set(id, key);
    const time = micros(at);
    const rows: Row[] = [];
    for (const [, key] of [...keys].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
      const values = evaluate(group, this.#histories.get(group)!, key, time, true);
      if (values) rows.push(combine(key, values));
    }
    return structuredClone(rows);
  }

  trainingSet(
    name: JoinName<P>,
    observations?: readonly Row[],
    options?: BackfillOptions,
  ): TrainingSet {
    const rows = this.backfill(name, observations, options);
    const features = [...this.#join(name).projection.names];
    const data = { version: this.version, join: name, features, rows };
    return { ...data, digest: fingerprint(data) };
  }

  /** Group the configured observations in one pass, preserving their order inside each UTC day. */
  *trainingDays(
    name: JoinName<P>,
    days: readonly string[],
    labelDate?: Timestamp,
  ): Generator<{ day: string; training: TrainingSet }> {
    const join = this.#join(name);
    const left = join.spec.left;
    check(left, 'INVALID_REQUEST', 'Daily backfills require a left table');
    const buckets = new Map<bigint, Row[]>();
    for (const day of days) {
      check(typeof day === 'string' && day.length === 10, 'INVALID_TIME', 'Expected a UTC date');
      const start = micros(day);
      check(!buckets.has(start), 'INVALID_REQUEST', 'Duplicate backfill day');
      buckets.set(start, []);
    }
    if (!buckets.size) return;
    for (const raw of this.#tables.get(left.table)!.rows) {
      if (!join.transform(raw)) continue;
      const start = floorTime(join.time(raw), DAY);
      buckets.get(start)?.push(raw);
    }
    for (const day of days) {
      const rows = buckets.get(micros(day))!;
      yield { day, training: this.trainingSet(name, rows, { labelDate }) };
    }
  }

  stats(now: Timestamp = Date.now()) {
    const at = micros(now);
    return {
      version: this.version,
      tables: Object.fromEntries([...this.#tables].map(([name, t]) => [name, t.rows.length])),
      sources: [...this.#histories.keys()].flatMap((group) =>
        this.#resolve(group).map((h) => ({
          groupBy: group.spec.name,
          tables: [...h.plan.tables],
          keys: h.keys.size,
          latestMicros: h.latest ?? null,
          lagMicros: h.latest === undefined ? null : at - h.latest,
        })),
      ),
    };
  }

  /** Capture independent, portable source rows, definitions and replay positions. */
  checkpoint(): string {
    const data = {
      format: 1,
      config: this.#plan.config,
      tables: Object.fromEntries([...this.#tables].map(([name, table]) => [name, table.rows])),
      offsets: [...this.#offsets],
    };
    return stringify({ ...data, digest: fingerprint(data) });
  }

  static restore(checkpoint: string, expectedVersion?: string): FeatureStore {
    const value = parse(checkpoint);
    check(
      isRecord(value) &&
        value.format === 1 &&
        isRecord(value.tables) &&
        Array.isArray(value.offsets),
      'INVALID_CHECKPOINT',
      'Expected a format 1 checkpoint',
    );
    const { digest, ...data } = value;
    check(digest === fingerprint(data), 'INVALID_CHECKPOINT', 'Checkpoint digest mismatch');
    const store = new FeatureStore(value.config as Project, value.tables as Tables);
    check(
      expectedVersion === undefined || store.version === expectedVersion,
      'INVALID_CHECKPOINT',
      'Feature definition version mismatch',
    );
    for (const pair of value.offsets) {
      check(
        Array.isArray(pair) &&
          typeof pair[0] === 'string' &&
          typeof pair[1] === 'bigint' &&
          pair[1] >= 0n,
        'INVALID_CHECKPOINT',
        'Invalid stream position',
      );
      store.#offsets.set(pair[0], pair[1]);
    }
    return store;
  }
}

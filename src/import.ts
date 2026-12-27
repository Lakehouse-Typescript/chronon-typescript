import { check } from './errors.js';
import { analyze } from './plan.js';
import type {
  Aggregation,
  Derivation,
  GroupBy,
  Join,
  Operation,
  Project,
  Query,
  Source,
  Window,
} from './types.js';
import { canonical, isRecord } from './values.js';

// Numeric IDs in Chronon's api/thrift/api.thrift, independent of JS object order.
const operations: Operation[] = [
  'min',
  'max',
  'first',
  'last',
  'unique_count',
  'approx_unique_count',
  'count',
  'sum',
  'average',
  'variance',
  'skew',
  'kurtosis',
  'approx_percentile',
  'last_k',
  'first_k',
  'top_k',
  'bottom_k',
  'histogram',
  'approx_histogram_k',
  'bounded_unique_count',
];
type RecordValue = Record<string, unknown>;

function object(value: unknown, label: string): RecordValue {
  check(isRecord(value), 'INVALID_CONFIG', `Expected ${label} in Chronon definition`);
  return value;
}
function list(value: unknown, label: string): unknown[] {
  check(Array.isArray(value), 'INVALID_CONFIG', `Expected ${label} array`);
  return value;
}
function name(config: RecordValue): string {
  const name = object(config.metaData, 'metaData').name;
  check(typeof name === 'string' && name, 'INVALID_CONFIG', 'Expected metadata name');
  return name;
}
function unsupported(config: RecordValue, fields: string[]) {
  for (const key of fields) {
    const value = config[key];
    const empty =
      value == null ||
      (Array.isArray(value) && value.length === 0) ||
      (isRecord(value) && !Object.keys(value).length);
    check(empty, 'INVALID_CONFIG', `Chronon import requires native configuration for ${key}`);
  }
}
function flag(value: unknown): boolean {
  check(
    [true, false, 0, 1].includes(value as boolean | number),
    'INVALID_CONFIG',
    'Expected a Thrift boolean',
  );
  return Boolean(value);
}
function query(input: unknown): Query {
  const q = object(input ?? {}, 'query');
  unsupported(q, ['setups']);
  const { setups, mutationTimeColumn, reversalColumn, ...rest } = q;
  return rest as Query;
}
function aggregation(input: unknown): Aggregation {
  const agg = object(input, 'aggregation');
  const operation =
    typeof agg.operation === 'number'
      ? operations[agg.operation]
      : (String(agg.operation).toLowerCase() as Operation);
  check(
    operation && operations.includes(operation),
    'INVALID_CONFIG',
    `Unknown Chronon operation ${agg.operation}`,
  );
  const args = object(agg.argMap ?? {}, 'argMap');
  check(
    Object.keys(args).every((k) => k === 'k' || k === 'percentiles'),
    'INVALID_CONFIG',
    'Unsupported aggregation argument',
  );
  const result: Aggregation = { operation, inputColumn: agg.inputColumn as string };
  if (args.k !== undefined) result.k = Number(args.k);
  if (args.percentiles !== undefined) {
    let p: unknown = args.percentiles;
    if (typeof p === 'string') {
      try {
        p = JSON.parse(p);
      } catch {
        check(false, 'INVALID_CONFIG', 'Expected a JSON array in percentiles');
      }
    }
    result.percentiles = list(p, 'percentiles') as number[];
  }
  if (agg.windows != null)
    result.windows = list(agg.windows, 'windows').map((item) => {
      const { length, timeUnit } = object(item, 'window');
      check(
        typeof length === 'number' && [0, 1, 'HOURS', 'DAYS'].includes(timeUnit as string | number),
        'INVALID_CONFIG',
        'Expected Chronon hour or day window',
      );
      return (String(length) + (timeUnit === 0 || timeUnit === 'HOURS' ? 'h' : 'd')) as Window;
    });
  if (agg.buckets != null) result.buckets = list(agg.buckets, 'buckets') as string[];
  if (agg.elementWise != null && flag(agg.elementWise)) result.elementWise = true;
  return result;
}
function derivations(input: unknown): Derivation[] | undefined {
  if (input == null) return;
  const fields = list(input, 'derivations');
  if (fields.length)
    return fields.map((value) => {
      const d = object(value, 'derivation');
      return { name: d.name as string, expression: d.expression as string };
    });
  return;
}

export interface ImportOptions {
  /** Physical primary key columns by snapshot table, or mutation table for CDC-only inputs. */
  entityKeys?: Readonly<Record<string, readonly string[]>>;
  /** Explicit mapping for external fields whose offline feature names differ. */
  offlineMappings?: Readonly<Record<string, Readonly<Record<string, string>>>>;
}

/** Convert Chronon's compiled, named-field JSON into a native executable project. */
export function importChronon(input: unknown, options: ImportOptions = {}): Project {
  const groups = new Map<string, GroupBy>();
  const joins = new Map<string, Join>();
  function record<T extends GroupBy | Join>(map: Map<string, T>, spec: T) {
    const prior = map.get(spec.name);
    check(
      !prior || canonical(prior) === canonical(spec),
      'CONFLICT',
      `Conflicting definitions of ${spec.name}`,
    );
    map.set(spec.name, spec);
    return spec.name;
  }

  function source(input: unknown): Source {
    const s = object(input, 'source');
    check(Object.keys(s).length === 1, 'INVALID_CONFIG', 'Expected one Chronon source variant');
    if (s.events) {
      const events = object(s.events, 'events');
      return {
        kind: 'events',
        table: events.table as string,
        topic: events.topic as string | undefined,
        cumulative: events.isCumulative == null ? undefined : flag(events.isCumulative),
        query: query(events.query),
      };
    }
    if (s.entities) {
      const entities = object(s.entities, 'entities');
      const table = (entities.snapshotTable ?? entities.mutationTable) as string;
      const primaryKey = options.entityKeys?.[table];
      check(
        primaryKey,
        'INVALID_CONFIG',
        `Supply entityKeys for ${table} to identify mutable rows`,
      );
      const q = object(entities.query ?? {}, 'entity query');
      return {
        kind: 'entities',
        primaryKey,
        snapshotTable: entities.snapshotTable as string | undefined,
        snapshotTimeColumn: q.partitionColumn as string | undefined,
        mutationTable: entities.mutationTable as string | undefined,
        mutationTopic: entities.mutationTopic as string | undefined,
        mutationTimeColumn: q.mutationTimeColumn as string | undefined,
        reversalColumn:
          (q.reversalColumn as string | undefined) ??
          (entities.mutationTable ? 'is_before' : undefined),
        query: query(q),
      };
    }
    const chain = object(s.joinSource, 'joinSource');
    return {
      kind: 'join',
      join: join(object(chain.join, 'upstream Join')),
      query: query(chain.query),
    };
  }

  function group(g: RecordValue): string {
    const sources = list(g.sources, 'sources').map(source);
    const keys = list(g.keyColumns, 'keyColumns') as string[];
    const aggs = list(g.aggregations ?? [], 'aggregations').map(aggregation);
    const accuracy =
      g.accuracy === 0 || g.accuracy === 'TEMPORAL'
        ? 'temporal'
        : g.accuracy === 1 || g.accuracy === 'SNAPSHOT'
          ? 'snapshot'
          : undefined;
    check(g.accuracy == null || accuracy, 'INVALID_CONFIG', 'Invalid Chronon accuracy');
    const result: GroupBy = {
      name: name(g),
      keys,
      sources,
      accuracy,
      derivations: derivations(g.derivations),
    };
    if (aggs.length) result.aggregations = aggs;
    else
      result.fields = Object.keys(sources[0]?.query?.selects ?? {}).filter(
        (col) => !keys.includes(col),
      );
    return record(groups, result);
  }

  function parts(value: unknown) {
    return list(value, 'joinParts').map((part) => {
      const p = object(part, 'JoinPart');
      return {
        groupBy: group(object(p.groupBy, 'GroupBy')),
        keyMapping: p.keyMapping as Record<string, string> | undefined,
        prefix: p.prefix as string | undefined,
      };
    });
  }

  function join(j: RecordValue): string {
    unsupported(j, ['modelTransforms', 'skewKeys']);
    const left = object(j.left, 'left');
    const input = object(left.events ?? left.entities, 'left events or snapshot');
    check(
      input.isCumulative == null || !flag(input.isCumulative),
      'INVALID_CONFIG',
      'Use a selected partition as the left table',
    );
    const q = query(input.query);
    if (left.entities && !q.timeColumn) q.timeColumn = q.partitionColumn ?? 'ds';
    const joinParts = parts(j.joinParts);
    const spec: Join = {
      name: name(j),
      left: { table: (input.table ?? input.snapshotTable) as string, query: q },
      joinParts,
      derivations: derivations(j.derivations),
    };
    const context =
      spec.derivations
        ?.filter(
          (d) =>
            d.name !== '*' &&
            d.name === d.expression &&
            (d.name === 'ds' || Object.hasOwn(q.selects ?? {}, d.name)),
        )
        .map((d) => d.name) ?? [];
    if (context.length) {
      spec.context = context;
      if (q.selects && context.includes('ds') && !Object.hasOwn(q.selects, 'ds'))
        q.selects = { ...q.selects, ds: q.partitionColumn ?? 'ds' };
    }
    if (j.onlineExternalParts != null) {
      const external = list(j.onlineExternalParts, 'onlineExternalParts');
      if (external.length)
        spec.externalParts = external.map((value) => {
          const p = object(value, 'external part');
          const s = object(p.source, 'external source');
          const source = object(s.metadata, 'external metadata').name as string;
          const columns = (schema: unknown) =>
            list(object(schema, 'schema').params, 'fields').map(
              (field) => object(field, 'field').name as string,
            );
          return {
            source,
            keys: columns(s.keySchema),
            fields: columns(s.valueSchema),
            prefix: p.prefix as string | undefined,
            keyMapping: p.keyMapping as Record<string, string> | undefined,
            offlineMapping: options.offlineMappings?.[source],
            offlineGroupBy: s.offlineGroupBy
              ? group(object(s.offlineGroupBy, 'offline GroupBy'))
              : undefined,
          };
        });
    }
    if (j.bootstrapParts != null) {
      const bootstrap = list(j.bootstrapParts, 'bootstrapParts');
      if (bootstrap.length)
        spec.bootstrapParts = bootstrap.map((value) => {
          const b = object(value, 'bootstrap part');
          return {
            table: b.table as string,
            query: query(b.query),
            keyColumns: list(b.keyColumns ?? j.rowIds, 'bootstrap keys') as string[],
          };
        });
    }
    if (j.labelPart != null) {
      const label = object(j.labelPart, 'labelPart');
      spec.labelPart = {
        labels: parts(label.labels),
        leftStartOffset: label.leftStartOffset as number,
        leftEndOffset: label.leftEndOffset as number,
      };
    }
    return record(joins, spec);
  }

  for (const item of Array.isArray(input) ? input : [input]) {
    const config = object(item, 'GroupBy or Join');
    if (config.joinParts) join(config);
    else group(config);
  }
  const project: Project = JSON.parse(
    JSON.stringify({ groupBys: [...groups.values()], joins: [...joins.values()] }),
  );
  analyze(project);
  return project;
}

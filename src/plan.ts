import { check } from './errors.js';
import { compileExpression, type Expression, usesUpdatedSql } from './expression.js';
import {
  Operation,
  type Aggregation,
  type ExternalPart,
  type JoinPart,
  type Derivation,
  type Features,
  type GroupBy,
  type Join,
  type Project,
  type Query,
  type Row,
  type Source,
} from './types.js';
import {
  canonical,
  duration,
  fingerprint,
  isRecord,
  micros,
  project,
  required,
  timeAt,
} from './values.js';

export interface Output {
  name: string;
  agg: Aggregation;
  width?: bigint;
  bucket?: string;
}

export interface Projection {
  names: string[];
  apply: (input: Row, extra?: Row) => Features;
}

export interface SourcePlan {
  spec: Source;
  transform: (row: Row) => Row | null;
  time: (row: Row) => bigint;
  tables: string[];
}
export interface GroupPlan {
  spec: GroupBy;
  sources: SourcePlan[];
  outputs: Output[];
  widestWindow: bigint | undefined;
  projection: Projection;
  accuracy: 'temporal' | 'snapshot';
}
export interface PartPlan {
  group: GroupPlan;
  prefix: string;
  mapping: [string, string][];
}
export interface BootstrapPlan {
  table: string;
  keys: readonly string[];
  transform: (row: Row) => Row | null;
  visibleAt?: (row: Row) => bigint;
}

export interface JoinPlan {
  external: {
    spec: ExternalPart;
    prefix: string;
    mapping: [string, string][];
    offline?: GroupPlan;
  }[];
  bootstrap: BootstrapPlan[];
  labels: PartPlan[];
  raw: string[];
  spec: Join;
  parts: PartPlan[];
  projection: Projection;
  transform: (row: Row) => Row | null;
  time: (row: Row) => bigint;
  keys: string[];
}
export interface Plan {
  config: Project;
  version: string;
  groups: Map<string, GroupPlan>;
  joins: Map<string, JoinPlan>;
  tables: Set<string>;
  eventIds: Map<string, { columns: readonly string[]; partition?: string }>;
}

function options(value: unknown, fields: string, context: string): void {
  check(isRecord(value), 'INVALID_CONFIG', `Expected an object for ${context}`);
  const permitted = new Set(fields.split(' '));
  for (const key of Object.keys(value))
    check(permitted.has(key), 'INVALID_CONFIG', `Unknown ${context} option ${key}`);
}
function identifier(name: unknown): asserts name is string {
  check(
    typeof name === 'string' && /^[a-zA-Z_]\w*$/.test(name) && name !== '__proto__',
    'INVALID_CONFIG',
    `Invalid column or prefix ${String(name)}`,
  );
}
function objectName(name: unknown): asserts name is string {
  check(
    typeof name === 'string' && /^[\w][\w./:=+-]*$/.test(name),
    'INVALID_CONFIG',
    `Invalid name ${String(name)}`,
  );
}
function names(list: readonly string[], context: string): void {
  check(
    Array.isArray(list) && list.length > 0,
    'INVALID_CONFIG',
    `Expected a nonempty list of ${context}`,
  );
  for (const name of list) identifier(name);
  check(new Set(list).size === list.length, 'INVALID_CONFIG', `Duplicate ${context}`);
}
function array(value: unknown, context: string): void {
  check(
    Array.isArray(value) && value.length > 0,
    'INVALID_CONFIG',
    `Expected a nonempty list of ${context}`,
  );
}

function projection(
  raw: string[],
  derivations?: readonly Derivation[],
  extras: readonly string[] = [],
): Projection {
  if (raw.length) names(raw, 'raw output columns');
  const available = new Set([...raw, ...extras]);
  check(
    available.size === raw.length + extras.length,
    'INVALID_CONFIG',
    'Context and feature names overlap',
  );
  const paths: [string, Expression][] = [];
  if (derivations !== undefined) array(derivations, 'derivations');
  for (const d of derivations ?? [{ name: '*', expression: '*' }]) {
    options(d, 'name expression', 'derivation');
    if (d.name === '*' && d.expression === '*') {
      paths.push(...raw.map((name): [string, Expression] => [name, (row) => required(row, name)]));
    } else {
      identifier(d.name);
      paths.push([d.name, compileExpression(d.expression, available)]);
    }
  }
  const columns = paths.map(([name]) => name);
  if (columns.length) names(columns, 'derived output columns');
  return {
    names: columns,
    apply: (input, extra) => {
      const row = extra ? { ...input, ...extra } : input;
      return Object.fromEntries(paths.map(([name, compute]) => [name, compute(row)]));
    },
  };
}

function expand(agg: Aggregation): Output[] {
  options(
    agg,
    'operation inputColumn name windows buckets k percentiles elementWise',
    'aggregation',
  );
  const { operation: op, inputColumn, k, windows, buckets, percentiles } = agg;
  check(Object.values(Operation).includes(op), 'INVALID_CONFIG', `Unknown aggregation ${op}`);
  if (op !== 'count' || inputColumn !== undefined) identifier(inputColumn);
  if (agg.name !== undefined) identifier(agg.name);
  const ranked = ['first_k', 'last_k', 'top_k', 'bottom_k'].includes(op);
  if (k !== undefined || ranked) {
    check(
      k !== undefined && Number.isSafeInteger(k) && k > 0,
      'INVALID_CONFIG',
      `${op} expects positive integer k`,
    );
    check(
      ranked ||
        [
          'histogram',
          'approx_histogram_k',
          'approx_unique_count',
          'bounded_unique_count',
          'approx_percentile',
        ].includes(op),
      'INVALID_CONFIG',
      `${op} does not accept k`,
    );
    if (op === 'approx_percentile')
      check(k >= 8 && k <= 65535, 'INVALID_CONFIG', 'KLL k must be 8–65535');
    if (op === 'approx_unique_count')
      check(k >= 4 && k <= 21, 'INVALID_CONFIG', 'HLL k must be 4–21');
    if (op === 'approx_histogram_k')
      check(k <= 2 ** 28, 'INVALID_CONFIG', 'Histogram k exceeds the sketch limit');
  }
  if (op === 'approx_percentile' && percentiles !== undefined) {
    check(
      Array.isArray(percentiles) &&
        percentiles.length &&
        percentiles.every((p) => Number.isFinite(p) && p >= 0 && p <= 1),
      'INVALID_CONFIG',
      'Expected percentiles between zero and one',
    );
  } else
    check(percentiles === undefined, 'INVALID_CONFIG', 'Percentiles require approx_percentile');
  if (agg.elementWise !== undefined)
    check(
      typeof agg.elementWise === 'boolean' &&
        (!agg.elementWise || !['first', 'last', 'first_k', 'last_k'].includes(op)),
      'INVALID_CONFIG',
      'Expected a simple operation for elementWise',
    );
  if (windows !== undefined) array(windows, 'windows');
  if (buckets !== undefined) names(buckets, 'buckets');
  const suffix = ranked ? op.slice(0, -2) + k : op;
  const base = agg.name ?? (inputColumn ? `${inputColumn}_${suffix}` : 'count');
  return (buckets ?? [undefined]).flatMap((bucket) =>
    (windows ?? [undefined]).map((window) => {
      check(
        window === undefined || typeof window === 'string',
        'INVALID_CONFIG',
        'Expected a duration string',
      );
      const width = window === undefined ? undefined : duration(window);
      return {
        agg,
        width,
        bucket,
        name: base + (window ? '_' + window : '') + (bucket ? '_by_' + bucket : ''),
      };
    }),
  );
}

export function inPartition(query: Query | undefined, row: Row): boolean {
  if (!query?.startPartition && !query?.endPartition) return true;
  const day = required(row, query.partitionColumn ?? 'ds');
  check(
    typeof day === 'string' && day.length === 10,
    'INVALID_ROW',
    'Expected a yyyy-mm-dd partition',
  );
  micros(day);
  return (
    (!query.startPartition || day >= query.startPartition) &&
    (!query.endPartition || day <= query.endPartition)
  );
}

function transform(
  query: Query = {},
  keys: readonly string[] = [],
  checkPartition = true,
): (row: Row) => Row | null {
  options(
    query,
    'selects wheres timeColumn sequenceColumn availableAtColumn partitionColumn startPartition endPartition',
    'query',
  );
  for (const column of [query.sequenceColumn, query.availableAtColumn, query.partitionColumn])
    if (column !== undefined) identifier(column);
  if (query.selects !== undefined)
    check(isRecord(query.selects), 'INVALID_CONFIG', 'Expected a selects map');
  if (query.wheres !== undefined)
    check(Array.isArray(query.wheres), 'INVALID_CONFIG', 'Expected a list of filters');
  const selects = Object.entries(query.selects ?? {}).map(([name, sql]) => {
    identifier(name);
    return [name, compileExpression(sql)] as const;
  });
  const filters = query.wheres?.map((sql) => compileExpression(sql)) ?? [];
  const { startPartition: start, endPartition: end } = query;
  for (const date of [start, end])
    if (date !== undefined) {
      check(
        typeof date === 'string' && date.length === 10,
        'INVALID_CONFIG',
        'Expected a yyyy-mm-dd partition',
      );
      micros(date);
    }
  check(!start || !end || start <= end, 'INVALID_CONFIG', 'Partition range is reversed');
  return (row) => {
    if (checkPartition && !inPartition(query, row)) return null;
    for (const filter of filters) {
      const keep = filter(row);
      check(
        keep === null || typeof keep === 'boolean',
        'INVALID_ROW',
        'A where expression must return a boolean',
      );
      if (!keep) return null;
    }
    if (!query.selects) return row;
    const result = Object.fromEntries(selects.map(([key, expr]) => [key, expr(row)]));
    return {
      ...project(
        row,
        keys.filter((k) => !Object.hasOwn(result, k)),
      ),
      ...result,
    };
  };
}

function timeExpression(query?: Query) {
  const get = compileExpression(query?.timeColumn ?? 'ts');
  return (row: Row) => {
    const time = get(row);
    check(
      typeof time === 'bigint' || typeof time === 'string' || typeof time === 'number',
      'INVALID_TIME',
      'Expected a timestamp from timeColumn',
    );
    return micros(time);
  };
}

// Untimed logs are keyed by request alone. Resolve explicit clocks before projection.
function bootstrapClock(query?: Query) {
  const recorded = query?.timeColumn === undefined ? undefined : timeExpression(query);
  const column = query?.availableAtColumn;
  if (!column) return recorded;
  return (row: Row) => {
    const published = timeAt(row, column);
    const event = recorded?.(row);
    return event !== undefined && event > published ? event : published;
  };
}

function sourcePlan(source: Source, group: GroupBy, outputs: Output[]): SourcePlan {
  check(isRecord(source), 'INVALID_CONFIG', 'Expected a source');
  const tables: string[] = [];
  if (source.kind === 'join') {
    options(source, 'kind join query', 'Join source');
    objectName(source.join);
  } else if (source.kind === 'entities') {
    options(
      source,
      'kind snapshotTable snapshotTimeColumn mutationTable mutationTopic mutationTimeColumn reversalColumn primaryKey query',
      'entity source',
    );
    names(source.primaryKey, 'primary keys');
    for (const key of [source.snapshotTimeColumn, source.mutationTimeColumn, source.reversalColumn])
      if (key !== undefined) identifier(key);
    if (source.mutationTopic !== undefined) objectName(source.mutationTopic);
    for (const table of [source.snapshotTable, source.mutationTable])
      if (table !== undefined) tables.push(table);
    check(
      tables.length && tables[0] !== tables[1],
      'INVALID_CONFIG',
      'Supply distinct snapshot and/or mutation tables',
    );
  } else {
    options(source, 'kind table topic query cumulative eventId', 'event source');
    check(
      source.kind === undefined || source.kind === 'events',
      'INVALID_CONFIG',
      'Unknown source kind',
    );
    tables.push(source.table);
    if (source.topic !== undefined) objectName(source.topic);
    if (source.eventId !== undefined) names(source.eventId, 'event IDs');
    if (source.cumulative !== undefined)
      check(
        typeof source.cumulative === 'boolean',
        'INVALID_CONFIG',
        'Expected boolean cumulative',
      );
  }
  tables.forEach(objectName);
  const apply = transform(source.query, group.keys, false);
  if (source.query?.selects) {
    const selected = new Set([...group.keys, ...Object.keys(source.query.selects)]);
    for (const name of [
      ...(group.fields ?? []),
      ...outputs.flatMap((o) => [o.agg.inputColumn, o.bucket]),
    ]) {
      if (name)
        check(
          selected.has(name),
          'INVALID_CONFIG',
          `Column ${name} is missing from selects in ${group.name}`,
        );
    }
  }
  return { spec: source, tables, transform: apply, time: timeExpression(source.query) };
}

function compileGroup(spec: GroupBy): GroupPlan {
  options(spec, 'name keys fields aggregations accuracy windowMode sources derivations', 'GroupBy');
  objectName(spec.name);
  names(spec.keys, 'group keys');
  array(spec.sources, 'sources');
  check(
    (spec.fields === undefined) !== (spec.aggregations === undefined),
    'INVALID_CONFIG',
    `Choose fields or aggregations for ${spec.name}`,
  );
  if (spec.fields !== undefined) names(spec.fields, 'fields');
  if (spec.aggregations !== undefined) array(spec.aggregations, 'aggregations');
  const outputs = spec.aggregations?.flatMap(expand) ?? [];
  const sources = spec.sources.map((s) => sourcePlan(s, spec, outputs));
  const streamed = spec.sources.some((s) =>
    s.kind === 'entities' ? s.mutationTopic : s.kind === 'join' ? false : s.topic,
  );
  const accuracy = spec.accuracy ?? (streamed ? 'temporal' : 'snapshot');
  check(['snapshot', 'temporal'].includes(accuracy), 'INVALID_CONFIG', 'Unknown accuracy');
  check(
    spec.windowMode === undefined || ['sliding', 'sawtooth'].includes(spec.windowMode),
    'INVALID_CONFIG',
    'Unknown window mode',
  );
  const derived = projection(
    spec.fields ? [...spec.fields] : outputs.map((o) => o.name),
    spec.derivations,
  );
  check(
    !derived.names.some((name) => spec.keys.includes(name)),
    'INVALID_CONFIG',
    `GroupBy ${spec.name} outputs overlap keys`,
  );
  const widestWindow =
    spec.fields || outputs.some((o) => o.width === undefined)
      ? undefined
      : outputs.reduce((size, o) => (o.width! > size ? o.width! : size), 0n);
  return { spec, outputs, widestWindow, accuracy, sources, projection: derived };
}

function keyMapping(
  keys: readonly string[],
  renames?: Readonly<Record<string, string>>,
): [string, string][] {
  if (renames !== undefined)
    check(isRecord(renames), 'INVALID_CONFIG', 'Expected keyMapping object');
  const mapped = new Map<string, string>();
  for (const [left, right] of Object.entries(renames ?? {})) {
    identifier(left);
    check(
      keys.includes(right) && !mapped.has(right),
      'INVALID_CONFIG',
      'Invalid mapping for ' + right,
    );
    mapped.set(right, left);
  }
  const mapping = keys.map((key): [string, string] => [mapped.get(key) ?? key, key]);
  names(
    mapping.map(([left]) => left),
    'mapped keys',
  );
  return mapping;
}

function compileJoin(spec: Join, groups: Map<string, GroupPlan>): JoinPlan {
  options(
    spec,
    'name left joinParts derivations context bootstrapParts labelPart externalParts',
    'Join',
  );
  objectName(spec.name);
  check(Array.isArray(spec.joinParts), 'INVALID_CONFIG', 'Expected join parts');
  check(
    spec.joinParts.length || spec.externalParts?.length || spec.left,
    'INVALID_CONFIG',
    'Empty Join requires a left table',
  );
  if (spec.context !== undefined) names(spec.context, 'context columns');
  if (spec.left !== undefined) {
    options(spec.left, 'table query', 'left source');
    objectName(spec.left.table);
  }
  const compilePart = (part: JoinPart): PartPlan => {
    options(part, 'groupBy prefix keyMapping', 'join part');
    const group = groups.get(part.groupBy);
    check(group, 'INVALID_CONFIG', `Unknown GroupBy ${part.groupBy}`);
    if (part.prefix !== undefined) identifier(part.prefix);
    const mapping = keyMapping(group.spec.keys, part.keyMapping);
    const prefix = (part.prefix ? part.prefix + '_' : '') + part.groupBy.replace(/\W/g, '_') + '_';
    return { group, prefix, mapping };
  };
  const parts = spec.joinParts.map(compilePart);
  const label = spec.labelPart;
  if (label !== undefined) {
    options(label, 'labels leftStartOffset leftEndOffset', 'label part');
    array(label.labels, 'labels');
    check(
      Number.isSafeInteger(label.leftStartOffset) &&
        Number.isSafeInteger(label.leftEndOffset) &&
        label.leftEndOffset >= 0 &&
        label.leftStartOffset >= label.leftEndOffset,
      'INVALID_CONFIG',
      'Invalid label day offsets',
    );
  }
  const labels = label?.labels.map(compilePart) ?? [];
  const labelNames = labels.flatMap((p) => p.group.projection.names.map((name) => p.prefix + name));
  if (labelNames.length) names(labelNames, 'label columns');
  if (spec.bootstrapParts !== undefined) array(spec.bootstrapParts, 'bootstrap parts');
  const bootstrap = (spec.bootstrapParts ?? []).map((b) => {
    options(b, 'table query keyColumns', 'bootstrap part');
    objectName(b.table);
    names(b.keyColumns, 'bootstrap keys');
    return {
      table: b.table,
      keys: b.keyColumns,
      transform: transform(b.query, b.keyColumns),
      visibleAt: bootstrapClock(b.query),
    };
  });
  if (spec.externalParts !== undefined) array(spec.externalParts, 'external parts');
  const external = (spec.externalParts ?? []).map((part) => {
    options(
      part,
      'source keys fields prefix keyMapping offlineGroupBy offlineMapping',
      'external part',
    );
    objectName(part.source);
    names(part.keys, 'external keys');
    names(part.fields, 'external output fields');
    if (part.prefix !== undefined) identifier(part.prefix);
    const mapping = keyMapping(part.keys, part.keyMapping);
    const prefix =
      'ext_' + (part.prefix ? part.prefix + '_' : '') + part.source.replace(/\W/g, '_') + '_';
    if (part.source === 'contextual')
      check(
        part.fields.every((k) => part.keys.includes(k)) && !part.offlineGroupBy,
        'INVALID_CONFIG',
        'Contextual fields must be supplied as keys',
      );
    const offline = part.offlineGroupBy === undefined ? undefined : groups.get(part.offlineGroupBy);
    if (part.offlineGroupBy !== undefined) {
      check(
        offline &&
          offline.spec.keys.length === part.keys.length &&
          offline.spec.keys.every((key) => part.keys.includes(key)),
        'INVALID_CONFIG',
        'Invalid offline GroupBy or keys for ' + part.source,
      );
      for (const field of part.fields) {
        const name =
          part.offlineMapping && Object.hasOwn(part.offlineMapping, field)
            ? part.offlineMapping[field]!
            : field;
        check(
          offline.projection.names.includes(name),
          'INVALID_CONFIG',
          'Supply offlineMapping for ' + part.source + '.' + field,
        );
      }
    }
    if (part.offlineMapping !== undefined)
      check(
        offline &&
          isRecord(part.offlineMapping) &&
          Object.keys(part.offlineMapping).every((k) => part.fields.includes(k)),
        'INVALID_CONFIG',
        'Invalid offline mapping',
      );
    return { spec: part, prefix, mapping, offline };
  });
  const keys = [
    ...new Set([...parts, ...external].flatMap((p) => p.mapping.map(([left]) => left))),
  ];
  const raw = parts.flatMap((part) =>
    part.group.projection.names.map((name) => part.prefix + name),
  );
  for (const part of external) raw.push(...part.spec.fields.map((name) => part.prefix + name));
  const derived = projection(raw, spec.derivations, spec.context);
  for (const name of derived.names) {
    if (!keys.includes(name) && !spec.context?.includes(name)) continue;
    const expr = spec.derivations?.find((d) => d.name === name)?.expression;
    check(
      expr === name ||
        external.some(
          (p) =>
            p.spec.source === 'contextual' &&
            p.mapping.some(([left, right]) => left === name && expr === p.prefix + right),
        ),
      'INVALID_CONFIG',
      'Join outputs overlap request columns',
    );
  }
  check(
    labelNames.every((name) => !derived.names.includes(name)),
    'INVALID_CONFIG',
    'Labels overlap model features',
  );
  return {
    spec,
    parts,
    keys,
    raw,
    labels,
    bootstrap,
    external,
    projection: derived,
    transform: transform(spec.left?.query),
    time: timeExpression(spec.left?.query),
  };
}

function usesExpression(config: Project, matches: (sql: string) => boolean): boolean {
  const query = (q?: Query) =>
    q &&
    ((q.timeColumn && matches(q.timeColumn)) ||
      q.wheres?.some(matches) ||
      Object.values(q.selects ?? {}).some(matches));
  const derived = (d: Derivation) => matches(d.expression);
  return (
    config.groupBys.some(
      (g) => g.derivations?.some(derived) || g.sources.some((s) => query(s.query)),
    ) ||
    !!config.joins?.some(
      (j) =>
        j.derivations?.some(derived) ||
        query(j.left?.query) ||
        j.bootstrapParts?.some((p) => query(p.query)),
    )
  );
}

export function compile(config: Project): Plan {
  options(config, 'groupBys joins', 'project');
  check(
    Array.isArray(config.groupBys) && (config.groupBys.length || config.joins?.length),
    'INVALID_CONFIG',
    'Expected feature definitions',
  );
  if (config.joins !== undefined)
    check(Array.isArray(config.joins), 'INVALID_CONFIG', 'Expected a list of joins');
  const groups = new Map<string, GroupPlan>();
  const joins = new Map<string, JoinPlan>();
  const tables = new Set<string>();
  const eventIds: Plan['eventIds'] = new Map();
  for (const spec of config.groupBys) {
    const group = compileGroup(spec);
    check(!groups.has(spec.name), 'INVALID_CONFIG', `Duplicate GroupBy ${spec.name}`);
    groups.set(spec.name, group);
    for (const { spec: source, tables: inputs } of group.sources) {
      for (const table of inputs) tables.add(table);
      if (source.kind === 'join' || source.kind === 'entities' || !source.eventId) continue;
      // Rows are ingested once per physical table, before any source projections.
      const partition = source.cumulative ? (source.query?.partitionColumn ?? 'ds') : undefined;
      const columns = partition
        ? [partition, ...source.eventId.filter((key) => key !== partition)]
        : source.eventId;
      const id = { columns, partition };
      const prior = eventIds.get(source.table);
      check(
        !prior || canonical(prior) === canonical(id),
        'INVALID_CONFIG',
        `Conflicting event IDs for ${source.table}`,
      );
      eventIds.set(source.table, id);
    }
  }
  for (const spec of config.joins ?? []) {
    const join = compileJoin(spec, groups);
    check(!joins.has(spec.name), 'INVALID_CONFIG', `Duplicate Join ${spec.name}`);
    joins.set(spec.name, join);
    if (spec.left) tables.add(spec.left.table);
    for (const b of join.bootstrap) tables.add(b.table);
  }
  // Separate cached features and completed training days computed with earlier visibility rules.
  let timed = [...joins.values()].some((join) => join.bootstrap.some((part) => part.visibleAt));
  const visiting = new Set<GroupPlan>(),
    visited = new Set<GroupPlan>();
  function visit(group: GroupPlan): void {
    if (visited.has(group)) return;
    check(!visiting.has(group), 'INVALID_CONFIG', 'Cycle through GroupBy ' + group.spec.name);
    visiting.add(group);
    for (const { spec } of group.sources)
      if (spec.kind === 'join') {
        const upstream = joins.get(spec.join);
        check(
          upstream?.spec.left,
          'INVALID_CONFIG',
          'Join source requires a Join with a left table: ' + spec.join,
        );
        if (spec.query?.timeColumn || upstream.spec.left.query?.availableAtColumn) timed = true;
        for (const part of upstream.parts) visit(part.group);
        for (const part of upstream.external) if (part.offline) visit(part.offline);
      }
    visiting.delete(group);
    visited.add(group);
  }
  for (const group of groups.values()) visit(group);
  const sums = [...groups.values()].some((group) =>
    group.outputs.some(({ agg }) => agg.operation === 'sum'),
  );
  const statistics = [...groups.values()].some((group) =>
    group.outputs.some(({ agg }) =>
      ['average', 'variance', 'skew', 'kurtosis'].includes(agg.operation),
    ),
  );
  const partitioned = [...eventIds.values()].some((id) => id.partition !== undefined);
  // Source types are known only at ingestion. Any computed expression may use bigints.
  const expressions = usesExpression(
    config,
    (sql) => !/^(?:\*|[a-zA-Z_]\w*|`(?:``|[^`])+`)$/.test(sql.trim()),
  );
  const updatedSql = expressions && usesExpression(config, usesUpdatedSql);
  const semantics = {
    ...(timed && { joinVisibility: 2 }),
    ...(sums && { exactSums: 2 }),
    ...(statistics && { statistics: 2 }),
    ...(partitioned && { cumulativeEventIds: 2 }),
    ...(expressions && { integerExpressions: 2 }),
    ...(updatedSql && { sqlExpressions: 2 }),
  };
  const version = fingerprint(Object.keys(semantics).length ? { config, ...semantics } : config);
  return { config, groups, joins, tables, eventIds, version };
}

export function analyze(config: Project) {
  const plan = compile(config);
  return {
    version: plan.version,
    tables: [...plan.tables],
    groupBys: [...plan.groups.values()].map((g) => ({
      name: g.spec.name,
      keys: g.spec.keys,
      features: g.projection.names,
      accuracy: g.accuracy,
      tables: g.sources.flatMap((s) => s.tables),
      upstreamJoins: g.sources.flatMap((s) => (s.spec.kind === 'join' ? [s.spec.join] : [])),
    })),
    joins: [...plan.joins.values()].map((j) => ({
      name: j.spec.name,
      keys: j.keys,
      context: j.spec.context ?? [],
      features: j.projection.names,
      groupBys: j.parts.map((p) => p.group.spec.name),
      labels: j.labels.flatMap((p) => p.group.projection.names.map((name) => p.prefix + name)),
      bootstrap: j.bootstrap.map((b) => b.table),
      external: j.external.map((p) => p.spec.source),
    })),
  };
}

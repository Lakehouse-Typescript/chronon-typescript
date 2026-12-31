import { aggregate, validateInput } from './aggregation.js';
import { check } from './errors.js';
import { inPartition, type GroupPlan, type Output, type SourcePlan } from './plan.js';
import { RangeIndex } from './ranges.js';
import type { Features, Row, Value } from './types.js';
import {
  DAY,
  compare,
  floorTime,
  keyFor,
  project,
  required,
  timeAt,
  windowStart,
} from './values.js';

interface Entry {
  row: Row;
  key: string | null;
  time: bigint;
  available: bigint;
  sequence: bigint;
  order: number;
  source: number;
}

interface Revision extends Entry {
  id: string;
  version: bigint;
  baseline: boolean;
  removed: boolean;
  before: boolean;
}

function chronological(a: Entry, b: Entry): number {
  return (
    compare(a.time, b.time) ||
    compare(a.sequence, b.sequence) ||
    a.source - b.source ||
    a.order - b.order
  );
}

function revisionOrder(a: Revision, b: Revision): number {
  return (
    compare(a.version, b.version) ||
    Number(b.baseline) - Number(a.baseline) ||
    compare(a.sequence, b.sequence) ||
    Number(b.before) - Number(a.before) ||
    a.order - b.order
  );
}

/** Index of the first item satisfying a monotone predicate. */
function bound<T>(list: readonly T[], after: (entry: T) => boolean): number {
  let lo = 0,
    hi = list.length;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (after(list[mid]!)) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}

function addTo<K, V>(map: Map<K, V[]>, key: K, value: V): void {
  const list = map.get(key);
  if (list) list.push(value);
  else map.set(key, [value]);
}

class Timeline<T extends Entry = Entry> {
  readonly entries: T[] = [];
  readonly index = new RangeIndex(this.entries);
  private sorted = true;
  delayed = false;

  add(event: T): void {
    const tail = this.entries.at(-1);
    if (tail && chronological(tail, event) > 0) this.sorted = false;
    if (event.available > event.time) this.delayed = true;
    this.entries.push(event);
  }

  ordered(): T[] {
    if (!this.sorted) {
      this.entries.sort(chronological);
      this.index.clear();
      this.sorted = true;
    }
    return this.entries;
  }
}

class Partitions {
  private readonly values: bigint[] = [];
  private readonly seen = new Set<bigint>();
  private sorted = true;

  add(at: bigint): void {
    if (this.seen.has(at)) return;
    this.seen.add(at);
    this.values.push(at);
    this.sorted = false;
  }

  asOf(at: bigint): bigint | undefined {
    if (!this.sorted) {
      this.values.sort(compare);
      this.sorted = true;
    }
    return this.values[bound(this.values, (t) => t > at) - 1];
  }
}

function sequence(row: Row, column?: string): bigint {
  if (!column) return 0n;
  const seq = required(row, column);
  check(
    typeof seq === 'bigint' || (typeof seq === 'number' && Number.isSafeInteger(seq)),
    'INVALID_ROW',
    `Expected an integer for ${column}`,
  );
  return BigInt(seq);
}

type Apply = () => void;
const skip = () => {};

export class History {
  readonly plan: SourcePlan;
  readonly group: GroupPlan;
  private readonly source: number;
  private readonly events = new Map<string, Timeline>();
  private readonly cumulative = new Map<bigint, Map<string, Timeline>>();
  private readonly partitions = new Partitions();
  private readonly identities = new Map<string, Set<string>>();
  private readonly revisions = new Map<string, Revision[]>();
  private readonly candidates = new Map<string, Timeline<Revision>>();
  private readonly unsorted = new Set<string>();
  readonly keys = new Map<string, Row>();
  latest?: bigint;

  constructor(group: GroupPlan, source: number) {
    this.plan = group.sources[source]!;
    this.group = group;
    this.source = source;
  }

  /** Validate first. Commit closures only mutate indexes after every table succeeds. */
  prepare(table: string, raw: Row, order: number, upstreamAvailable?: bigint): Apply {
    const { spec, transform } = this.plan;
    const query = spec.query;
    if (!inPartition(query, raw)) return skip;
    const entity = spec.kind === 'entities';
    const baseline = entity && table === spec.snapshotTable;
    const partition = baseline
      ? timeAt(raw, spec.snapshotTimeColumn ?? 'ds')
      : !entity && spec.kind !== 'join' && spec.cumulative
        ? timeAt(raw, query?.partitionColumn ?? 'ds')
        : undefined;
    const before =
      entity && !baseline && spec.reversalColumn ? required(raw, spec.reversalColumn) : false;
    check(typeof before === 'boolean', 'INVALID_ROW', 'Expected a boolean reversal flag');
    const row = before ? null : transform(raw);
    if (!row && !entity)
      return partition === undefined ? skip : () => this.partitions.add(partition);
    const key = row ? keyFor(row, this.group.spec.keys) : null;
    const version = entity
      ? (partition ?? timeAt(raw, spec.mutationTimeColumn ?? 'mutation_ts'))
      : undefined;
    // A full baseline represents state at the close of the preceding interval.
    const time =
      entity && (!query?.timeColumn || before)
        ? baseline && !this.group.spec.fields
          ? version! - 1n
          : version!
        : this.plan.time(raw);
    const available = query?.availableAtColumn
      ? timeAt(raw, query.availableAtColumn)
      : (version ?? time);
    const seq = sequence(raw, query?.sequenceColumn);
    if (row && key !== null) {
      for (const name of this.group.spec.fields ?? []) required(row, name);
      for (const agg of this.group.spec.aggregations ?? []) validateInput(agg, row);
    }
    const entry: Entry = {
      row: row ?? {},
      key,
      time,
      available:
        upstreamAvailable !== undefined && upstreamAvailable > available
          ? upstreamAvailable
          : available,
      sequence: seq,
      order,
      source: this.source,
    };
    const id = entity ? keyFor(raw, spec.primaryKey) : null;
    check(!entity || id !== null, 'INVALID_ROW', 'Entity primary keys must be non-null');
    return () => {
      if (partition !== undefined) this.partitions.add(partition);
      const updated = version ?? time;
      if (this.latest === undefined || updated > this.latest) this.latest = updated;
      if (key !== null && !this.keys.has(key))
        this.keys.set(key, project(entry.row, this.group.spec.keys));
      if (entity) {
        const revision: Revision = {
          ...entry,
          id: id!,
          version: version!,
          baseline,
          removed: !row || key === null,
          before,
        };
        const tail = this.revisions.get(id!)?.at(-1);
        if (tail && revisionOrder(tail, revision) > 0) this.unsorted.add(id!);
        addTo(this.revisions, id!, revision);
        if (key === null) return;
        const members = this.identities.get(key) ?? new Set();
        members.add(id!);
        this.identities.set(key, members);
        if (this.group.widestWindow !== undefined) {
          const timeline = this.candidates.get(key) ?? new Timeline<Revision>();
          timeline.add(revision);
          this.candidates.set(key, timeline);
        }
      } else if (key !== null) {
        let events = this.events;
        if (partition !== undefined) {
          events = this.cumulative.get(partition) ?? new Map();
          this.cumulative.set(partition, events);
        }
        const timeline = events.get(key) ?? new Timeline();
        timeline.add(entry);
        events.set(key, timeline);
      }
    };
  }

  private visible(id: string, at: bigint, baseline: bigint | undefined): Revision | undefined {
    const revisions = this.revisions.get(id)!;
    if (this.unsorted.delete(id)) revisions.sort(revisionOrder);
    for (let i = bound(revisions, (r) => r.version > at) - 1; i >= 0; --i) {
      const r = revisions[i]!;
      if (baseline !== undefined && r.version < baseline) break;
      if (r.available <= at) return r;
    }
    return undefined;
  }

  timeline(key: string, at: bigint): Timeline | undefined {
    const spec = this.plan.spec;
    if (spec.kind !== 'entities') {
      if (spec.kind === 'join' || !spec.cumulative) return this.events.get(key);
      const partition = this.partitions.asOf(at);
      return partition === undefined ? undefined : this.cumulative.get(partition)?.get(key);
    }
    const members = this.identities.get(key);
    if (!members) return undefined;
    const baseline = this.partitions.asOf(at);
    const result = new Timeline();
    const width = this.group.widestWindow;
    if (width !== undefined) {
      const candidates = this.candidates.get(key)!.ordered();
      const start = windowStart(at, width, this.group.spec.windowMode === 'sliding');
      const lo = bound(candidates, (r) => r.time >= start);
      const hi = bound(candidates, (r) => r.time >= at);
      // A later correction can move an event outside the window or into a different group.
      if (hi - lo < members.size) {
        for (let i = lo; i < hi; ++i) {
          const r = candidates[i]!;
          if (r.available <= at && this.visible(r.id, at, baseline) === r) result.add(r);
        }
        return result;
      }
    }
    // For broad windows and frequently edited entities, resolve each identity only once.
    for (const id of members) {
      const r = this.visible(id, at, baseline);
      if (r && !r.removed && r.key === key) result.add(r);
    }
    return result;
  }
}

function latest(timeline: Timeline, at: bigint): Entry | undefined {
  const list = timeline.ordered();
  for (let i = bound(list, (e) => e.time > at) - 1; i >= 0; --i) {
    const event = list[i]!;
    if (event.available <= at) return event;
  }
  return undefined;
}

function* range(
  timeline: Timeline,
  start: bigint | undefined,
  at: bigint,
  newestFirst = false,
): Generator<Entry> {
  const list = timeline.ordered();
  if (newestFirst) {
    for (let i = bound(list, (e) => e.time >= at) - 1; i >= 0; --i) {
      const event = list[i]!;
      if (start !== undefined && event.time < start) {
        break;
      }
      if (event.available <= at) {
        yield event;
      }
    }
    return;
  }
  const lo = start === undefined ? 0 : bound(list, (e) => e.time >= start);
  for (let i = lo; i < list.length; i++) {
    const event = list[i]!;
    if (event.time >= at) break;
    if (event.available <= at) yield event;
  }
}

function* rows(
  timelines: Timeline[],
  start: bigint | undefined,
  at: bigint,
  newestFirst = false,
): Generator<Row> {
  if (timelines.length === 1) {
    for (const event of range(timelines[0]!, start, at, newestFirst)) {
      yield event.row;
    }
    return;
  }
  const streams = timelines.map((t) => range(t, start, at, newestFirst));
  const heads = streams.map((s) => s.next());
  const direction = newestFirst ? -1 : 1;
  while (true) {
    let best = -1;
    for (let i = 0; i < heads.length; i++) {
      const head = heads[i]!;
      if (
        !head.done &&
        (best < 0 || direction * chronological(head.value, heads[best]!.value) < 0)
      ) {
        best = i;
      }
    }
    if (best < 0) return;
    yield heads[best]!.value.row;
    heads[best] = streams[best]!.next();
  }
}

function aggregateWindow(
  output: Output,
  timelines: Timeline[],
  start: bigint | undefined,
  at: bigint,
): Value {
  const { operation, inputColumn, k } = output.agg;
  // A bucket can first appear anywhere in the window. Only a global limit lets us stop early.
  if (!output.bucket && (operation === 'first_k' || operation === 'last_k')) {
    const values: Value[] = [];
    for (const row of rows(timelines, start, at, operation === 'last_k')) {
      const value = required(row, inputColumn!);
      if (value === null) {
        continue;
      }
      values.push(value);
      if (values.length === k) {
        break;
      }
    }
    return values.length ? values : null;
  }
  if (!inputColumn && !output.bucket) {
    let count = 0;
    for (const series of timelines) {
      const list = series.ordered();
      const lo = start === undefined ? 0 : bound(list, (e) => e.time >= start);
      const hi = bound(list, (e) => e.time >= at);
      count += series.index.count(lo, hi, series.delayed ? at : undefined);
    }
    return count || null;
  }
  const single = timelines.length === 1 ? timelines[0] : undefined;
  if (single) {
    const list = single.ordered();
    const lo = start === undefined ? 0 : bound(list, (e) => e.time >= start);
    const result = single.index.aggregate(
      output,
      lo,
      bound(list, (e) => e.time >= at),
      single.delayed ? at : undefined,
    );
    if (result !== undefined) {
      return result;
    }
  }
  return aggregate(output, rows(timelines, start, at));
}

export function evaluate(group: GroupPlan, histories: History[], keys: Row, time: bigint): Features;
export function evaluate(
  group: GroupPlan,
  histories: History[],
  keys: Row,
  time: bigint,
  requireVisible: true,
): Features | undefined;
export function evaluate(
  group: GroupPlan,
  histories: History[],
  keys: Row,
  time: bigint,
  requireVisible = false,
): Features | undefined {
  const key = keyFor(keys, group.spec.keys);
  const at = group.accuracy === 'snapshot' ? floorTime(time, DAY) : time;
  const timelines = key === null ? [] : histories.flatMap((h) => h.timeline(key, at) ?? []);
  if (group.spec.fields) {
    let best: Entry | undefined;
    for (const series of timelines) {
      const event = latest(series, at);
      if (event && (!best || chronological(event, best) > 0)) best = event;
    }
    if (requireVisible && !best) return undefined;
    const values = best
      ? project(best.row, group.spec.fields)
      : Object.fromEntries(group.spec.fields.map((name) => [name, null]));
    return group.projection.apply(values);
  }
  if (requireVisible) {
    const widest = group.widestWindow;
    const start =
      widest === undefined
        ? undefined
        : windowStart(at, widest, group.spec.windowMode === 'sliding');
    if (!timelines.some((t) => !range(t, start, at).next().done)) return undefined;
  }
  const features: Features = {};
  for (const output of group.outputs) {
    const start =
      output.width === undefined
        ? undefined
        : windowStart(at, output.width, group.spec.windowMode === 'sliding');
    features[output.name] = aggregateWindow(output, timelines, start, at);
  }
  return group.projection.apply(features);
}

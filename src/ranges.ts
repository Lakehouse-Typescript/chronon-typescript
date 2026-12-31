import { Reducer } from './aggregation.js';
import type { Output } from './plan.js';
import type { Aggregation, Row, Value } from './types.js';

interface TimedRow {
  row: Row;
  available: bigint;
}

const cacheable = new Set(['sum', 'count', 'average', 'variance', 'min', 'max', 'first', 'last']);

// Only cache complete, aligned blocks. An append cannot change their contents.
const block = 64;

class Blocks<T> {
  private readonly levels = new Map<number, Map<number, T>>();

  constructor(
    private readonly leaf: (from: number, to: number) => T,
    private readonly combine: (left: T, right: T) => T,
  ) {}

  get(start: number, size: number): T {
    let nodes = this.levels.get(size);
    if (!nodes) {
      nodes = new Map();
      this.levels.set(size, nodes);
    }
    const cached = nodes.get(start);
    if (cached !== undefined) {
      return cached;
    }
    const half = size / 2;
    const value =
      size === block
        ? this.leaf(start, start + size)
        : this.combine(this.get(start, half), this.get(start + half, half));
    nodes.set(start, value);
    return value;
  }
}

interface Bounds {
  earliest: bigint;
  latest: bigint;
}

function publicationTimes(entries: readonly TimedRow[]): Blocks<Bounds> {
  return new Blocks<Bounds>(
    (from, to) => {
      let earliest = entries[from]!.available;
      let latest = earliest;
      for (let i = from + 1; i < to; i++) {
        const time = entries[i]!.available;
        if (time < earliest) {
          earliest = time;
        }
        if (time > latest) {
          latest = time;
        }
      }
      return { earliest, latest };
    },
    (left, right) => ({
      earliest: left.earliest < right.earliest ? left.earliest : right.earliest,
      latest: left.latest > right.latest ? left.latest : right.latest,
    }),
  );
}

type Add = (acc: Reducer, row: Row) => boolean;

function summaries(entries: readonly TimedRow[], agg: Aggregation, add: Add) {
  return new Blocks<Reducer | null>(
    (from, to) => {
      const result = new Reducer(agg);
      for (let i = from; i < to; i++) {
        if (!add(result, entries[i]!.row)) {
          return null;
        }
      }
      return result;
    },
    (left, right) => {
      if (!left || !right) {
        return null;
      }
      const result = new Reducer(agg);
      result.merge(left);
      result.merge(right);
      return result;
    },
  );
}

/** Shared publication bounds and per-column aggregates over one event-time timeline. */
export class RangeIndex {
  private readonly cache = new Map<string, Blocks<Reducer | null>>();
  private times?: Blocks<Bounds>;

  constructor(private readonly entries: readonly TimedRow[]) {}

  clear(): void {
    this.cache.clear();
    this.times = undefined;
  }

  /** Event time has already selected [lo, hi). Only merge fully published blocks. */
  private visit(
    lo: number,
    hi: number,
    at: bigint | undefined,
    add: (row: Row) => boolean,
    merge: (start: number, size: number) => boolean,
  ): boolean {
    const scan = (from: number, to: number) => {
      for (let i = from; i < to; i++) {
        const entry = this.entries[i]!;
        if ((at === undefined || entry.available <= at) && !add(entry.row)) {
          return false;
        }
      }
      return true;
    };
    const visitBlock = (start: number, size: number): boolean => {
      if (at !== undefined) {
        this.times ??= publicationTimes(this.entries);
        const { earliest, latest } = this.times.get(start, size);
        if (earliest > at) {
          return true;
        }
        if (latest > at) {
          // A mixed block depends on the request time. Never cache its filtered result.
          if (size === block) {
            return scan(start, start + size);
          }
          const half = size / 2;
          return visitBlock(start, half) && visitBlock(start + half, half);
        }
      }
      return merge(start, size);
    };

    let start = Math.min(hi, Math.ceil(lo / block) * block);
    if (!scan(lo, start)) {
      return false;
    }
    while (start + block <= hi) {
      let size = block;
      while (start % (2 * size) === 0 && start + 2 * size <= hi) {
        size *= 2;
      }
      if (!visitBlock(start, size)) {
        return false;
      }
      start += size;
    }
    return scan(start, hi);
  }

  count(lo: number, hi: number, at?: bigint): number {
    if (at === undefined) {
      return hi - lo;
    }
    let count = 0;
    this.visit(
      lo,
      hi,
      at,
      () => {
        count++;
        return true;
      },
      (_, size) => {
        count += size;
        return true;
      },
    );
    return count;
  }

  aggregate(output: Output, lo: number, hi: number, at?: bigint): Value | undefined {
    const { agg, bucket } = output;
    const column = agg.inputColumn;
    if (!column || bucket || agg.elementWise || !cacheable.has(agg.operation)) {
      return undefined;
    }
    // Preserve the sequential rounding of delayed variance and floating-point sums.
    if (at !== undefined && agg.operation === 'variance') {
      return undefined;
    }
    const integerSum = at !== undefined && agg.operation === 'sum';
    const id = (integerSum ? 'integerSum' : agg.operation) + ':' + column;
    const add: Add = (acc, row) => {
      const value = row[column]!;
      if (
        value !== null &&
        typeof value === 'object' &&
        agg.operation !== 'first' &&
        agg.operation !== 'last'
      ) {
        return false;
      }
      if (integerSum && typeof value === 'number' && !Number.isSafeInteger(value)) {
        return false;
      }
      acc.add(value);
      return true;
    };
    const acc = new Reducer(agg);
    let blocks = this.cache.get(id);
    const valid = this.visit(
      lo,
      hi,
      at,
      (row) => add(acc, row),
      (start, size) => {
        if (!blocks) {
          blocks = summaries(this.entries, agg, add);
          this.cache.set(id, blocks);
        }
        const summary = blocks.get(start, size);
        if (!summary) {
          return false;
        }
        acc.merge(summary);
        return true;
      },
    );
    return valid ? acc.result() : undefined;
  }
}

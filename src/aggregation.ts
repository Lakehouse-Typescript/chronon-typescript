import { FrequentItemsSketch, HllSketch, KllDoublesSketch, Xoshiro128Random } from 'datasketches';
import { check } from './errors.js';
import type { Output } from './plan.js';
import type { Aggregation, Row, Scalar, Value } from './types.js';
import { compare, isRecord, required, scalar, stringify } from './values.js';

function numeric(value: Value): number {
  check(
    typeof value === 'number' || (typeof value === 'bigint' && Number.isSafeInteger(Number(value))),
    'INVALID_ROW',
    'Expected a numeric input within the safe number range',
  );
  return Number(value);
}

const numericOperations = new Set(['average', 'variance', 'skew', 'kurtosis', 'approx_percentile']);

/** Reject malformed source values before the batch advances any stream offsets. */
export function validateInput(agg: Aggregation, row: Row): void {
  for (const bucket of agg.buckets ?? []) {
    const key = required(row, bucket);
    check(
      key === null || (typeof key === 'string' && key !== '$bigint'),
      'INVALID_ROW',
      'Expected a string bucket key',
    );
  }
  if (!agg.inputColumn) return;
  const value = required(row, agg.inputColumn);
  const op = agg.operation;
  if (value === null || op === 'first' || op === 'last' || op === 'first_k' || op === 'last_k')
    return;
  if (agg.elementWise)
    check(
      Array.isArray(value) && !value.includes(null),
      'INVALID_ROW',
      'Expected a vector of non-null values',
    );
  function validate(v: Value): void {
    if (v === null) return;
    scalar(v);
    if (op === 'sum')
      check(typeof v !== 'string', 'INVALID_ROW', 'Expected a numeric or boolean sum input');
    if (numericOperations.has(op)) numeric(v);
    if (op === 'histogram' || op === 'approx_histogram_k')
      check(v !== '$bigint', 'INVALID_ROW', 'Reserved histogram key $bigint');
  }
  if (Array.isArray(value)) {
    for (const item of value) validate(item);
  } else if (isRecord(value)) {
    for (const item of Object.values(value)) validate(item as Value);
  } else validate(value);
}

function finite(value: number): number {
  check(Number.isFinite(value), 'INVALID_ROW', 'Numeric aggregate overflow');
  return value;
}

// Every finite double is an integer multiple of 2^-1074. Keep ordinary integer
// totals on the fast path, promoting to these units before losing any bits.
const double = new DataView(new ArrayBuffer(8));
const implicitBit = 1n << 52n;

function meanUnits(value: number | bigint): bigint {
  if (typeof value === 'bigint') return value;
  if (Number.isSafeInteger(value)) return BigInt(value) << 1074n;
  double.setFloat64(0, Math.abs(value));
  const bits = double.getBigUint64(0);
  const exponent = bits >> 52n;
  const fraction = bits & (implicitBit - 1n);
  const units = exponent === 0n ? fraction : (implicitBit + fraction) << (exponent - 1n);
  return value < 0 ? -units : units;
}

function addMeanTotals(left: number | bigint, right: number | bigint): number | bigint {
  if (typeof left === 'number' && typeof right === 'number' && Number.isSafeInteger(right)) {
    const sum = left + right;
    if (Number.isSafeInteger(sum)) return sum;
  }
  return meanUnits(left) + meanUnits(right);
}

function average(total: number | bigint, n: number): number {
  if (typeof total === 'number') return total / n;
  const magnitude = total < 0n ? -total : total;
  const count = BigInt(n);
  // Round the exact quotient to 53 significant bits, ties to even. A shift
  // of zero also covers subnormal results, down to a single 2^-1074 unit.
  const whole = magnitude / count;
  const shift = BigInt(Math.max(0, whole.toString(2).length - 53));
  const divisor = count << shift;
  let significand = whole >> shift;
  const twiceRemainder = (magnitude - significand * divisor) * 2n;
  if (twiceRemainder > divisor || (twiceRemainder === divisor && significand % 2n === 1n))
    significand++;
  const result = Number(significand) * 2 ** (Number(shift) - 1074);
  return total < 0n ? -result : result;
}

function ranked(entries: Iterable<[string, number]>, limit?: number): Value {
  const pairs = [...entries].sort(([a, x], [b, y]) => y - x || compare(a, b));
  return Object.fromEntries(pairs.slice(0, limit));
}

function putRanked(values: Value[], value: Scalar, k: number, descending: boolean): void {
  let low = 0,
    high = values.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    const order = compare(values[mid] as Scalar, value);
    if (descending ? order >= 0 : order <= 0) low = mid + 1;
    else high = mid;
  }
  if (low < k) {
    values.splice(low, 0, value);
    if (values.length > k) values.pop();
  }
}

/** One ordered stream of non-null values. Higher moments use the one-pass central moment recurrence. */
class Reducer {
  private readonly spec: Aggregation;
  private n = 0;
  private origin = 0;
  private offsetSum = 0;
  private m2 = 0;
  private m3 = 0;
  private m4 = 0;
  private total: number | bigint = 0;
  private correction = 0;
  private integerOnly = true;
  private single: Value = null;
  private readonly many: Value[] = [];
  private distinct?: Set<Scalar>;
  private histogram?: Map<string, number>;
  private hll?: HllSketch;
  private quantiles?: KllDoublesSketch;
  private frequent?: FrequentItemsSketch<string>;

  constructor(spec: Aggregation) {
    this.spec = spec;
  }

  add(value: Value): void {
    if (value === null) return;
    const { operation: op, k = 8 } = this.spec;
    this.n++;
    switch (op) {
      case 'count':
        return;
      case 'first':
        if (this.n === 1) this.single = value;
        return;
      case 'last':
        this.single = value;
        return;
      case 'first_k':
        if (this.n <= k) this.many.push(value);
        return;
      case 'last_k':
        this.many[(this.n - 1) % k] = value;
        return;
    }
    scalar(value);
    switch (op) {
      case 'min':
      case 'max':
        if (
          this.single === null ||
          compare(value, this.single as Scalar) === (op === 'min' ? -1 : 1)
        )
          this.single = value;
        break;
      case 'top_k':
      case 'bottom_k':
        putRanked(this.many, value, k, op === 'top_k');
        break;
      case 'sum':
        this.addTotal(value, typeof value === 'bigint' || Number.isSafeInteger(value));
        break;
      case 'average':
        this.total = addMeanTotals(this.total, numeric(value));
        break;
      case 'variance':
      case 'skew':
      case 'kurtosis': {
        const n = this.n;
        const x = numeric(value);
        if (n === 1) {
          this.origin = x;
          break;
        }
        // Center before updating the mean so changes smaller than one unit
        // of precision at the original magnitude still affect the moments.
        const offset = x - this.origin;
        const delta = offset - this.offsetSum / (n - 1);
        const d = delta / n;
        const term = delta * d * (n - 1);
        if (op === 'kurtosis')
          this.m4 += term * d * d * (n * n - 3 * n + 3) + 6 * d * d * this.m2 - 4 * d * this.m3;
        if (op !== 'variance') this.m3 += term * d * (n - 2) - 3 * d * this.m2;
        this.m2 += term;
        this.offsetSum += offset;
        break;
      }
      case 'unique_count':
      case 'bounded_unique_count':
        this.distinct ??= new Set();
        if (op === 'unique_count' || this.distinct.size < k) this.distinct.add(value);
        break;
      case 'approx_unique_count':
        this.hll ??= new HllSketch({ lgConfigK: k });
        this.hll.update(stringify([value]));
        break;
      case 'histogram':
      case 'approx_histogram_k': {
        const key = String(value);
        check(key !== '$bigint', 'INVALID_ROW', 'Reserved histogram key $bigint');
        if (op === 'histogram') {
          this.histogram ??= new Map();
          this.histogram.set(key, (this.histogram.get(key) ?? 0) + 1);
        } else {
          this.frequent ??= new FrequentItemsSketch({
            lgMaxMapSize: Math.max(3, Math.ceil(Math.log2(4 * k))),
          });
          this.frequent.update(key);
        }
        break;
      }
      case 'approx_percentile':
        this.quantiles ??= new KllDoublesSketch({
          k: this.spec.k ?? 128,
          random: new Xoshiro128Random(42),
        });
        this.quantiles.update(numeric(value));
        break;
    }
  }

  private addTotal(value: Scalar, integerOnly: boolean): void {
    if (typeof this.total === 'bigint' && typeof value === 'bigint') {
      this.total += value;
      return;
    }
    this.integerOnly &&= integerOnly;
    if (typeof this.total === 'bigint' || typeof value === 'bigint') {
      check(this.integerOnly, 'INVALID_ROW', 'Combine bigint sums with safe integers');
      // Preserve both parts of a numeric subtotal when a later row (or a
      // cached block) introduces a bigint, e.g. coalesce(amount, 0).
      this.total = BigInt(this.total) + BigInt(this.correction) + BigInt(value);
      this.correction = 0;
    } else {
      const x = typeof value === 'boolean' ? Number(value) : numeric(value);
      const next = finite(this.total + x);
      this.correction +=
        Math.abs(this.total) >= Math.abs(x) ? this.total - next + x : x - next + this.total;
      this.total = next;
    }
  }

  // Cached ranges are immutable. Only the result accumulator changes on merge.
  merge(right: Reducer): void {
    if (!right.n) return;
    const n = this.n + right.n;
    switch (this.spec.operation) {
      case 'sum':
        this.addTotal(right.total, right.integerOnly);
        if (right.correction) this.addTotal(right.correction, right.integerOnly);
        break;
      case 'average':
        this.total = addMeanTotals(this.total, right.total);
        break;
      case 'variance': {
        if (!this.n) {
          this.origin = right.origin;
          this.offsetSum = right.offsetSum;
          this.m2 = right.m2;
          break;
        }
        const shift = right.origin - this.origin;
        const delta = shift + (right.offsetSum / right.n - this.offsetSum / this.n);
        this.m2 += right.m2 + delta * (delta * (this.n * (right.n / n)));
        this.offsetSum += right.offsetSum + shift * right.n;
        break;
      }
      case 'min':
      case 'max':
        if (
          !this.n ||
          compare(right.single as Scalar, this.single as Scalar) ===
            (this.spec.operation === 'min' ? -1 : 1)
        )
          this.single = right.single;
        break;
      case 'first':
        if (!this.n) this.single = right.single;
        break;
      case 'last':
        this.single = right.single;
        break;
      case 'count':
        break;
      default:
        throw new Error('Unsupported range summary');
    }
    this.n = n;
  }

  result(): Value {
    if (this.n === 0) return null;
    switch (this.spec.operation) {
      case 'count':
        return this.n;
      case 'sum':
        return typeof this.total === 'number' ? finite(this.total + this.correction) : this.total;
      case 'min':
      case 'max':
      case 'last':
      case 'first':
        return this.single;
      case 'first_k':
      case 'top_k':
      case 'bottom_k':
        return this.many;
      case 'last_k':
        return this.many.map((_, i) => this.many[(this.n - 1 - i) % this.many.length]!);
      case 'average':
        return average(this.total, this.n);
      case 'variance':
        return finite(this.m2 / this.n);
      case 'skew':
        return this.n < 3 || this.m2 === 0
          ? null
          : finite((Math.sqrt(this.n) * this.m3) / this.m2 ** 1.5);
      case 'kurtosis':
        return this.n < 4 || this.m2 === 0
          ? null
          : finite((this.n * this.m4) / (this.m2 * this.m2) - 3);
      case 'unique_count':
      case 'bounded_unique_count':
        return this.distinct!.size;
      case 'approx_unique_count':
        return Math.round(this.hll!.getEstimate());
      case 'histogram':
        return ranked(this.histogram!, this.spec.k);
      case 'approx_histogram_k':
        return ranked(
          [...this.frequent!].map((r) => [r.item, r.estimate]),
          this.spec.k ?? 8,
        );
      case 'approx_percentile':
        return (this.spec.percentiles ?? [0.5]).map((p) => this.quantiles!.getQuantile(p));
    }
  }
}

class Container {
  private shape?: 'map' | 'scalar' | 'list';
  private readonly spec: Aggregation;
  private readonly simple: Reducer;
  private readonly byKey = new Map<string, Reducer>();
  private elements?: Reducer[];

  constructor(spec: Aggregation) {
    this.spec = spec;
    this.simple = new Reducer(spec);
  }

  add(value: Value): void {
    if (value === null) return;
    if (['first', 'last', 'first_k', 'last_k'].includes(this.spec.operation)) {
      this.simple.add(value);
      return;
    }
    const shape = Array.isArray(value) ? 'list' : isRecord(value) ? 'map' : 'scalar';
    this.shape ??= shape;
    check(this.shape === shape, 'INVALID_ROW', 'Mixed aggregate input shapes');
    if (this.spec.elementWise) {
      check(Array.isArray(value), 'INVALID_ROW', 'Expected a vector');
      this.elements ??= value.map(() => new Reducer(this.spec));
      check(
        this.elements.length === value.length && !value.includes(null),
        'INVALID_ROW',
        'Vectors require equal widths and non-null elements',
      );
      this.elements.forEach((reducer, i) => reducer.add(value[i]!));
    } else if (Array.isArray(value)) {
      for (const item of value) this.simple.add(item);
    } else if (isRecord(value)) {
      for (const [key, item] of Object.entries(value)) {
        const reducer = this.byKey.get(key) ?? new Reducer(this.spec);
        reducer.add(item as Value);
        this.byKey.set(key, reducer);
      }
    } else this.simple.add(value);
  }

  result(): Value {
    if (this.elements) return this.elements.map((element) => element.result());
    if (this.shape === 'map')
      return Object.fromEntries([...this.byKey].map(([k, v]) => [k, v.result()]));
    return this.simple.result();
  }
}

export function aggregate(output: Output, rows: Iterable<Row>): Value {
  const { agg, bucket } = output;
  const groups = new Map<string, Container>();
  const simple = new Container(agg);
  for (const row of rows) {
    const value = agg.inputColumn ? required(row, agg.inputColumn) : 1;
    if (value === null) continue;
    if (bucket === undefined) simple.add(value);
    else {
      const key = required(row, bucket);
      if (key === null) continue;
      check(
        typeof key === 'string' && key !== '$bigint',
        'INVALID_ROW',
        'Bucket keys must be strings distinct from $bigint',
      );
      const container = groups.get(key) ?? new Container(agg);
      container.add(value);
      groups.set(key, container);
    }
  }
  if (!bucket) return simple.result();
  return groups.size
    ? Object.fromEntries([...groups].map(([key, value]) => [key, value.result()]))
    : null;
}

const cacheable = new Set(['sum', 'count', 'average', 'variance', 'min', 'max', 'first', 'last']);
const block = 64;

/** Lazily aggregate aligned power-of-two ranges. Appends retain every complete range. */
export class RangeIndex {
  private readonly summaries = new Map<string, Map<number, Map<number, Reducer | null>>>();

  clear(): void {
    this.summaries.clear();
  }

  aggregate(
    output: Output,
    entries: readonly { row: Row }[],
    lo: number,
    hi: number,
  ): Value | undefined {
    const { agg, bucket } = output;
    const column = agg.inputColumn;
    if (!column || bucket || agg.elementWise || !cacheable.has(agg.operation)) return undefined;
    const id = agg.operation + ':' + column;
    const levels = this.summaries.get(id) ?? new Map<number, Map<number, Reducer | null>>();
    this.summaries.set(id, levels);

    const feed = (acc: Reducer, from: number, to: number): boolean => {
      for (let i = from; i < to; i++) {
        const value = entries[i]!.row[column]!;
        if (
          value !== null &&
          typeof value === 'object' &&
          agg.operation !== 'first' &&
          agg.operation !== 'last'
        )
          return false;
        acc.add(value);
      }
      return true;
    };
    const get = (start: number, length: number): Reducer | null => {
      const nodes = levels.get(length) ?? new Map<number, Reducer | null>();
      levels.set(length, nodes);
      const cached = nodes.get(start);
      if (cached !== undefined) return cached;
      const result = new Reducer(agg);
      let valid = true;
      if (length === block) valid = feed(result, start, start + length);
      else {
        const half = length / 2;
        const left = get(start, half),
          right = get(start + half, half);
        if (left && right) {
          result.merge(left);
          result.merge(right);
        } else valid = false;
      }
      nodes.set(start, valid ? result : null);
      return valid ? result : null;
    };
    const acc = new Reducer(agg);
    const aligned = Math.min(hi, Math.ceil(lo / block) * block);
    if (!feed(acc, lo, aligned)) return undefined;
    let start = aligned;
    while (start + block <= hi) {
      let size = block;
      while (start % (2 * size) === 0 && start + 2 * size <= hi) size *= 2;
      const summary = get(start, size);
      if (!summary) return undefined;
      acc.merge(summary);
      start += size;
    }
    if (!feed(acc, start, hi)) return undefined;
    return acc.result();
  }
}

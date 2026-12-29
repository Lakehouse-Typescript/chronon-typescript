import { check } from './errors.js';
import type { Row, Value } from './types.js';
import { canonical, isRecord, keyFor, project, validateRow } from './values.js';

export type ConsistencyStatus =
  'match' | 'within_tolerance' | 'mismatch' | 'missing_online' | 'missing_offline';

export interface ConsistencyOptions {
  /** Unique observation ID, or entity keys plus request timestamp. */
  keys: readonly string[];
  features?: readonly string[];
  absoluteTolerance?: number;
  relativeTolerance?: number;
  /** Per-column absolute tolerance. Decimal strings opt in through this map. */
  tolerances?: Readonly<Record<string, number>>;
}
export interface ConsistencyResult {
  keys: Row;
  status: ConsistencyStatus;
  differences: { column: string; offline?: Value; online?: Value; tolerated: boolean }[];
}

function index(rows: readonly Row[], keys: readonly string[]) {
  const result = new Map<string, Row>();
  for (const row of rows) {
    validateRow(row);
    const key = keyFor(row, keys);
    check(
      key !== null && !result.has(key),
      'CONFLICT',
      'Consistency keys must be unique and non-null',
    );
    result.set(key, row);
  }
  return result;
}

// Numeric tolerances can print in exponent notation. Compare their decimal
// spelling and the original feature strings in the same integer units.
function decimalParts(text: string) {
  const [mantissa, exponent = '0'] = text.split('e');
  const [whole, fraction = ''] = mantissa!.split('.');
  return { coefficient: BigInt(whole! + fraction), scale: fraction.length - Number(exponent) };
}

function withinDecimal(a: string, b: string, abs: number): boolean {
  const left = decimalParts(a);
  const right = decimalParts(b);
  const limit = decimalParts(String(abs));
  const scale = Math.max(left.scale, right.scale, limit.scale);
  const units = (part: typeof left) => part.coefficient * 10n ** BigInt(scale - part.scale);
  const difference = units(left) - units(right);
  return (difference < 0n ? -difference : difference) <= units(limit);
}

function close(a: Value, b: Value, abs: number, rel: number, decimal: boolean): boolean {
  if (a === b) return true;
  if (typeof a === 'number' && typeof b === 'number') {
    const difference = Math.abs(a - b);
    if (difference <= abs) return true;
    const scale = Math.max(Math.abs(a), Math.abs(b));
    // Normalize first when subtraction overflows for opposite signs.
    return (
      (Number.isFinite(difference) ? difference / scale : Math.abs(a / scale - b / scale)) <= rel
    );
  }
  if (
    decimal &&
    typeof a === 'string' &&
    typeof b === 'string' &&
    /^-?\d+(\.\d+)?$/.test(a) &&
    /^-?\d+(\.\d+)?$/.test(b)
  )
    return withinDecimal(a, b, abs);
  if (Array.isArray(a) && Array.isArray(b))
    return a.length === b.length && a.every((v, i) => close(v, b[i], abs, rel, decimal));
  if (isRecord(a) && isRecord(b))
    return (
      Object.keys(a).length === Object.keys(b).length &&
      Object.keys(a).every(
        (k) => Object.hasOwn(b, k) && close(a[k] as Value, b[k] as Value, abs, rel, decimal),
      )
    );
  return false;
}

export function compareFeatures(
  offline: readonly Row[],
  online: readonly Row[],
  options: ConsistencyOptions,
) {
  const { keys, features, absoluteTolerance = 0, relativeTolerance = 0, tolerances = {} } = options;
  check(
    keys.length > 0 && new Set(keys).size === keys.length,
    'INVALID_REQUEST',
    'Specify distinct observation keys',
  );
  for (const tolerance of [absoluteTolerance, relativeTolerance, ...Object.values(tolerances)])
    check(
      Number.isFinite(tolerance) && tolerance >= 0,
      'INVALID_REQUEST',
      'Tolerances must be nonnegative and finite',
    );
  const left = index(offline, keys),
    right = index(online, keys);
  const totals: Record<ConsistencyStatus, number> = {
    match: 0,
    within_tolerance: 0,
    mismatch: 0,
    missing_online: 0,
    missing_offline: 0,
  };
  const results: ConsistencyResult[] = [];
  for (const id of new Set([...left.keys(), ...right.keys()])) {
    const a = left.get(id),
      b = right.get(id);
    const differences: ConsistencyResult['differences'] = [];
    let status: ConsistencyStatus = !a ? 'missing_offline' : !b ? 'missing_online' : 'match';
    if (a && b) {
      const columns =
        features ??
        [...new Set([...Object.keys(a), ...Object.keys(b)])].filter((k) => !keys.includes(k));
      for (const column of columns) {
        const av = Object.hasOwn(a, column) ? a[column] : undefined;
        const bv = Object.hasOwn(b, column) ? b[column] : undefined;
        if (av !== undefined && bv !== undefined && canonical(av) === canonical(bv)) continue;
        const explicit = Object.hasOwn(tolerances, column);
        const tolerated =
          av !== undefined &&
          bv !== undefined &&
          close(
            av,
            bv,
            explicit ? tolerances[column]! : absoluteTolerance,
            relativeTolerance,
            explicit,
          );
        differences.push({ column, offline: av, online: bv, tolerated });
        if (!tolerated) status = 'mismatch';
        else if (status === 'match') status = 'within_tolerance';
      }
    }
    totals[status]++;
    results.push({ keys: project((a ?? b)!, keys), status, differences });
  }
  return structuredClone({ totals, results });
}

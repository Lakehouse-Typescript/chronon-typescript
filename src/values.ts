import { createHash } from 'node:crypto';
import { isProxy } from 'node:util/types';
import { check, ChrononError } from './errors.js';
import type { Row, Value, Timestamp, Window, Scalar } from './types.js';

export const SECOND = 1_000_000n;
export const MINUTE = 60n * SECOND;
export const HOUR = 60n * MINUTE;
export const DAY = 24n * HOUR;
const units = { s: SECOND, m: MINUTE, h: HOUR, d: DAY };

export function floorTime(time: bigint, size: bigint): bigint {
  return time - (((time % size) + size) % size);
}

/** Convert a UTC date, zoned ISO instant, epoch milliseconds or epoch microseconds. */
export function micros(value: Timestamp): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    check(
      Number.isSafeInteger(value),
      'INVALID_TIME',
      'Use integer milliseconds or bigint microseconds',
    );
    return BigInt(value) * 1000n;
  }
  check(typeof value === 'string', 'INVALID_TIME', 'Expected a timestamp');
  const match =
    /^(\d{4}-\d\d-\d\d)(?:T([01]\d|2[0-3]):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d))?$/.exec(
      value,
    );
  const date = match?.[1];
  check(
    date &&
      Number.isFinite(Date.parse(value)) &&
      new Date(date).toISOString().slice(0, 10) === date,
    'INVALID_TIME',
    `Expected a UTC date or zoned ISO timestamp, received ${value}`,
  );
  return BigInt(Date.parse(value)) * 1000n + BigInt((match[5] ?? '').padEnd(6, '0').slice(3));
}

export function duration(window: Window): bigint {
  const match = /^([1-9]\d*)([smhd])$/.exec(window);
  check(
    match && Number.isSafeInteger(Number(match[1])),
    'INVALID_CONFIG',
    `Invalid window ${window}`,
  );
  return BigInt(match[1]!) * units[match[2] as keyof typeof units];
}

export function windowStart(at: bigint, width: bigint, sliding: boolean): bigint {
  if (sliding || width < HOUR) return at - width;
  const hop = width >= 12n * DAY ? DAY : width >= 12n * HOUR ? HOUR : 5n * MINUTE;
  return floorTime(at - width, hop);
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    !Array.isArray(value) &&
    (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)
  );
}

export function validateRow(row: unknown): asserts row is Row {
  check(isRecord(row), 'INVALID_ROW', 'Expected a row object');
  validateValue(row, 0);
}

/** Flat scalar rows need only a shallow copy. Preserve shared references within nested rows. */
export function snapshotRow(input: unknown): Row {
  validateRow(input);
  if (isProxy(input) || Object.getOwnPropertySymbols(input).length) return structuredClone(input);
  const row = { ...input };
  for (const value of Object.values(row)) {
    if (value !== null && !['number', 'boolean', 'string', 'bigint'].includes(typeof value))
      return structuredClone(row);
  }
  return row;
}

function validateValue(value: unknown, depth: number): void {
  check(depth <= 64, 'INVALID_ROW', 'Row nesting exceeds 64 levels');
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    typeof value === 'bigint'
  )
    return;
  if (typeof value === 'number') {
    check(Number.isFinite(value), 'INVALID_ROW', 'Numbers must be finite');
    return;
  }
  if (Array.isArray(value)) {
    for (const element of value) validateValue(element, depth + 1);
    return;
  }
  check(
    isRecord(value) && !Object.hasOwn(value, '$bigint'),
    'INVALID_ROW',
    'Use plain objects and reserve $bigint for integer encoding',
  );
  for (const item of Object.values(value)) validateValue(item, depth + 1);
}

export function read(row: Row, column: string): Value {
  return Object.hasOwn(row, column) ? row[column]! : null;
}

export function required(row: Row, column: string): Value {
  check(Object.hasOwn(row, column), 'INVALID_ROW', `Missing column ${column}`);
  return row[column]!;
}

export function timeAt(row: Row, column: string): bigint {
  const value = required(row, column);
  check(
    typeof value === 'number' || typeof value === 'string' || typeof value === 'bigint',
    'INVALID_TIME',
    `Invalid time in ${column}`,
  );
  return micros(value);
}

export function scalar(value: Value): asserts value is Scalar {
  check(value !== null && typeof value !== 'object', 'INVALID_ROW', 'Expected a scalar value');
}

export function compare(a: Scalar, b: Scalar): number {
  check(
    typeof a === typeof b ||
      (typeof a === 'bigint' && typeof b === 'number') ||
      (typeof a === 'number' && typeof b === 'bigint'),
    'INVALID_ROW',
    'Incompatible values for comparison',
  );
  return a < b ? -1 : a > b ? 1 : 0;
}

export function keyFor(row: Row, columns: readonly string[]): string | null {
  const parts: Scalar[] = [];
  let hasBigint = false;
  for (const name of columns) {
    const value = required(row, name);
    if (value === null) return null;
    scalar(value);
    check(
      typeof value !== 'number' || !Number.isInteger(value) || Number.isSafeInteger(value),
      'INVALID_ROW',
      'Use bigint or string for large integer keys',
    );
    if (typeof value === 'bigint') hasBigint = true;
    parts.push(value);
  }
  return hasBigint ? stringify(parts) : JSON.stringify(parts);
}

export function project(row: Row, names: readonly string[]): Record<string, Value> {
  return Object.fromEntries(names.map((name) => [name, required(row, name)]));
}

export function stringify(value: unknown, space?: number): string {
  return JSON.stringify(
    value,
    (_name, item: unknown) => (typeof item === 'bigint' ? { $bigint: String(item) } : item),
    space,
  );
}

export function parse(text: string): unknown {
  try {
    // An escaped key can also spell "$bigint". Only skip the reviver when both forms are absent.
    if (typeof text === 'string' && !text.includes('$bigint') && !text.includes('\\u'))
      return JSON.parse(text);
    return JSON.parse(text, (_name, item: unknown) => {
      if (isRecord(item) && Object.hasOwn(item, '$bigint')) {
        check(
          Object.keys(item).length === 1 &&
            typeof item.$bigint === 'string' &&
            /^-?\d+$/.test(item.$bigint),
          'INVALID_ROW',
          'Invalid $bigint encoding',
        );
        return BigInt(item.$bigint);
      }
      return item;
    });
  } catch (error) {
    if (error instanceof ChrononError) throw error;
    throw new ChrononError('INVALID_ROW', 'Expected valid JSON', { cause: error });
  }
}

export function canonical(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === 'bigint') return { $bigint: String(item) };
    return isRecord(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((k) => [k, item[k]]),
        )
      : item;
  });
}

export function fingerprint(value: unknown): string {
  return createHash('sha256').update(canonical(value)).digest('hex');
}

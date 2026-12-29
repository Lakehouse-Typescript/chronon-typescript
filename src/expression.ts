import { check, ChrononError } from './errors.js';
import type { Row, Value } from './types.js';
import { compare, isRecord, micros, floorTime, SECOND, read, required, scalar } from './values.js';

export type Expression = (row: Row) => Value;
type Token = { text: string; offset: number };
const precedence = new Map(
  Object.entries({
    or: 1,
    and: 2,
    '=': 3,
    '==': 3,
    '!=': 3,
    '<>': 3,
    '<': 3,
    '>': 3,
    '<=': 3,
    '>=': 3,
    is: 3,
    '+': 4,
    '-': 4,
    '*': 5,
    '/': 5,
    '%': 5,
  }),
);

function lex(source: string): Token[] {
  const token =
    /\s+|'(?:''|[^'])*'|`(?:``|[^`])+`|(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?|[a-zA-Z_]\w*|!=|<>|==|<=|>=|[(),+*/%=<>\[\].-]/gy;
  const tokens: Token[] = [];
  let offset = 0;
  while (offset < source.length) {
    const match = token.exec(source);
    check(match, 'INVALID_EXPRESSION', `Unexpected character at offset ${offset}`);
    if (match[0].trim()) tokens.push({ text: match[0], offset });
    offset = token.lastIndex;
    check(tokens.length <= 512, 'INVALID_EXPRESSION', 'Expression exceeds 512 tokens');
  }
  tokens.push({ text: '', offset });
  return tokens;
}

function number(value: Value): number {
  check(
    typeof value === 'number' || (typeof value === 'bigint' && Number.isSafeInteger(Number(value))),
    'INVALID_ROW',
    'Expected a numeric expression input within the safe number range',
  );
  return Number(value);
}

function finite(value: number): number | null {
  return Number.isFinite(value) ? value : null;
}

function numeric(value: Value): value is number | bigint {
  return typeof value === 'number' || typeof value === 'bigint';
}

function arithmetic(op: string, a: Value, b: Value): Value {
  check(numeric(a) && numeric(b), 'INVALID_ROW', 'Expected numeric operands');
  if ((op === '/' || op === '%') && (b === 0 || b === 0n)) return null;
  // A plain integer literal is usually a number. Promote it before combining it with a bigint.
  if (
    (typeof a === 'bigint' || typeof b === 'bigint') &&
    (typeof a === 'bigint' || Number.isSafeInteger(a)) &&
    (typeof b === 'bigint' || Number.isSafeInteger(b))
  ) {
    switch (op) {
      case '+':
        return BigInt(a) + BigInt(b);
      case '-':
        return BigInt(a) - BigInt(b);
      case '*':
        return BigInt(a) * BigInt(b);
      case '%':
        return BigInt(a) % BigInt(b);
    }
  }
  const x = number(a),
    y = number(b);
  switch (op) {
    case '+':
      return finite(x + y);
    case '-':
      return finite(x - y);
    case '*':
      return finite(x * y);
    case '/':
      return finite(x / y);
    case '%':
      return finite(x % y);
    default:
      throw new ChrononError('INVALID_EXPRESSION', `Unknown operator ${op}`);
  }
}

function truth(value: Value): boolean | null {
  check(
    value === null || typeof value === 'boolean',
    'INVALID_ROW',
    'Expected a boolean condition',
  );
  return value;
}

function binary(op: string, left: Expression, right: Expression): Expression {
  return (row) => {
    const a = left(row);
    if (op === 'and' || op === 'or') {
      const decisive = op === 'or';
      if (truth(a) === decisive) return decisive;
      const b = truth(right(row));
      if (b === decisive) return decisive;
      return a === null || b === null ? null : !decisive;
    }
    const b = right(row);
    if (a === null || b === null) return null;
    scalar(a);
    scalar(b);
    switch (op) {
      case '=':
      case '==':
        return compare(a, b) === 0;
      case '!=':
      case '<>':
        return compare(a, b) !== 0;
      case '>':
        return compare(a, b) > 0;
      case '<':
        return compare(a, b) < 0;
      case '>=':
        return compare(a, b) >= 0;
      case '<=':
        return compare(a, b) <= 0;
      default:
        return arithmetic(op, a, b);
    }
  };
}

function cast(value: Value, type: string): Value {
  if (value === null) return null;
  scalar(value);
  if (type === 'string') return String(value);
  if (type === 'boolean')
    return value === true || value === 1 || value === 1n || value === 'true'
      ? true
      : value === false || value === 0 || value === 0n || value === 'false'
        ? false
        : null;
  if (typeof value === 'string' && !value.trim()) return null;
  if (type === 'bigint') {
    if (typeof value === 'number' && !Number.isSafeInteger(value)) return null;
    try {
      return BigInt(value);
    } catch {
      return null;
    }
  }
  const n = Number(value);
  if (type !== 'int') return finite(n);
  const integer = Math.trunc(n);
  return Number.isSafeInteger(integer) ? integer : null;
}

function call(name: string, args: Expression[]): Expression {
  const arity = (min: number, max = min) =>
    check(
      args.length >= min && args.length <= max,
      'INVALID_EXPRESSION',
      `Invalid argument count for ${name}`,
    );
  const a = args[0]!,
    b = args[1]!;
  switch (name) {
    case 'if':
      arity(3);
      return (row) => (truth(a(row)) ? b(row) : args[2]!(row));
    case 'coalesce':
      arity(1, Infinity);
      return (row) => {
        for (const arg of args) {
          const v = arg(row);
          if (v !== null) return v;
        }
        return null;
      };
    case 'nullif':
      arity(2);
      return (row) => {
        const v = a(row),
          other = b(row);
        return v === other || (numeric(v) && numeric(other) && compare(v, other) === 0) ? null : v;
      };
    case 'concat':
      arity(1, Infinity);
      return (row) => {
        const values = args.map((arg) => arg(row));
        return values.includes(null) ? null : values.join('');
      };
    case 'abs':
    case 'sqrt':
    case 'log':
    case 'exp':
    case 'round':
    case 'floor':
    case 'ceil':
    case 'lower':
    case 'upper':
    case 'length':
      arity(1);
      return (row) => {
        const v = a(row);
        if (v === null) return null;
        if (name === 'length') {
          check(
            typeof v === 'string' || Array.isArray(v),
            'INVALID_ROW',
            'length expects a string or array',
          );
          return v.length;
        }
        if (name === 'lower' || name === 'upper') {
          check(typeof v === 'string', 'INVALID_ROW', `${name} expects a string`);
          return name === 'lower' ? v.toLowerCase() : v.toUpperCase();
        }
        if (typeof v === 'bigint') {
          if (name === 'abs') return v < 0n ? -v : v;
          if (name === 'round' || name === 'floor' || name === 'ceil') return v;
        }
        return finite(Math[name](number(v)));
      };
    case 'unix_timestamp':
      arity(1);
      return (row) => {
        const value = a(row);
        if (value === null) return null;
        check(
          typeof value === 'string',
          'INVALID_TIME',
          'unix_timestamp expects a date or timestamp string',
        );
        const timestamp = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$/.test(value)
          ? value.replace(' ', 'T') + 'Z'
          : value;
        return Number(floorTime(micros(timestamp), SECOND) / SECOND);
      };
    case 'pow':
      arity(2);
      return (row) => {
        const x = a(row),
          y = b(row);
        return x === null || y === null ? null : finite(number(x) ** number(y));
      };
    case 'greatest':
    case 'least':
      arity(1, Infinity);
      return (row) => {
        let best: number | bigint | null = null;
        let hasBigint = false,
          integral = true;
        for (const arg of args) {
          const value = arg(row);
          if (value === null) continue;
          check(numeric(value), 'INVALID_ROW', 'Expected a numeric argument for ' + name);
          if (typeof value === 'bigint') hasBigint = true;
          else if (!Number.isSafeInteger(value)) integral = false;
          if (best === null || compare(value, best) === (name === 'greatest' ? 1 : -1))
            best = value;
        }
        // A capped integer must keep the same type on both sides of the cap.
        return hasBigint && integral ? BigInt(best!) : best;
      };
    default:
      throw new ChrononError('INVALID_EXPRESSION', `Unknown function ${name}`);
  }
}

/** Parse a bounded SQL expression into a row evaluator. */
export function compileExpression(source: string, allowed?: ReadonlySet<string>): Expression {
  check(
    typeof source === 'string' && source.length <= 16_384,
    'INVALID_EXPRESSION',
    'Expected a SQL expression up to 16384 characters',
  );
  const tokens = lex(source);
  let cursor = 0;
  const peek = () => tokens[cursor]!.text.toLowerCase();
  const take = () => {
    const token = tokens[cursor]!;
    check(token.text, 'INVALID_EXPRESSION', `Incomplete expression: ${source}`);
    cursor++;
    return token.text;
  };
  const accept = (expected: string) => {
    if (peek() !== expected) return false;
    cursor++;
    return true;
  };
  const expect = (expected: string) =>
    check(
      accept(expected),
      'INVALID_EXPRESSION',
      `Expected ${expected} at offset ${tokens[cursor]!.offset}`,
    );

  function atom(): Expression {
    if (accept('(')) {
      const expr = parse();
      expect(')');
      return expr;
    }
    if (accept('null')) return () => null;
    if (accept('true')) return () => true;
    if (accept('false')) return () => false;
    if (accept('not')) {
      const expr = parse(3);
      return (row) => {
        const v = truth(expr(row));
        return v === null ? null : !v;
      };
    }
    if (accept('-')) {
      const expr = parse(6);
      return (row) => {
        const v = expr(row);
        return v === null ? null : typeof v === 'bigint' ? -v : -number(v);
      };
    }
    if (accept('case')) {
      const branches: [Expression, Expression][] = [];
      do {
        expect('when');
        const condition = parse();
        expect('then');
        branches.push([condition, parse()]);
      } while (peek() === 'when');
      const fallback = accept('else') ? parse() : () => null;
      expect('end');
      return (row) => {
        for (const [when, then] of branches) if (truth(when(row))) return then(row);
        return fallback(row);
      };
    }
    const token = take();
    if (token.startsWith("'")) {
      const value = token.slice(1, -1).replaceAll("''", "'");
      return () => value;
    }
    if (/^[\d.]/.test(token)) {
      const value = Number(token);
      if (!Number.isSafeInteger(value) && /^\d+$/.test(token)) {
        const exact = BigInt(token);
        return () => exact;
      }
      check(Number.isFinite(value), 'INVALID_EXPRESSION', `Invalid number ${token}`);
      return () => value;
    }
    check(/^[a-zA-Z_`]/.test(token), 'INVALID_EXPRESSION', `Unexpected token ${token}`);
    if (accept('(')) {
      const name = token.toLowerCase();
      if (name === 'cast') {
        const input = parse();
        expect('as');
        const type = take().toLowerCase();
        expect(')');
        check(
          ['int', 'bigint', 'double', 'float', 'string', 'boolean'].includes(type),
          'INVALID_EXPRESSION',
          `Unsupported cast type ${type}`,
        );
        return (row) => cast(input(row), type);
      }
      const args: Expression[] = [];
      if (!accept(')')) {
        do {
          args.push(parse());
        } while (accept(','));
        expect(')');
      }
      return call(name, args);
    }
    const name = token.startsWith('`') ? token.slice(1, -1).replaceAll('``', '`') : token;
    check(!allowed || allowed.has(name), 'INVALID_EXPRESSION', `Unknown column ${name}`);
    return (row) => required(row, name);
  }
  function parse(min = 1): Expression {
    let expr = atom();
    while (peek() === '[' || peek() === '.') {
      const object = expr;
      let key: Expression;
      if (accept('.')) {
        const name = take();
        key = () => name;
      } else {
        expect('[');
        key = parse();
        expect(']');
      }
      expr = (row) => {
        const obj = object(row),
          index = key(row);
        if (obj === null || index === null) return null;
        if (
          Array.isArray(obj) &&
          (typeof index === 'bigint' || (typeof index === 'number' && Number.isInteger(index))) &&
          index >= 0
        )
          return index < obj.length ? (obj[Number(index)] ?? null) : null;
        check(
          isRecord(obj) && typeof index === 'string',
          'INVALID_ROW',
          'Expected a map and string key or array and index',
        );
        return read(obj as Row, index);
      };
    }
    while ((precedence.get(peek()) ?? 0) >= min) {
      const op = take().toLowerCase();
      if (op === 'is') {
        const negate = accept('not');
        expect('null');
        const operand = expr;
        expr = (row) => (operand(row) === null) !== negate;
      } else expr = binary(op, expr, parse(precedence.get(op)! + 1));
    }
    return expr;
  }
  const result = parse();
  check(
    !peek(),
    'INVALID_EXPRESSION',
    `Unexpected token ${peek()} at offset ${tokens[cursor]!.offset}`,
  );
  return result;
}

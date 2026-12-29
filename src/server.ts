import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { check, ChrononError, messageOf } from './errors.js';
import type { FeatureStore } from './store.js';
import type { ExternalProviders, Row, Timestamp } from './types.js';
import {
  canonical,
  isRecord,
  micros,
  parse,
  snapshotRow,
  stringify,
  validateRow,
} from './values.js';

export type FeatureResponse =
  | { status: 'Success'; entityKeys: Row; features: Row }
  | { status: 'Failure'; entityKeys: Row; error: string };
export interface ServerOptions {
  providers?: ExternalProviders;
  maxBytes?: number;
  maxBatch?: number;
  now?: () => Timestamp;
  onError?: (error: unknown) => void;
  onFetch?: (event: {
    kind: 'join' | 'groupby';
    name: string;
    at: bigint;
    results: FeatureResponse[];
  }) => void | Promise<void>;
}

export function parseTime(input: string): bigint {
  if (/^-?\d+us$/.test(input)) return BigInt(input.slice(0, -2));
  return micros(/^-?\d+$/.test(input) ? Number(input) : input);
}

function send(response: ServerResponse, status: number, data: unknown): void {
  const body = stringify(data);
  response.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
  });
  response.end(body);
}

async function body(request: IncomingMessage, maxBytes: number) {
  let bytes = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    bytes += chunk.length;
    if (bytes > maxBytes) {
      request.resume();
      return undefined;
    }
    chunks.push(chunk);
  }
  return parse(Buffer.concat(chunks).toString('utf8'));
}

/** Bulk read service. The caller owns the listener and its lifetime. */
export function createFeatureServer(
  store: Pick<FeatureStore, 'reader' | 'onlineReader' | 'describe' | 'stats'>,
  options: ServerOptions = {},
) {
  const { maxBytes = 1_048_576, maxBatch = 1000, now = Date.now } = options;
  check(
    Number.isSafeInteger(maxBytes) &&
      maxBytes > 0 &&
      Number.isSafeInteger(maxBatch) &&
      maxBatch > 0,
    'INVALID_CONFIG',
    'Expected positive request limits',
  );
  const metrics = { requests: 0, success: 0, failure: 0 };
  const report = (error: unknown) => {
    try {
      options.onError?.(error);
    } catch {
      /* Keep observation independent of requests. */
    }
  };
  return createServer(
    { requestTimeout: 30_000, headersTimeout: 15_000 },
    async (request, response) => {
      try {
        const url = new URL(request.url ?? '/', 'http://localhost');
        if (request.method === 'GET') {
          if (url.pathname === '/ping') {
            response.writeHead(200, { 'content-type': 'text/plain' });
            response.end('pong');
            return;
          }
          if (url.pathname === '/config') return send(response, 200, store.describe());
          if (url.pathname === '/metrics')
            return send(response, 200, { ...metrics, ...store.stats(now()) });
        }
        const route = /^\/v1\/features\/(groupby|join)\/([^/]+)$/.exec(url.pathname);
        if (!route) return send(response, 404, { errors: ['Unknown endpoint'] });
        if (request.method !== 'POST') {
          response.setHeader('allow', 'POST');
          return send(response, 405, { errors: ['Use POST for feature lookups'] });
        }
        const kind = route[1] as 'groupby' | 'join';
        const name = decodeURIComponent(route[2]!);
        const lookup =
          kind === 'join'
            ? store.onlineReader(name, options.providers ?? {})
            : store.reader(kind, name);
        const input = await body(request, maxBytes);
        if (input === undefined || (Array.isArray(input) && input.length > maxBatch))
          return send(response, 413, { errors: ['Request exceeds service limits'] });
        check(
          Array.isArray(input) && input.every(isRecord),
          'INVALID_REQUEST',
          'Expected an array of key objects',
        );
        const at = url.searchParams.has('at')
          ? parseTime(url.searchParams.get('at')!)
          : micros(now());
        metrics.requests++;
        const requests = input.map((keys) => {
          validateRow(keys);
          return keys;
        });
        const results = await Promise.all(
          requests.map(async (keys): Promise<FeatureResponse> => {
            try {
              const features = await lookup(keys, at);
              metrics.success++;
              return { status: 'Success', entityKeys: keys, features };
            } catch (error) {
              if (!(error instanceof ChrononError)) throw error;
              if (error.cause !== undefined) report(error.cause);
              metrics.failure++;
              return { status: 'Failure', entityKeys: keys, error: error.message };
            }
          }),
        );
        send(response, 200, { results });
        try {
          await options.onFetch?.({ kind, name, at, results });
        } catch (error) {
          report(error);
        }
      } catch (error) {
        if (error instanceof ChrononError || error instanceof URIError) {
          const status =
            error instanceof ChrononError && error.code === 'UNKNOWN_FEATURE' ? 404 : 400;
          return send(response, status, { errors: [messageOf(error)] });
        }
        report(error);
        if (!response.headersSent) send(response, 500, { errors: ['Feature service error'] });
        else response.destroy();
      }
    },
  );
}

function bulkResults(payload: unknown, requested: readonly Row[]): FeatureResponse[] {
  check(
    isRecord(payload) &&
      Array.isArray(payload.results) &&
      payload.results.length === requested.length,
    'INTEGRATION_ERROR',
    'Unexpected bulk response',
  );
  for (const [index, item] of payload.results.entries()) {
    check(
      isRecord(item) &&
        isRecord(item.entityKeys) &&
        ((item.status === 'Success' && isRecord(item.features)) ||
          (item.status === 'Failure' && typeof item.error === 'string')),
      'INTEGRATION_ERROR',
      'Invalid result in bulk response',
    );
    validateRow(item.entityKeys);
    check(
      canonical(item.entityKeys) === canonical(requested[index]),
      'INTEGRATION_ERROR',
      `Unexpected entity keys at result ${index}`,
    );
    if (item.status === 'Success') validateRow(item.features);
  }
  return payload.results as FeatureResponse[];
}

export class FeatureClient {
  readonly #base: URL;
  constructor(url: string | URL) {
    this.#base = new URL(url);
    if (!this.#base.pathname.endsWith('/')) this.#base.pathname += '/';
  }

  async fetch(
    kind: 'groupby' | 'join',
    name: string,
    keys: readonly Row[],
    options: { at?: Timestamp; signal?: AbortSignal } = {},
  ): Promise<FeatureResponse[]> {
    const url = new URL(`v1/features/${kind}/${encodeURIComponent(name)}`, this.#base);
    if (options.at !== undefined) url.searchParams.set('at', micros(options.at) + 'us');
    const requested = keys.map(snapshotRow);
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: stringify(requested),
      signal: options.signal,
    });
    const text = await response.text();
    try {
      const payload = parse(text);
      if (response.ok) return bulkResults(payload, requested);
      const details =
        isRecord(payload) && Array.isArray(payload.errors)
          ? payload.errors.join(', ')
          : response.statusText;
      throw new ChrononError('INTEGRATION_ERROR', `HTTP ${response.status}: ${details}`);
    } catch (cause) {
      if (cause instanceof ChrononError && cause.code === 'INTEGRATION_ERROR') throw cause;
      throw new ChrononError(
        'INTEGRATION_ERROR',
        `Invalid feature response (HTTP ${response.status})`,
        {
          cause,
        },
      );
    }
  }
}

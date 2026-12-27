import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { once } from 'node:events';
import { mkdtemp, rm, readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { FeatureStore, parse } from 'chronon-typescript';
import { createFeatureServer, FeatureClient } from 'chronon-typescript/server';

async function serve(t, opts = {}) {
  const config = {
    groupBys: [
      {
        name: 'demo/risk.v1',
        keys: ['id'],
        accuracy: 'temporal',
        sources: [{ table: 'e' }],
        fields: ['v'],
      },
    ],
    joins: [{ name: 'training', joinParts: [{ groupBy: 'demo/risk.v1' }] }],
  };
  const store = new FeatureStore(config, {
    e: [
      { id: 1n, v: 2n, ts: 1001n },
      { id: 1n, v: 3n, ts: 1002n },
    ],
  });
  const server = createFeatureServer(store, opts);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return 'http://127.0.0.1:' + server.address().port;
}

test('feature service preserves request order, isolates lookup errors and uses one clock per batch', async (t) => {
  const events = [],
    errors = [];
  const url = await serve(t, {
    now: () => 1002n,
    onFetch: (event) => {
      events.push(event);
      throw new Error('logger unavailable');
    },
    onError: (e) => errors.push(e),
  });
  const client = new FeatureClient(url);
  const requests = [{ id: 1n }, { wrong: 1 }, { id: 2n }, { id: 1n }];
  const results = await client.fetch('groupby', 'demo/risk.v1', requests, { at: 1001n });
  assert.deepEqual(
    results.map((r) => r.status),
    ['Success', 'Failure', 'Success', 'Success'],
  );
  assert.deepEqual(
    results.map((r) => r.entityKeys),
    requests,
  );
  assert.deepEqual(
    results.map((r) => r.features?.v),
    [2n, undefined, null, 2n],
  );
  const [result] = await client.fetch('join', 'training', [{ id: 1n }]);
  assert.deepEqual(result.features, { demo_risk_v1_v: 3n });
  assert.equal(events[0].at, 1001n);
  assert.equal(errors.length, 2);
  assert.equal(await (await fetch(url + '/ping')).text(), 'pong');
  assert.equal((await (await fetch(url + '/config')).json()).joins[0].name, 'training');
  const metrics = await (await fetch(url + '/metrics')).json();
  assert.deepEqual([metrics.requests, metrics.success, metrics.failure], [2, 4, 1]);
});

test('HTTP rejects malformed, unknown and excessive requests', async (t) => {
  const url = await serve(t, { maxBatch: 1, maxBytes: 40 });
  const endpoint = url + '/v1/features/join/training';
  for (const [body, code] of [
    ['{}', 400],
    ['{', 400],
    ['[1]', 400],
    ['[{},{}]', 413],
    [' '.repeat(45), 413],
  ]) {
    const reply = await fetch(endpoint, { method: 'POST', body });
    assert.equal(reply.status, code);
    assert.ok((await reply.json()).errors.length);
  }
  assert.equal((await fetch(endpoint)).status, 405);
  assert.equal((await fetch(url + '/unknown')).status, 404);
  await assert.rejects(new FeatureClient(url).fetch('join', 'typo', []), /404/);
});

const exec = promisify(execFile);
const cli = async (...args) => (await exec(process.execPath, ['dist/cli.js', ...args])).stdout;
const project = 'examples/project.json',
  data = 'examples/data.json';

test('CLI demo, training set, fetch, atomic files and checkpoint round trip', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'chronon-cli-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'checkpoint.json');
  const demo = parse((await exec(process.execPath, ['examples/churn.mjs'])).stdout);
  assert.deepEqual(
    demo.map((row) => [row.spent, row.orders, row.band]),
    [
      [30, 1, 'low'],
      [45, 2, null],
      [0, 0, null],
    ],
  );
  assert.match(await cli('--help'), /backfill/);
  assert.equal(parse(await cli('validate', project, '--data', data)).valid, true);
  const plan = parse(await cli('analyze', project));
  assert.deepEqual(plan.joins[0].features, ['spent', 'orders', 'band']);
  await cli('checkpoint', project, '--data', data, '--output', file);
  await assert.rejects(cli('checkpoint', project, '--output', file), /EEXIST/);
  assert.deepEqual(await readdir(dir), ['checkpoint.json']);
  assert.equal(FeatureStore.restore(await readFile(file, 'utf8')).version, plan.version);
  assert.deepEqual(parse(await cli('backfill', file, 'churn', '--training-set')).rows, demo);
  assert.deepEqual(
    parse(await cli('fetch', file, 'join', 'churn', '{"customer":"ada"}', '--at', '2026-06-05')),
    { spent: 45, orders: 2, band: null },
  );
  assert.deepEqual(parse(await cli('snapshot', file, 'profile', '--at', '2026-06-04')), [
    { id: 'ada', band: 'low' },
  ]);
  await cli('checkpoint', project, '--output', file, '--replace');
  assert.deepEqual(parse(await cli('backfill', file, 'churn')), []);
  await assert.rejects(cli('fetch', project, 'join', 'missing', '{}'), /UNKNOWN_FEATURE/);
  await assert.rejects(cli('backfill', project), /INVALID_REQUEST/);
});

test(
  'CLI imports definitions, compares serving results, resumes daily output, and serves the same JSON',
  { timeout: 15000 },
  async (t) => {
    const { spawn } = await import('node:child_process');
    const { writeFile } = await import('node:fs/promises');
    const { createInterface } = await import('node:readline');
    const dir = await mkdtemp(join(tmpdir(), 'chronon-commands-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const file = async (name, obj) => {
      const path = join(dir, name);
      await writeFile(path, JSON.stringify(obj));
      return path;
    };
    const left = await file('left.json', [{ id: 1, v: 2 }]);
    const right = await file('right.json', [{ id: 1, v: 3 }]);
    const options = await file('compare.json', { keys: ['id'] });
    assert.equal(parse(await cli('compare', left, right, options)).totals.mismatch, 1);
    const config = await file('definition.json', {
      metaData: { name: 'v1' },
      keyColumns: ['id'],
      sources: [{ events: { table: 'e' } }],
      aggregations: [{ inputColumn: 'v', operation: 7 }],
    });
    assert.equal(parse(await cli('import', config)).groupBys[0].aggregations[0].operation, 'sum');
    const cmd = [
      'materialize',
      project,
      'churn',
      '--data',
      data,
      '--directory',
      join(dir, 'days'),
      '--start',
      '2026-06-04',
      '--end',
      '2026-06-06',
    ];
    assert.deepEqual(
      parse(await cli(...cmd)).map((p) => p.rows),
      [2, 1],
    );
    assert.deepEqual(
      parse(await cli(...cmd)).map((p) => p.status),
      ['reused', 'reused'],
    );
    const child = spawn(
      process.execPath,
      ['dist/cli.js', 'serve', project, '--data', data, '--port', '0'],
      { stdio: ['ignore', 'ignore', 'pipe'] },
    );
    const exit = once(child, 'exit');
    t.after(() => {
      if (child.exitCode === null) child.kill();
    });
    const lines = createInterface({ input: child.stderr });
    const [message] = await once(lines, 'line');
    assert.match(message, /^Listening on http/);
    const url = message.split(' ').at(-1);
    const [result] = await new FeatureClient(url).fetch('join', 'churn', [{ customer: 'ada' }], {
      at: '2026-06-05',
    });
    assert.deepEqual(result.features, { spent: 45, orders: 2, band: null });
    child.kill('SIGTERM');
    assert.equal((await exit)[0], 0);
  },
);

test('one provider failure leaves other keys available and keeps internal errors out of HTTP', async (t) => {
  const errors = [];
  const store = new FeatureStore({
    groupBys: [],
    joins: [
      {
        name: 'external',
        joinParts: [],
        externalParts: [{ source: 'model', keys: ['id'], fields: ['score'] }],
      },
    ],
  });
  const server = createFeatureServer(store, {
    providers: {
      model: ({ id }) => {
        if (id === 2) throw new Error('internal connection detail');
        return { score: id + 1 };
      },
    },
    onError: (e) => errors.push(e),
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const client = new FeatureClient('http://127.0.0.1:' + server.address().port);
  const results = await client.fetch('join', 'external', [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.deepEqual(
    results.map((r) => r.features?.ext_model_score),
    [2, undefined, 4],
  );
  assert.equal(results[1].status, 'Failure');
  assert.doesNotMatch(results[1].error, /internal connection detail/);
  assert.match(errors[0].message, /internal connection detail/);
});

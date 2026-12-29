import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { compareFeatures, FeatureStore, stringify } from 'chronon-typescript';
import { createFeatureServer, FeatureClient } from 'chronon-typescript/server';

async function clientFor(t, server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return new FeatureClient('http://127.0.0.1:' + server.address().port);
}

const model = { source: 'model', keys: ['id'], fields: ['score', 'details'] };
function externalStore(...externalParts) {
  return new FeatureStore({
    groupBys: [],
    joins: [{ name: 'risk', joinParts: [], externalParts }],
  });
}

test('bulk feature lookups capture synchronous provider rows before the next request', async (t) => {
  const row = { score: 0, details: { weights: [] } };
  const server = createFeatureServer(externalStore(model), {
    providers: {
      model({ id }) {
        row.score = id;
        row.details.weights[0] = id;
        return row;
      },
    },
  });
  const client = await clientFor(t, server);
  const keys = [{ id: 1 }, { id: 2n }, { id: 3 }, { id: 1 }];
  const pending = client.fetch('join', 'risk', keys);
  keys[0].id = 42;
  keys.pop();
  const results = await pending;
  assert.deepEqual(
    results,
    [1, 2n, 3, 1].map((id) => ({
      entityKeys: { id },
      status: 'Success',
      features: { ext_model_score: id, ext_model_details: { weights: [id] } },
    })),
  );
});

test('async provider results stay fixed while a second lookup is pending', async () => {
  const store = externalStore(model, { source: 'price', keys: ['id'], fields: ['amount'] });
  const score = Promise.withResolvers();
  const price = Promise.withResolvers();
  const read = store.onlineReader('risk', {
    model: () => score.promise,
    price: () => price.promise,
  });
  const pending = read({ id: 1 });
  const row = { score: 1, details: { weights: [3n] } };
  score.resolve(row);
  await Promise.resolve();
  row.details.weights[0] = 9n;
  price.resolve({ amount: 4 });
  assert.deepEqual(await pending, {
    ext_model_score: 1,
    ext_model_details: { weights: [3n] },
    ext_price_amount: 4,
  });
});

test('the client validates each echoed key, status and feature row before returning a batch', async (t) => {
  let body;
  const client = await clientFor(
    t,
    createServer((request, response) => {
      request.resume();
      response.end(body);
    }),
  );
  const first = {
    status: 'Success',
    entityKeys: { context: { b: 2, a: 1 }, id: 1n },
    features: {},
  };
  const last = { status: 'Failure', entityKeys: { id: 2 }, error: 'missing' };
  const fetch = () =>
    client.fetch('join', 'risk', [{ id: 1n, context: { a: 1, b: 2 } }, { id: 2 }]);
  body = stringify({ results: [first, last] });
  assert.deepEqual(await fetch(), [first, last]);
  for (const results of [
    [last, first],
    [first, first],
    [first, { ...last, entityKeys: { id: 2n } }],
    [{ ...first, entityKeys: { id: 1n } }, last],
    [first, { ...last, error: null }],
    [first],
  ]) {
    body = stringify({ results });
    await assert.rejects(fetch(), { code: 'INTEGRATION_ERROR' });
  }
  for (body of [
    '{',
    stringify({ results: [first, last] }).replace('"features":{}', '"features":{"v":1e999}'),
    stringify({ results: [first, last] }).replace('"$bigint":"1"', '"$bigint":"x"'),
  ]) {
    await assert.rejects(fetch(), { code: 'INTEGRATION_ERROR' });
  }
});

function compare(left, right, options) {
  return compareFeatures([{ id: 1, v: left }], [{ id: 1, v: right }], {
    keys: ['id'],
    ...options,
  }).results[0];
}

test('decimal feature checks compare every digit through nested rows and exponent tolerances', () => {
  for (const [a, b, v, tolerated] of [
    ['100.00', '100.0100000000000000001', 0.01, false],
    ['-100.00', '-100.0100000000000000000', 0.01, true],
    ['-0.002', '0.0080000000000000001', 0.01, false],
    ['0.0000000999999999999', '0', 1e-7, true],
    ['0.0000001000000000001', '0', 1e-7, false],
    ['1' + '0'.repeat(21), '0', 1e21, true],
    ['1' + '0'.repeat(20) + '1', '0', 1e21, false],
    ['0.' + '0'.repeat(350) + '1', '0', 0, false],
    ['-0.0', '0.000', 0, true],
    ['001.00', '1', 0, true],
  ]) {
    for (const [left, right] of [
      [a, b],
      [b, a],
    ]) {
      const report = compare({ x: [left] }, { x: [right] }, { tolerances: { v } });
      assert.equal(report.status, tolerated ? 'within_tolerance' : 'mismatch');
      assert.equal(report.differences[0].tolerated, tolerated);
    }
  }
  assert.equal(compare('1.0', '1.00', { absoluteTolerance: 1 }).status, 'mismatch');
});

test('relative comparisons keep extreme finite values on the right side of the threshold', () => {
  const max = Number.MAX_VALUE;
  assert.equal(compare(max, -max, { relativeTolerance: 1.1 }).status, 'mismatch');
  assert.equal(compare(max, -max, { relativeTolerance: 2 }).status, 'within_tolerance');
  assert.equal(compare(Number.MIN_VALUE, 0, { relativeTolerance: 0.9 }).status, 'mismatch');
});

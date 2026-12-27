import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { FeatureStore, materializeDays, parse, stringify } from 'chronon-typescript';

test('incremental daily backfill fills holes and verifies every completed partition', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'chronon-days-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const load = async (name) => parse(await readFile('examples/' + name, 'utf8'));
  const store = new FeatureStore(await load('project.json'), await load('data.json'));
  const checkpoint = store.checkpoint();
  const options = { directory, start: '2026-06-03', end: '2026-06-06' };
  const run = (opts) => materializeDays(checkpoint, 'churn', { ...options, ...opts });
  const first = await run();
  assert.deepEqual(
    first.map((day) => [day.status, day.rows]),
    [
      ['written', 0],
      ['written', 2],
      ['written', 1],
    ],
  );
  const middle = join(directory, '2026-06-04.json');
  const before = await readFile(middle, 'utf8');
  await rm(middle);
  const second = await run();
  assert.deepEqual(
    second.map((day) => day.status),
    ['reused', 'written', 'reused'],
  );
  assert.deepEqual(
    second.map((day) => day.digest),
    first.map((day) => day.digest),
  );
  assert.equal(await readFile(middle, 'utf8'), before);
  const training = parse(before).training;
  assert.deepEqual(
    training,
    store.trainingSet('churn', undefined, { start: '2026-06-04', end: '2026-06-05' }),
  );
  assert.ok((await run()).every((day) => day.status === 'reused'));
  store.ingest('labels', [{ customer: 'sam', ts: '2026-06-04' }]);
  await assert.rejects(materializeDays(store.checkpoint(), 'churn', options), { code: 'CONFLICT' });
  const file = parse(before);
  file.training.rows[0].spent = 999;
  await writeFile(middle, stringify(file));
  await assert.rejects(run(), { code: 'INVALID_CHECKPOINT' });
  await assert.rejects(run({ signal: AbortSignal.abort() }), { name: 'AbortError' });
  await assert.rejects(run({ start: '2026-06-07' }), { code: 'INVALID_REQUEST' });
});

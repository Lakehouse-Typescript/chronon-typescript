import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { FeatureStore, importChronon } from 'chronon-typescript';
import assert from 'node:assert/strict';

const root = process.argv[2];
assert.ok(root, 'Pass a Chronon checkout path');
const production = join(root, 'api/py/test/sample/production');
const entityKeys = {
  'sample_table.sample_entity_snapshot': ['row_id'],
  'sample_namespace.sample_team_sample_staging_query_v1': ['s2CellId', 'place_id'],
};
const incompatible = new Set([
  'sample_join_with_only_external_join_parts.v1',
  'sample_join_with_derivations_on_external_parts.v1',
]);
for (const category of ['group_bys', 'joins']) {
  const entries = (
    await readdir(join(production, category), { recursive: true, withFileTypes: true })
  ).filter((f) => f.isFile());
  let count = 0;
  for (const entry of entries) {
    const input = JSON.parse(await readFile(join(entry.parentPath, entry.name), 'utf8'));
    try {
      const store = new FeatureStore(importChronon(input, { entityKeys }));
      assert.equal(store.version, FeatureStore.restore(store.checkpoint()).version);
      count++;
    } catch (error) {
      if (!incompatible.delete(entry.name)) throw error;
      assert.equal(error.code, 'INVALID_CONFIG');
      assert.match(error.message, /offlineMapping for test_external_source.value_str/);
      console.log(entry.name, error.message);
    }
  }
  console.log(category, count, 'of', entries.length, 'compiled and restored');
}

assert.equal(incompatible.size, 0, 'Expected external schema mismatches to be rejected');

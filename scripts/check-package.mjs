import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const directory = await mkdtemp(join(tmpdir(), 'chronon-consumer-'));
const run = (command, args, cwd = directory) =>
  execFileSync(command, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] });
try {
  const packed = JSON.parse(
    run('npm', ['pack', '--silent', '--json', '--pack-destination', directory], process.cwd()),
  )[0];
  const paths = packed.files.map((f) => f.path);
  for (const expected of [
    'dist/cli.js',
    'dist/index.d.ts',
    'examples/churn.mjs',
    'README.md',
    'FEATURES.md',
    'docs/operations.md',
    'docs/semantics.md',
    'docs/integrations.md',
    'LICENSE',
    'NOTICE',
  ])
    assert.ok(paths.includes(expected), expected);
  assert.ok(
    paths.every((p) => !p.endsWith('.map') && !p.startsWith('test/') && !p.startsWith('src/')),
  );
  await writeFile(
    join(directory, 'package.json'),
    JSON.stringify({ name: 'chronon-consumer', private: true, type: 'module' }),
  );
  run('npm', [
    'install',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    './' + packed.filename,
  ]);
  const pkg = join(directory, 'node_modules/chronon-typescript');
  const manifest = JSON.parse(await readFile(join(pkg, 'package.json'), 'utf8'));
  for (const bin of Object.keys(manifest.bin)) {
    const help = run(join(directory, 'node_modules/.bin', bin), ['--help']);
    assert.ok(help.startsWith(`Usage: ${bin} <command> `), help);
    assert.ok(help.includes(`  ${bin} validate project.json --data tables.json`), help);
  }
  run(process.execPath, [
    '--input-type=module',
    '--eval',
    Object.keys(manifest.exports)
      .filter((key) => key !== './package.json')
      .map((key) => 'await import(' + JSON.stringify(key.replace('.', manifest.name)) + ');')
      .join('\n'),
  ]);
  const output = run(process.execPath, [join(pkg, 'examples/churn.mjs')]);
  assert.deepEqual(
    JSON.parse(output).map((r) => r.spent),
    [30, 45, 0],
  );
  const readme = await readFile(join(pkg, 'README.md'), 'utf8');
  const sample = readme.match(/```js\n([\s\S]+?)```/);
  assert.ok(sample);
  const demo = run(process.execPath, ['--input-type=module', '--eval', sample[1]]);
  assert.match(demo, /^30\s+\{ spent: 30 \}\s+\{ spent: 45 \}/);
  await copyFile('test/types/consumer.ts', join(directory, 'index.ts'));
  await writeFile(
    join(directory, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2022',
        module: 'NodeNext',
        strict: true,
        noEmit: true,
        types: ['node'],
        typeRoots: [resolve('node_modules/@types')],
      },
    }),
  );
  execFileSync(process.execPath, [resolve('node_modules/typescript/bin/tsc'), '-p', directory], {
    cwd: directory,
    stdio: 'inherit',
  });
  console.log(
    `Verified ${packed.filename} (${packed.size} bytes), all public imports, declarations, demo and CLI aliases.`,
  );
} finally {
  await rm(directory, { recursive: true, force: true });
}

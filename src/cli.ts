#!/usr/bin/env node
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { materializeDays } from './backfill.js';
import { compareFeatures, type ConsistencyOptions } from './consistency.js';
import { check, ChrononError, messageOf } from './errors.js';
import { writeAtomic } from './files.js';
import { importChronon } from './import.js';
import { analyze } from './plan.js';
import { createFeatureServer, parseTime } from './server.js';
import { FeatureStore } from './store.js';
import type { Project, Row, Tables } from './types.js';
import { isRecord, parse, stringify, validateRow } from './values.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === 'chronon-ts' || invokedName === 'chronon-typescript'
    ? invokedName
    : 'chronon';

const help = `Usage: ${cliName} <command> [arguments] [options]

  import FILE                              Convert compiled Chronon JSON
  analyze PROJECT                          Print version, keys and feature names
  validate PROJECT                         Validate a project and optional data
  fetch PROJECT <join|groupby> NAME KEYS    Read features for a JSON key object
  backfill PROJECT JOIN                    Enrich observations in input order
  materialize PROJECT JOIN                 Resume a daily backfill in --directory
  snapshot PROJECT GROUP                   Compute a GroupBy snapshot
  checkpoint PROJECT                       Save definitions, rows and offsets
  serve PROJECT                            Serve HTTP feature lookups on loopback
  compare OFFLINE ONLINE OPTIONS           Check JSON rows with a comparison config

PROJECT accepts a definition file or a saved checkpoint.
  --entity-keys FILE    JSON primary-key map for entity imports
  --data FILE           JSON object of table names to row arrays
  --observations FILE   JSON array of label rows for backfill
  --at TIME             ISO instant, epoch milliseconds, or microseconds with us
  --start TIME          Inclusive start of backfill
  --end TIME            Exclusive end of backfill
  --label-date DATE     Attach labels for eligible observations
  --training-set        Include feature names, version and digest
  --directory PATH      Daily backfill directory, with --start and --end
  --output FILE         Write an atomic file instead of stdout
  --replace             Replace an existing output file
  --port NUMBER         HTTP port, default 9000
  -h, --help            Show this help
      --version         Print the package version

Example:
  ${cliName} validate project.json --data tables.json`;

async function json(path: string) {
  return parse(await readFile(path, 'utf8'));
}
async function rows(path: string): Promise<Row[]> {
  const input = await json(path);
  check(Array.isArray(input), 'INVALID_REQUEST', 'Expected a JSON array of rows');
  input.forEach(validateRow);
  return input;
}

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { values: flags, positionals: args } = parseArgs({
    allowPositionals: true,
    options: {
      directory: { type: 'string' },
      'entity-keys': { type: 'string' },
      data: { type: 'string' },
      observations: { type: 'string' },
      at: { type: 'string' },
      start: { type: 'string' },
      end: { type: 'string' },
      'label-date': { type: 'string' },
      output: { type: 'string' },
      replace: { type: 'boolean' },
      'training-set': { type: 'boolean' },
      port: { type: 'string' },
      help: { type: 'boolean', short: 'h' },
    },
  });
  const [command, path, a, b, c] = args;
  if (flags.help || !command || command === 'help') {
    console.log(help);
    return;
  }
  const counts = new Map(
    Object.entries({
      materialize: 3,
      import: 2,
      analyze: 2,
      validate: 2,
      fetch: 5,
      backfill: 3,
      snapshot: 3,
      checkpoint: 2,
      serve: 2,
      compare: 4,
    }),
  );
  check(
    path && args.length === counts.get(command),
    'INVALID_REQUEST',
    `Invalid command or argument count. Run ${cliName} --help`,
  );
  const output = async (text: string) => {
    if (flags.output) await writeAtomic(flags.output, text + '\n', { replace: flags.replace });
    else console.log(text);
  };
  const emit = (value: unknown) => output(stringify(value, 2));
  if (command === 'compare')
    return emit(
      compareFeatures(await rows(path), await rows(a!), (await json(b!)) as ConsistencyOptions),
    );
  const raw = await readFile(path, 'utf8');
  const config = parse(raw);
  if (command === 'import') {
    const entityKeys = flags['entity-keys']
      ? ((await json(flags['entity-keys'])) as Record<string, string[]>)
      : undefined;
    return emit(importChronon(config, { entityKeys }));
  }
  check(isRecord(config), 'INVALID_CONFIG', 'Expected a project or checkpoint');
  if (command === 'analyze' && !Object.hasOwn(config, 'format'))
    return emit(analyze(config as unknown as Project));
  const store = Object.hasOwn(config, 'format')
    ? FeatureStore.restore(raw)
    : new FeatureStore(config as unknown as Project);
  if (flags.data) {
    const tables = await json(flags.data);
    check(isRecord(tables), 'INVALID_ROW', 'Expected a JSON table map');
    store.ingestBatch(Object.entries(tables as Tables).map(([table, rows]) => ({ table, rows })));
  }
  const at = flags.at === undefined ? Date.now() : parseTime(flags.at);
  switch (command) {
    case 'analyze':
      return emit(store.describe());
    case 'validate':
      return emit({ valid: true, version: store.version, tables: store.stats(at).tables });
    case 'checkpoint':
      return output(store.checkpoint());
    case 'snapshot':
      return emit(store.snapshot(a!, at));
    case 'fetch': {
      check(a === 'join' || a === 'groupby', 'INVALID_REQUEST', 'Expected join or groupby');
      const keys = parse(c!);
      validateRow(keys);
      return emit(store.reader(a, b!)(keys, at));
    }
    case 'backfill': {
      const input = flags.observations ? await rows(flags.observations) : undefined;
      const options = {
        labelDate: flags['label-date'],
        start: flags.start === undefined ? undefined : parseTime(flags.start),
        end: flags.end === undefined ? undefined : parseTime(flags.end),
      };
      return emit(
        flags['training-set']
          ? store.trainingSet(a!, input, options)
          : store.backfill(a!, input, options),
      );
    }
    case 'materialize': {
      check(
        flags.directory && flags.start && flags.end,
        'INVALID_REQUEST',
        'Provide --directory, --start and --end',
      );
      return emit(
        await materializeDays(store.checkpoint(), a!, {
          start: flags.start,
          end: flags.end,
          directory: flags.directory,
          labelDate: flags['label-date'],
        }),
      );
    }
    case 'serve': {
      const port = Number(flags.port ?? 9000);
      check(
        Number.isInteger(port) && port >= 0 && port <= 65535,
        'INVALID_REQUEST',
        'Expected a port from 0 to 65535',
      );
      const server = createFeatureServer(store);
      server.on('error', fail);
      server.listen(port, '127.0.0.1', () => {
        const addr = server.address();
        if (addr && typeof addr !== 'string')
          console.error(`Listening on http://127.0.0.1:${addr.port}`);
      });
      const shutdown = () => server.close();
      process.once('SIGTERM', shutdown);
      process.once('SIGINT', shutdown);
    }
  }
}
function fail(error: unknown) {
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    error.message =
      error.message.split('. To specify a positional argument')[0] +
      `\nRun ${cliName} --help for usage.`;
  }
  console.error((error instanceof ChrononError ? error.code + ': ' : '') + messageOf(error));
  process.exitCode = 1;
}
main().catch(fail);

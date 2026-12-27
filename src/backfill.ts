import { mkdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { check } from './errors.js';
import { writeAtomic } from './files.js';
import { FeatureStore } from './store.js';
import type { Timestamp } from './types.js';
import { DAY, fingerprint, floorTime, isRecord, micros, parse, stringify } from './values.js';

export interface MaterializeOptions {
  directory: string;
  /** Inclusive UTC date. */
  start: string;
  /** Exclusive UTC date. */
  end: string;
  labelDate?: Timestamp;
  signal?: AbortSignal;
}
export interface PartitionResult {
  day: string;
  status: 'written' | 'reused';
  rows: number;
  digest: string;
}

async function existing(path: string): Promise<unknown> {
  try {
    return parse(await readFile(path, 'utf8'));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
    throw error;
  }
}

function verifyPartition(value: unknown, run: string, day: string): PartitionResult {
  const message = `Invalid or mismatched partition ${day}`;
  check(
    isRecord(value) && value.run === run && value.day === day && isRecord(value.training),
    'INVALID_CHECKPOINT',
    message,
  );
  const { digest, ...data } = value.training;
  check(
    Array.isArray(data.rows) &&
      digest === fingerprint(data) &&
      value.checksum === fingerprint({ run, day, digest }),
    'INVALID_CHECKPOINT',
    message,
  );
  return { day, status: 'reused', rows: data.rows.length, digest };
}

/** Resume a run from a fixed source snapshot. Each complete day is independently verifiable. */
export async function materializeDays(
  checkpoint: string,
  name: string,
  options: MaterializeOptions,
): Promise<PartitionResult[]> {
  const { start, end, directory, signal } = options;
  signal?.throwIfAborted();
  check(
    typeof start === 'string' &&
      typeof end === 'string' &&
      start.length === 10 &&
      end.length === 10,
    'INVALID_TIME',
    'Expected start and end as UTC dates',
  );
  const first = micros(start),
    stop = micros(end);
  check(first < stop, 'INVALID_REQUEST', 'The end date must follow the start date');
  const store = FeatureStore.restore(checkpoint);
  const labelDate =
    options.labelDate === undefined ? null : floorTime(micros(options.labelDate), DAY);
  // Validate the requested join even when every output already exists.
  store.trainingSet(name, [], { labelDate: labelDate ?? undefined });
  store.trainingDays(name, []).next();
  const manifest = {
    format: 1,
    source: fingerprint(checkpoint.trim()),
    version: store.version,
    join: name,
    labelDate,
  };
  const run = fingerprint(manifest);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const path = join(directory, 'manifest.json');
  const prior = await existing(path);
  if (prior === undefined) await writeAtomic(path, stringify(manifest, 2));
  else
    check(
      fingerprint(prior) === run,
      'CONFLICT',
      'Use a distinct output directory for each checkpoint, Join and label date',
    );

  const partitions = new Map<string, PartitionResult>();
  const pending: string[] = [];
  for (let at = first; at < stop; at += DAY) {
    signal?.throwIfAborted();
    const day = new Date(Number(at / 1000n)).toISOString().slice(0, 10);
    const value = await existing(join(directory, day + '.json'));
    if (value === undefined) pending.push(day);
    else partitions.set(day, verifyPartition(value, run, day));
  }
  for (const { day, training } of store.trainingDays(name, pending, labelDate ?? undefined)) {
    signal?.throwIfAborted();
    const { digest } = training;
    const file = { day, run, training, checksum: fingerprint({ run, day, digest }) };
    await writeAtomic(join(directory, day + '.json'), stringify(file));
    partitions.set(day, { day, status: 'written', rows: training.rows.length, digest });
  }
  return [...partitions.values()].sort((a, b) => a.day.localeCompare(b.day));
}

// tools/agg-flood (Stage 9 step 9.1): high-rate input for the realtime gateway without the whole pipeline.
//
//   node src/cli.ts [run] --rate 50000/s [--tenants 200] [--types 20] [--windows 5] [--partitions 6]
//                   [--duration 10m] [--spike-at 30m --spike-x 100 --spike-for 60s] [--topic aggregates.synthetic]
//                   [--backfill 60]   (every cell of the last 60 minutes once first: the gateway state at full size)
//   node src/cli.ts report <gw-sample.csv> [--last 50] [--out file.json]
//
// `run` writes aggregates.out-shaped records (Avro, the registered aggregates.out-value schema) to the dev-only topic
// aggregates.synthetic, which a gateway reads only with GW_SYNTHETIC_TOPIC set and only for tenants synthetic-*. The
// topic is created when missing. Every 5 s one line to stderr: target and achieved rate. A laptop's producer tops out
// somewhere: the achieved rate is what counts, and it is printed. Refused with NODE_ENV=production, and never to
// aggregates.out.
//
// `report` reads a CSV of scripts/gw-sample.sh and prints the memory trend (least squares over the last N minutes).

import { readFileSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import { Generator, SYNTHETIC_TOPIC, parseDuration, parseRate, rateAt, recordKey } from './flood.ts';
import type { FloodOptions, FloodRecord } from './flood.ts';
import { parseCsv, trend } from './trend.ts';

const TICK_MS = 50;
const CHUNK = 5_000;
/** Records encoded per loop turn at most: a target above what the producer reaches must not pile up in memory (a
 * 200,000/s target once built 400,000 encoded records in one turn and ran the heap out). */
const MAX_PER_TURN = 50_000;

function usage(): never {
  process.stderr.write(readFileSync(new URL(import.meta.url)).toString().split('\n').slice(2, 11).map((l) => l.replace(/^\/\/ ?/, '')).join('\n') + '\n');
  process.exit(64);
}

async function ensureTopic(topic: string, partitions: number): Promise<void> {
  const admin = createKafka(loadKafkaClientConfig(process.env, 'agg-flood-admin')).admin();
  await admin.connect();
  try {
    const topics: string[] = await admin.listTopics();
    if (topics.includes(topic)) return;
    // compact,delete like aggregates.out, with 10-minute segments: compaction only cleans CLOSED segments, and with the
    // broker default (7 days / 1 GB) a gateway's warm-up replayed every record of the day (11.6 million after a soak)
    await admin.createTopics({
      topics: [{ topic, numPartitions: partitions, replicationFactor: 3, configEntries: [
        { name: 'cleanup.policy', value: 'compact,delete' },
        { name: 'retention.ms', value: String(2 * 3_600_000) },
        { name: 'segment.ms', value: String(600_000) },
      ] }],
    });
    process.stderr.write(`created ${topic} (${partitions} partitions)\n`);
  } finally {
    await admin.disconnect();
  }
}

async function run(argv: string[]): Promise<void> {
  const { values } = parseArgs({
    args: argv,
    options: {
      rate: { type: 'string', default: '2000/s' },
      tenants: { type: 'string', default: '200' },
      types: { type: 'string', default: '20' },
      windows: { type: 'string', default: '5' },
      partitions: { type: 'string', default: '6' },
      duration: { type: 'string' },
      'spike-at': { type: 'string' },
      'spike-x': { type: 'string', default: '100' },
      'spike-for': { type: 'string', default: '60s' },
      topic: { type: 'string', default: SYNTHETIC_TOPIC },
      backfill: { type: 'string', default: '0' },
    },
  });
  if (process.env.NODE_ENV === 'production') throw new Error('agg-flood is dev only (NODE_ENV=production)');
  const topic = values.topic!;
  if (topic === 'aggregates.out') throw new Error('agg-flood never writes to aggregates.out (use aggregates.synthetic)');
  const int = (k: string, v: string) => {
    const n = Number(v);
    if (!Number.isInteger(n) || n < 1) throw new Error(`--${k} must be a whole number >= 1, got "${v}"`);
    return n;
  };
  const o: FloodOptions = {
    rate: parseRate(values.rate!),
    tenants: int('tenants', values.tenants!),
    types: int('types', values.types!),
    windows: int('windows', values.windows!),
    spikeAtS: values['spike-at'] ? parseDuration(values['spike-at'], '--spike-at') : undefined,
    spikeX: Number(values['spike-x']),
    spikeForS: parseDuration(values['spike-for']!, '--spike-for'),
  };
  if (!(o.spikeX >= 1)) throw new Error(`--spike-x must be >= 1, got "${values['spike-x']}"`);
  const durationS = values.duration ? parseDuration(values.duration, '--duration') : Infinity;

  await ensureTopic(topic, int('partitions', values.partitions!));
  const registry = new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 5_000 });
  const serde = new RecordSerde(registry, { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
  await serde.init();
  const producer = createKafka(loadKafkaClientConfig(process.env, 'agg-flood')).producer({
    kafkaJS: { acks: 1, allowAutoTopicCreation: false },
    'linger.ms': 10,
    'compression.type': 'lz4',
  } as any);
  await producer.connect();

  const gen = new Generator(o);
  const encode = (r: FloodRecord) => ({
    key: recordKey(r),
    value: serde.encode({
      ...r,
      src_partition: 0,
      max_received_at: null,
      contributions: r.cnt,
      is_final: false,
      kind: 'early',
      watermark_ms: null,
      processor_id: 'agg-flood',
    }),
    headers: { version: String(r.version), kind: 'early' },
  });

  const backfill = Number(values.backfill);
  if (!Number.isInteger(backfill) || backfill < 0) throw new Error(`--backfill must be a whole number >= 0, got "${values.backfill}"`);
  if (backfill > 0) {
    const b0 = Date.now();
    let batch: ReturnType<typeof encode>[] = [];
    let n = 0;
    for (const r of gen.backfill(b0, backfill)) {
      batch.push(encode(r));
      n++;
      if (batch.length === CHUNK) {
        await producer.send({ topic, messages: batch as any });
        batch = [];
      }
    }
    if (batch.length) await producer.send({ topic, messages: batch as any });
    process.stderr.write(`backfilled ${n} records (${backfill} minutes) in ${((Date.now() - b0) / 1000).toFixed(1)} s\n`);
  }

  let stop = false;
  const onSignal = () => (stop = true);
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
  process.stderr.write(`agg-flood -> ${topic}: ${o.rate}/s over ${gen.cells} cells (${o.tenants} tenants x ${o.types} types x ${o.windows} windows)${o.spikeAtS !== undefined ? `, x${o.spikeX} for ${o.spikeForS} s at ${o.spikeAtS} s` : ''}\n`);

  const t0 = performance.now();
  let owed = 0;
  let sent = 0;
  let lastReport = t0;
  let sentAtReport = 0;
  let last = t0;
  while (!stop) {
    const now = performance.now();
    const tS = (now - t0) / 1000;
    if (tS >= durationS) break;
    owed += (rateAt(o, tS) * (now - last)) / 1000;
    last = now;
    const n = Math.min(Math.floor(owed), MAX_PER_TURN);
    if (n > 0) {
      owed -= n;
      const wall = Date.now();
      const sends: Promise<unknown>[] = [];
      for (let i = 0; i < n; i += CHUNK) {
        const msgs = [];
        for (let j = i; j < Math.min(n, i + CHUNK); j++) msgs.push(encode(gen.next(wall)));
        sends.push(producer.send({ topic, messages: msgs as any }));
      }
      await Promise.all(sends);
      sent += n;
      // behind by more than 1 s of the target: drop the debt instead of bursting it later
      owed = Math.min(owed, rateAt(o, tS));
    }
    if (now - lastReport >= 5_000) {
      const achieved = ((sent - sentAtReport) * 1000) / (now - lastReport);
      process.stderr.write(`t=${tS.toFixed(0)}s target=${rateAt(o, tS)}/s achieved=${achieved.toFixed(0)}/s total=${sent}\n`);
      lastReport = now;
      sentAtReport = sent;
    }
    const wait = TICK_MS - (performance.now() - now);
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  }
  await producer.disconnect();
  process.stderr.write(`agg-flood done: ${sent} records in ${((performance.now() - t0) / 1000).toFixed(1)} s\n`);
}

function report(argv: string[]): void {
  const { values, positionals } = parseArgs({ args: argv, allowPositionals: true, options: { last: { type: 'string', default: '50' }, out: { type: 'string' } } });
  if (!positionals[0]) usage();
  const r = trend(parseCsv(readFileSync(positionals[0], 'utf8')), Number(values.last));
  const text = `${JSON.stringify({ csv: positionals[0], ...r }, null, 2)}\n`;
  if (values.out) writeFileSync(values.out, text);
  process.stdout.write(text);
}

const [cmd, ...rest] = process.argv.slice(2);
try {
  if (cmd === 'report') report(rest);
  else if (cmd === 'run') await run(rest);
  else if (cmd === undefined || cmd.startsWith('--')) await run(process.argv.slice(2));
  else usage();
} catch (e) {
  process.stderr.write(`agg-flood: ${(e as Error).message}\n`);
  process.exit(1);
}

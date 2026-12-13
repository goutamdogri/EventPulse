// Fan-out cost of "every gateway instance reads everything" (Stage 9 step 8.4, ADR 0036). Needs make up (Kafka, the
// schema registry, Redis) and a built gateway. `make realtime-fanout` (TENANTS, TYPES, MINUTES, INSTANCES to change it).
//
// A private topic gets TENANTS x TYPES x MINUTES aggregate records (one per 1m window), then for each instance count
// (1, 2, 4) the bench starts that many gateways of its own (:8135-8138) on the topic AT ONCE and reads from each:
// warm-up time and records, bytes read from Kafka, state cells, RSS and heap after warm-up. Then a live phase: LIVE_RPS
// records a second for LIVE_S seconds, bytes read per instance. Writes docs/generated/realtime-fanout.json (and prints
// each row to stderr).

import { randomBytes } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { AggregateProducer } from '../src/aggregates.js';
import type { AggregateInput } from '../src/aggregates.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const TENANTS = Number(process.env.TENANTS ?? 200);
const TYPES = Number(process.env.TYPES ?? 25);
const MINUTES = Number(process.env.MINUTES ?? 60);
const COUNTS = (process.env.INSTANCES ?? '1,2,4').split(',').map(Number);
const LIVE_RPS = Number(process.env.LIVE_RPS ?? 2000);
const LIVE_S = Number(process.env.LIVE_S ?? 20);
const M = 60_000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function metrics(url: string): Promise<Record<string, number>> {
  const text = await (await fetch(`${url}/metrics`)).text();
  const get = (re: RegExp) => Number(re.exec(text)?.[1] ?? NaN);
  return {
    warmupS: get(/^ep_gw_warmup_seconds (\S+)$/m),
    warmupRecords: get(/^ep_gw_warmup_records_total (\S+)$/m),
    bytesIn: get(/^ep_gw_source_bytes_in_total\{topic="[^"]*rt-fanout[^"]*"\} (\S+)$/m),
    cells: get(/^ep_gw_state_cells (\S+)$/m),
    rssMb: get(/^process_resident_memory_bytes (\S+)$/m) / 2 ** 20,
    heapMb: get(/^nodejs_heap_size_used_bytes (\S+)$/m) / 2 ** 20,
  };
}

async function main(): Promise<void> {
  const topic = `rt-fanout-${randomBytes(3).toString('hex')}`;
  await createTestTopic(topic, 6);
  const producer = new AggregateProducer(topic);
  await producer.start();
  const now = Date.now();
  const t0 = now - (now % M) - M;
  const tenants = Array.from({ length: TENANTS }, (_, i) => `fanout-${i}`);
  const types = Array.from({ length: TYPES }, (_, i) => `fo.t${i}`);
  let version = 2;
  const started = Date.now();
  for (const tenant of tenants) {
    const recs: AggregateInput[] = [];
    for (const type of types) for (let w = 0; w < MINUTES; w++) recs.push({ tenant_id: tenant, type, window: '1m', window_start: t0 - w * M, window_end: t0 - w * M + M, cnt: 1 + w, sum_value: w, value_cnt: 1, version });
    for (let i = 0; i < recs.length; i += 2_000) await producer.publish(recs.slice(i, i + 2_000));
  }
  const total = TENANTS * TYPES * MINUTES;
  const produceS = (Date.now() - started) / 1000;
  process.stderr.write(`produced ${total} records to ${topic} in ${produceS.toFixed(1)} s\n`);

  const rows: Record<string, unknown>[] = [];
  try {
    for (const n of COUNTS) {
      const gws = Array.from({ length: n }, (_, i) => new GatewayProcess(8135 + i, { GW_INSTANCE_ID: `gw-fo-${i + 1}`, AGGREGATES_TOPIC: topic, GW_ALERTS: 'off', GW_MAX_TYPES_PER_TENANT: String(Math.max(200, TYPES)) }));
      const t = Date.now();
      await Promise.all(gws.map((g) => g.start()));
      await Promise.all(gws.map((g) => g.waitReady(180_000)));
      const allReadyS = (Date.now() - t) / 1000;
      await sleep(1_000);
      const warm = await Promise.all(gws.map((g) => metrics(g.url)));
      // live: LIVE_RPS changed cells a second, spread over the tenants
      const before = warm.map((w) => w.bytesIn);
      let sent = 0;
      const liveStart = Date.now();
      while (Date.now() - liveStart < LIVE_S * 1000) {
        version += 2;
        const recs: AggregateInput[] = [];
        for (let i = 0; i < LIVE_RPS / 4; i++) {
          const tenant = tenants[(sent + i) % TENANTS];
          const type = types[(sent + i) % TYPES];
          recs.push({ tenant_id: tenant, type, window: '1m', window_start: t0, window_end: t0 + M, cnt: version, value_cnt: 1, version });
        }
        sent += recs.length;
        await producer.publish(recs);
        await sleep(250);
      }
      await sleep(2_000);
      const live = await Promise.all(gws.map((g) => metrics(g.url)));
      const liveBytes = live.map((l, i) => (l.bytesIn - before[i]) / LIVE_S);
      const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
      const avg = (xs: number[]) => sum(xs) / xs.length;
      const row = {
        instances: n,
        records: total,
        warmupS_avg: +avg(warm.map((w) => w.warmupS)).toFixed(2),
        warmupS_max: +Math.max(...warm.map((w) => w.warmupS)).toFixed(2),
        allReadyS: +allReadyS.toFixed(1),
        warmupMB_per_instance: +(avg(warm.map((w) => w.bytesIn)) / 2 ** 20).toFixed(1),
        warmupMB_broker_total: +(sum(warm.map((w) => w.bytesIn)) / 2 ** 20).toFixed(1),
        cells_per_instance: Math.round(avg(warm.map((w) => w.cells))),
        rssMB_per_instance: Math.round(avg(live.map((w) => w.rssMb))),
        heapMB_per_instance: Math.round(avg(live.map((w) => w.heapMb))),
        live_records_per_s: Math.round(sent / LIVE_S),
        liveKBps_per_instance: +(avg(liveBytes) / 1024).toFixed(1),
        liveKBps_broker_total: +(sum(liveBytes) / 1024).toFixed(1),
      };
      rows.push(row);
      process.stderr.write(`${JSON.stringify(row)}\n`);
      await Promise.all(gws.map((g) => g.stop()));
    }
  } finally {
    await producer.stop();
    await deleteTestTopic(topic);
  }
  const out = resolve(import.meta.dirname, '../../../docs/generated/realtime-fanout.json');
  writeFileSync(out, `${JSON.stringify({ generated_by: 'make realtime-fanout (tests/realtime/test/fanout.bench-spec.ts)', date: new Date().toISOString(), params: { tenants: TENANTS, types: TYPES, minutes: MINUTES, records: total, partitions: 6, live_rps: LIVE_RPS, live_s: LIVE_S, produce_s: +produceS.toFixed(1) }, rows }, null, 2)}\n`);
  process.stderr.write(`wrote ${out}\n`);
}

it('fan-out cost with 1, 2 and 4 instances', main, 30 * 60_000);

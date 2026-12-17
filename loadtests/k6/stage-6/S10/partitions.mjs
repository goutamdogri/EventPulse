// S10 part "partitions": add partitions to a live topic and watch what happens to keys.
//
//   node partitions.mjs --rep <n> --out <result.json>
//
// 1. Creates topic s10-parts-<rand> with FROM partitions (RF 3).
// 2. A producer (the KafkaJS-compatible client EventPulse uses, default partitioner murmur2_random) sends RATE msgs/s
//    round-robin over KEYS keys; each message carries {key, seq} with seq counting up per key.
// 3. A consumer (new group, from the beginning) starts CONSUMER_DELAY_S later, so it has a backlog to work through.
// 4. At ALTER_AT_S the topic grows to TO partitions (kafka-topics.sh --alter inside a broker container).
// 5. Production runs until DURATION_S, the consumer until it has every message (or DRAIN_S more).
// Result: keys whose partition changed (vs the theory 1 - FROM/TO for murmur2 mod), when the producer first used a new
// partition, when the consumer first received from one, per-key ordering violations as the consumer saw them (a seq
// lower than one already received for that key), the keys affected, and messages lost / duplicated.
// Env: KAFKA_BROKERS (localhost:9092,9094,9096), FROM (4), TO (8), KEYS (200), RATE (2000), DURATION_S (60),
//      ALTER_AT_S (20), CONSUMER_DELAY_S (30: after the alter, so old and new partitions both hold unread data), DRAIN_S (60), METADATA_REFRESH_MS (5000), TEXTFILE.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { renameSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../../..");
const { createKafka, loadKafkaClientConfig } = await import(pathToFileURL(resolve(REPO, "packages/kafka-config/dist/index.js")).href);

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const REP = Number(arg("rep", 1)), OUT = arg("out", "");
const E = process.env, num = (k, d) => Number(E[k] ?? d);
const FROM = num("FROM", 4), TO = num("TO", 8), KEYS = num("KEYS", 200), RATE = num("RATE", 2000);
const DURATION_S = num("DURATION_S", 60), ALTER_AT_S = num("ALTER_AT_S", 20), CONSUMER_DELAY_S = num("CONSUMER_DELAY_S", 30);
const DRAIN_S = num("DRAIN_S", 60), REFRESH_MS = num("METADATA_REFRESH_MS", 5000);
const TEXTFILE = E.TEXTFILE ?? "";
const TOPIC = `s10-parts-${REP}-${randomUUID().slice(0, 6)}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (s) => process.stderr.write(`[s10 partitions ${new Date().toISOString().slice(11, 19)}] ${s}\n`);

const broker = () => execFileSync("docker", ["ps", "--format", "{{.Names}}"]).toString().split("\n").filter((n) => /^ep-kafka\d+$/.test(n)).sort()[0];
const kt = (...a) => execFileSync("timeout", ["60", "docker", "exec", broker() ?? (() => { throw new Error("no Kafka broker container ep-kafkaN running (make up)"); })(), "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:19092", ...a]).toString();

const kafka = createKafka({ ...loadKafkaClientConfig(process.env, "s10-partitions"), logLevel: "error" });
const result = { testid: `s10-partitions-n${REP}`, phase: "partitions", from: FROM, to: TO, keys: KEYS, rate: RATE, topic: TOPIC };
let verdict = "ok";
const t0 = Date.now();
const rel = (t) => (t === null ? null : Math.round((t - t0 - ALTER_AT_S * 1000) / 100) / 10); // seconds after the alter

// what was produced (acked) and received
const sent = new Map(); // key -> last seq sent
const partBefore = new Map(), partAfter = new Map(); // key -> partition seen by the consumer before / after the alter
let produced = 0, received = 0, dup = 0, violations = 0, firstNewProducedAt = null, firstNewReceivedAt = null, alteredAt = null;
const lastSeq = new Map(), seenSeqs = new Map(), violatedKeys = new Set();
const perPartition = new Map();

function writeProm() {
  if (!TEXTFILE) return;
  const lines = ["# TYPE ep_s10_part_messages_total counter"];
  for (const [p, n] of perPartition) lines.push(`ep_s10_part_messages_total{partition="${p}"} ${n}`);
  lines.push("# TYPE ep_s10_part_violations_total counter", `ep_s10_part_violations_total ${violations}`);
  lines.push("# TYPE ep_s10_part_received_total counter", `ep_s10_part_received_total ${received}`);
  lines.push("# TYPE ep_s10_part_produced_total counter", `ep_s10_part_produced_total ${produced}`);
  try { writeFileSync(`${TEXTFILE}.tmp`, `${lines.join("\n")}\n`); renameSync(`${TEXTFILE}.tmp`, TEXTFILE); } catch { /* best effort */ }
}

let producer, consumer, promTimer;
try {
  kt("--create", "--topic", TOPIC, "--partitions", String(FROM), "--replication-factor", "3", "--config", "min.insync.replicas=2", "--config", "retention.ms=3600000");
  log(`topic ${TOPIC} with ${FROM} partitions`);
  producer = kafka.producer({ kafkaJS: { acks: -1, idempotent: true }, "linger.ms": 5, "topic.metadata.refresh.interval.ms": REFRESH_MS });
  await producer.connect();
  consumer = kafka.consumer({ kafkaJS: { groupId: `s10-parts-${randomUUID().slice(0, 8)}`, fromBeginning: true }, "topic.metadata.refresh.interval.ms": REFRESH_MS });
  promTimer = setInterval(writeProm, 1000);

  // the consumer, started after a delay so it works through a backlog
  const consumerStart = (async () => {
    await sleep(CONSUMER_DELAY_S * 1000);
    await consumer.connect();
    await consumer.subscribe({ topics: [TOPIC] });
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        const { key, seq } = JSON.parse(message.value.toString());
        received++;
        perPartition.set(partition, (perPartition.get(partition) ?? 0) + 1);
        const seen = seenSeqs.get(key) ?? new Set();
        if (seen.has(seq)) { dup++; return; }
        seen.add(seq); seenSeqs.set(key, seen);
        const last = lastSeq.get(key) ?? -1;
        if (seq < last) { violations++; violatedKeys.add(key); } else lastSeq.set(key, seq);
        if (partition >= FROM) { if (firstNewReceivedAt === null) firstNewReceivedAt = Date.now(); partAfter.set(key, partition); }
        else if (alteredAt === null || Number(message.timestamp) < alteredAt) partBefore.set(key, partition);
        else if (!partAfter.has(key)) partAfter.set(key, partition);
      },
    });
  })();

  // the producer: RATE msgs/s in 50 ms ticks, round robin over the keys
  const perTick = Math.max(1, Math.round(RATE / 20));
  let i = 0;
  while (Date.now() - t0 < DURATION_S * 1000) {
    if (alteredAt === null && Date.now() - t0 >= ALTER_AT_S * 1000) {
      kt("--alter", "--topic", TOPIC, "--partitions", String(TO));
      alteredAt = Date.now();
      log(`altered to ${TO} partitions`);
    }
    const tick = Date.now();
    const messages = [];
    for (let j = 0; j < perTick; j++, i++) {
      const key = `k${i % KEYS}`;
      const seq = (sent.get(key) ?? -1) + 1;
      sent.set(key, seq);
      messages.push({ key, value: JSON.stringify({ key, seq }) });
    }
    const md = await producer.send({ topic: TOPIC, messages });
    produced += messages.length;
    if (firstNewProducedAt === null && md.some((r) => r.partition >= FROM)) firstNewProducedAt = Date.now();
    const wait = 50 - (Date.now() - tick);
    if (wait > 0) await sleep(wait);
  }
  log(`produced ${produced}; draining the consumer`);
  await consumerStart;
  const until = Date.now() + DRAIN_S * 1000;
  while (received - dup < produced && Date.now() < until) await sleep(200);
  writeProm();

  const moved = [...partAfter].filter(([k, p]) => partBefore.has(k) && partBefore.get(k) !== p).length;
  const both = [...partAfter.keys()].filter((k) => partBefore.has(k)).length;
  let lost = 0;
  for (const [k, last] of sent) { const s = seenSeqs.get(k) ?? new Set(); for (let x = 0; x <= last; x++) if (!s.has(x)) lost++; }
  Object.assign(result, {
    produced, received, lost, duplicated: dup,
    keys_compared: both, keys_moved: moved, moved_fraction: both ? Math.round((moved / both) * 1000) / 1000 : null,
    moved_theory: Math.round((1 - FROM / TO) * 1000) / 1000,
    producer_new_partition_after_s: rel(firstNewProducedAt), consumer_new_partition_after_s: rel(firstNewReceivedAt),
    ordering_violations: violations, keys_with_violations: violatedKeys.size,
    partitions_used: perPartition.size,
    max_partition_share: received ? Math.round((Math.max(...perPartition.values()) / received) * 1000) / 1000 : null,
  });
  if (received - dup < produced) verdict = "NOT_DRAINED";
} catch (e) {
  verdict = "DRIVER_ERROR";
  result.error = String(e.message).slice(0, 200);
  log(`error: ${e.stack}`);
} finally {
  clearInterval(promTimer);
  await consumer?.disconnect().catch(() => undefined);
  await producer?.disconnect().catch(() => undefined);
  try { kt("--delete", "--topic", TOPIC); } catch { /* best effort */ }
}
const KEYS_OUT = ["testid", "phase", "from", "to", "keys", "rate", "produced", "received", "lost", "duplicated", "keys_compared", "keys_moved",
  "moved_fraction", "moved_theory", "producer_new_partition_after_s", "consumer_new_partition_after_s", "ordering_violations",
  "keys_with_violations", "partitions_used", "max_partition_share", "topic", "error", "verdict"];
result.verdict = verdict;
const line = JSON.stringify(Object.fromEntries(KEYS_OUT.map((k) => [k, result[k] ?? null])));
if (OUT) writeFileSync(OUT, `${line}\n`);
process.stdout.write(`${line}\n`);
process.exit(verdict === "DRIVER_ERROR" ? 1 : 0);

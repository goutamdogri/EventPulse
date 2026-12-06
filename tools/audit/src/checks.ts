// Reconciliation rules (S2-F7, extended for Stage 3 S3-F3, moved to ClickHouse in S4-F9). Pure: unit-tested with
// fixtures, no I/O.
//
// Stage 3 vocabulary: "accepted" = DISTINCT events that got a 202 (k6 unique_202; a resend with the same key that
// gets the replayed 202 is not a second event). Falls back to the 202 count for a Stage 2 k6 summary.
//
//   A  sent >= 202s (k6)                                               harness bug          CRITICAL (numbers invalid)
//   B  202s == delta API acked counter - other traffic + delta        lost responses/bug   CRITICAL
//      replayed 202s (other traffic: events of other tenants stored
//      with received_at during the run, e.g. the freshness prober)
//   C  delta Kafka end offsets >= accepted                             acked but NOT in log CRITICAL (loss)
//   D  delta Kafka end offsets - accepted - other traffic = extra      reported (resends past API dedup, failed batches,
//      copies in the log                                               injected records)
//   E  distinct events (run, FINAL) == accepted - dlq_run          below: acked but missing from ClickHouse CRITICAL
//                                                                      (only once drained; before that it is "not final")
//                                                                      above: 503 but stored (expected), reported
//   F  sink processes (sink-clickhouse, role raw): rows written,      reported (counters reset on a restart: best effort)
//      dead letters, rows dropped by their batch token
//   G  duplicates absorbed, where: extra copies in the committed log  reported, never hidden
//      range (resends past API dedup, replays; conflicting content
//      among them), rows dropped by token (re-read batches), copies of
//      the run's events stored and not merged yet (FINAL hides them)
//   H  log start offset moved during the run (retention deleted data)  reported
//   I  group lag at the end == 0                                       otherwise NOT DRAINED (exit 2)
//   J  every record the group committed is accounted for, read back   missing != 0 once drained: CRITICAL (a committed
//      from the log: committed = first copies stored (FINAL) + extra   record is neither stored nor dead-lettered: loss)
//      copies + dead-lettered (dlq_meta by source offset) + missing,   range not fully readable (retention, size): skipped
//      and missing ("unexplained difference") must be 0
//   K  API idempotency (replayed, in progress, key reused, fail open)  reported; fail_open / fail_closed are findings
//   L  outbox lag at the end (S3-F4): unpublished rows, oldest age    reported; a row older than OUTBOX_LAG_FINDING_S
//                                                                      (60 s) is a finding (relay stuck or Kafka down)
//   M  aggregates (S4-F9): Path B == the SQL reference over events_raw reported (a finding when different: the
//      for the run's tenants and time range, every window spec         processor is behind or stopped, or a Path B bug)
//
// Exit code: 1 if a critical check failed, else 2 if not drained, else 0.

import type { AuditResult, Check, IdemCounts, K6Summary, LogScan, RunFacts, SinkStats, Snapshot } from './types.ts';

/** An unpublished outbox row older than this at the end of a run is a finding (check L). */
export const OUTBOX_LAG_FINDING_S = 60;

const sumHigh = (s: Snapshot['raw']) => s.reduce((a, p) => a + p.high, 0);

export function evaluate(start: Snapshot, end: Snapshot, k6: K6Summary | null, facts: RunFacts): AuditResult {
  const checks: Check[] = [];
  const findings: string[] = [];
  const add = (c: Check) => {
    checks.push(c);
    if (c.status === 'finding' || c.status === 'fail' || c.status === 'not_drained') findings.push(`${c.id}: ${c.detail}`);
  };
  const elapsedS = (Date.parse(end.taken_at) - Date.parse(start.taken_at)) / 1000;

  // --- Kafka deltas ----------------------------------------------------------------------------------------------
  const startHigh = sumHigh(start.raw);
  const endHigh = sumHigh(end.raw);
  const topicReset = endHigh < startHigh || end.raw.length !== start.raw.length;
  const deltaRaw = topicReset ? null : endHigh - startHigh;
  const acked = k6?.by_status['202'] ?? null;
  const accepted = k6 ? (k6.unique_202 ?? k6.by_status['202']) : null;
  const idem = idemDelta(start, end);
  const other = facts.other_traffic ?? null;
  const otherN = other?.rows ?? 0;
  const otherText = other && other.rows > 0 ? ` (other traffic: ${Object.entries(other.by_tenant).map(([t, n]) => `${t} ${n}`).join(', ')})` : '';

  // A
  if (!k6) add({ id: 'A', title: 'sent >= acknowledged (k6)', status: 'skipped', critical: true, detail: 'no k6 summary for this run' });
  else if (k6.sent >= k6.by_status['202'])
    add({ id: 'A', title: 'sent >= acknowledged (k6)', status: 'ok', critical: true, detail: `${k6.sent} >= ${k6.by_status['202']}` });
  else add({ id: 'A', title: 'sent >= acknowledged (k6)', status: 'fail', critical: true, detail: `harness bug: sent ${k6.sent} < 202s ${k6.by_status['202']}` });

  // B
  let deltaApiAcked: number | null = null;
  if (acked === null) add({ id: 'B', title: '202s == API acked counter', status: 'skipped', critical: true, detail: 'no k6 summary' });
  else if (!start.api || !end.api) add({ id: 'B', title: '202s == API acked counter', status: 'skipped', critical: true, detail: 'API /debug/stats not reachable at start or end' });
  else if (end.api.uptime_s + 2 < elapsedS)
    add({ id: 'B', title: '202s == API acked counter', status: 'skipped', critical: true, detail: `API restarted during the run (uptime ${end.api.uptime_s}s < ${elapsedS.toFixed(0)}s): its counters reset` });
  else {
    deltaApiAcked = end.api.acked - start.api.acked;
    // A replayed 202 (same key, already done) produces nothing, so it is not in the acked counter.
    const replayed = idem?.replayed ?? 0;
    const rhs = `${deltaApiAcked} acked${otherN ? ` - ${otherN} other traffic` : ''}${replayed ? ` + ${replayed} replayed` : ''}${otherText}`;
    if (deltaApiAcked - otherN + replayed === acked) add({ id: 'B', title: '202s == API acked counter (+ replayed)', status: 'ok', critical: true, detail: `${acked} == ${rhs}` });
    else
      add({
        id: 'B',
        title: '202s == API acked counter (+ replayed)',
        status: 'fail',
        critical: true,
        detail: `k6 saw ${acked} x 202 but the API counted ${rhs} (lost responses, other traffic during the run, or a counting bug)`,
      });
  }

  // C, D
  if (deltaRaw === null) {
    add({ id: 'C', title: 'Kafka records >= acknowledged', status: 'fail', critical: true, detail: `${start.topic} end offsets went backwards or partitions changed (topic recreated during the run?)` });
  } else if (accepted === null) {
    add({ id: 'C', title: 'Kafka records >= accepted events', status: 'skipped', critical: true, detail: 'no k6 summary' });
  } else if (deltaRaw >= accepted) {
    add({ id: 'C', title: 'Kafka records >= accepted events', status: 'ok', critical: true, detail: `${deltaRaw} >= ${accepted}` });
    const extra = deltaRaw - accepted - otherN;
    add({
      id: 'D',
      title: 'extra copies in the log',
      status: extra > 0 ? 'finding' : 'ok',
      critical: false,
      detail:
        extra > 0
          ? `${extra} record(s) beyond one per accepted event and other traffic (resends that passed API dedup, failed/timed-out batches, or records written by other producers such as injected poison); the sink absorbs them (G, J)${otherText}`
          : `0${otherText}`,
    });
  } else {
    add({ id: 'C', title: 'Kafka records >= accepted events', status: 'fail', critical: true, detail: `ACKNOWLEDGED BUT NOT IN THE LOG: ${accepted - deltaRaw} (accepted ${accepted}, new records ${deltaRaw})` });
  }

  // E
  if (accepted === null) add({ id: 'E', title: 'rows == acknowledged - DLQ', status: 'skipped', critical: true, detail: 'no k6 summary' });
  else {
    const expected = accepted - facts.dlq_run;
    const rows = facts.rows_distinct;
    if (rows === expected) add({ id: 'E', title: 'rows == acknowledged - DLQ', status: 'ok', critical: true, detail: `${rows} == ${accepted} - ${facts.dlq_run}` });
    else if (rows < expected && !facts.drained)
      // Not drained: the missing rows may still be on their way. Not a false "loss": I reports NOT DRAINED (exit 2).
      add({ id: 'E', title: 'rows == acknowledged - DLQ', status: 'finding', critical: false, detail: `not final: ${expected - rows} acknowledged event(s) not stored YET (sink not drained, lag ${facts.lag_end}); rerun "audit end" later` });
    else if (rows < expected)
      add({ id: 'E', title: 'rows == acknowledged - DLQ', status: 'fail', critical: true, detail: `ACKNOWLEDGED BUT MISSING FROM CLICKHOUSE: ${expected - rows} (expected ${expected}, events under FINAL ${rows})` });
    else
      add({ id: 'E', title: 'rows == acknowledged - DLQ', status: 'finding', critical: false, detail: `${rows - expected} extra row(s): events answered 503 that were written anyway (expected, a client retry with the same event_id stays one row)` });
  }

  // F: the sink processes' own counters (informational: loss is decided by C, E and J, never by these).
  const { perProcess, notes } = sinkDeltas(start.sinks, end.sinks, elapsedS);
  const written = perProcess.reduce((a, c) => a + c.written, 0);
  const sinkDead = perProcess.reduce((a, c) => a + c.dead_letters, 0);
  const tokenDropped = perProcess.reduce((a, c) => a + c.token_dropped_rows, 0);
  if (perProcess.length === 0) add({ id: 'F', title: 'sink counters', status: 'skipped', critical: false, detail: 'no sink-clickhouse /debug/stats reachable at the end' });
  else
    add({
      id: 'F',
      title: 'sink counters',
      status: 'ok',
      critical: false,
      detail: `${perProcess.length} process(es): rows written ${written}, dead letters ${sinkDead}, rows dropped by their batch token ${tokenDropped}${notes.length ? ` (best effort: ${notes.join('; ')})` : ''}`,
    });

  // G: every duplicate that got past the API, and where it was absorbed.
  const scan: LogScan | null = facts.log ?? null;
  const extra = scan?.complete ? scan.extra_copies : null;
  const conflicts = scan?.complete ? scan.conflicting_copies : null;
  const unmerged = facts.copies_unmerged ?? 0;
  const absorbed = (extra ?? 0) + tokenDropped;
  add({
    id: 'G',
    title: 'duplicates absorbed',
    status: absorbed > 0 || unmerged > 0 || (conflicts ?? 0) > 0 ? 'finding' : 'ok',
    critical: false,
    detail:
      `extra copies in the committed log ${extra ?? 'n/a'} (conflicting content ${conflicts ?? 'n/a'}: the later copy wins under FINAL); ` +
      `rows dropped by their batch token ${tokenDropped} (re-read batches); copies of this run's events stored and not merged yet ${unmerged} (FINAL hides them)` +
      (notes.length ? `; best-effort: ${notes.join('; ')}` : ''),
  });

  // H
  const moved = start.raw
    .map((p) => ({ p: p.partition, d: (end.raw.find((e) => e.partition === p.partition)?.low ?? p.low) - p.low }))
    .filter((x) => x.d > 0);
  add({
    id: 'H',
    title: 'log start offset unchanged (no retention deletes)',
    status: moved.length ? 'finding' : 'ok',
    critical: false,
    detail: moved.length ? `retention deleted ${moved.reduce((a, x) => a + x.d, 0)} record(s) on partition(s) ${moved.map((x) => x.p).join(', ')} during the run` : 'unchanged',
  });

  // I
  add({
    id: 'I',
    title: 'group lag at the end == 0',
    status: facts.drained ? 'ok' : 'not_drained',
    critical: false,
    detail: facts.drained ? `0 (waited ${facts.drain_waited_s}s)` : `lag ${facts.lag_end} after waiting ${facts.drain_waited_s}s: rows may still arrive, E is not final`,
  });

  // J: every record the group committed during the run is accounted for, read back from the log (S4-F9).
  const committedDelta = committedSum(end) - committedSum(start);
  const metaS = start.db.dlq_meta_rows;
  const metaE = end.db.dlq_meta_rows;
  const deadNew = typeof metaS === 'number' && typeof metaE === 'number' ? metaE - metaS : facts.dlq_new_total;
  let unexplained: number | null = null;
  if (!scan || !scan.complete) {
    add({ id: 'J', title: 'every committed record accounted for', status: 'skipped', critical: true, detail: `the committed range was not read back completely${scan?.note ? `: ${scan.note}` : ''}` });
  } else {
    unexplained = scan.missing;
    const formula = `committed ${scan.committed_records} = first copies stored ${scan.first_copies_stored} + extra copies ${scan.extra_copies} + dead-lettered ${scan.dead_lettered} + missing ${scan.missing}`;
    if (scan.missing === 0) add({ id: 'J', title: 'every committed record accounted for', status: 'ok', critical: true, detail: formula });
    else if (!facts.drained)
      add({ id: 'J', title: 'every committed record accounted for', status: 'finding', critical: false, detail: `not final (not drained): ${formula}; e.g. ${scan.missing_sample.join(', ')}` });
    else
      add({ id: 'J', title: 'every committed record accounted for', status: 'fail', critical: true, detail: `UNEXPLAINED DIFFERENCE: ${formula} (committed but neither stored nor dead-lettered), e.g. ${scan.missing_sample.join(', ')}` });
  }

  // K: API-side idempotency (layer 1). Its duplicates never reach Kafka, so they are only visible here.
  if (!idem) add({ id: 'K', title: 'API idempotency', status: 'skipped', critical: false, detail: 'no idempotency counters from the API (Stage 2 API or restarted)' });
  else {
    const degraded = idem.fail_open + idem.fail_closed;
    add({
      id: 'K',
      title: 'API idempotency',
      status: degraded > 0 || idem.payload_mismatch > 0 ? 'finding' : 'ok',
      critical: false,
      detail:
        `new ${idem.new}, replayed ${idem.replayed} (duplicates stopped at the API), in progress ${idem.in_progress} (409), key reused ${idem.payload_mismatch} (422)` +
        (degraded > 0 ? `; REDIS DEGRADED: fail_open ${idem.fail_open} (accepted without dedup), fail_closed ${idem.fail_closed} (503)` : '') +
        (idem.disabled > 0 ? `; disabled ${idem.disabled}` : ''),
    });
  }

  // L: the transactional outbox (tenant config changes) is drained, or at least moving.
  const ob = end.db.outbox;
  if (!ob) add({ id: 'L', title: 'outbox lag', status: 'skipped', critical: false, detail: 'no outbox table (before migration 0008)' });
  else {
    const stuck = ob.unpublished > 0 && (ob.oldest_age_s ?? 0) > OUTBOX_LAG_FINDING_S;
    add({
      id: 'L',
      title: 'outbox lag',
      status: stuck ? 'finding' : 'ok',
      critical: false,
      detail:
        ob.unpublished === 0
          ? '0 unpublished rows'
          : `${ob.unpublished} unpublished row(s), oldest ${Math.round(ob.oldest_age_s ?? 0)} s${stuck ? ': RELAY STUCK OR KAFKA DOWN (docs/runbooks/outbox-stuck.md)' : ''}`,
    });
  }

  // M: the processor's aggregates (Path B) agree with the SQL reference over what was stored.
  const agg = facts.agg;
  if (!agg || agg.status === 'skipped') add({ id: 'M', title: 'aggregates (Path B == reference)', status: 'skipped', critical: false, detail: agg?.detail ?? 'not run' });
  else add({ id: 'M', title: 'aggregates (Path B == reference)', status: agg.status === 'ok' ? 'ok' : 'finding', critical: false, detail: agg.detail });

  if (facts.dlq_new_total > facts.dlq_run) findings.push(`DLQ: ${facts.dlq_new_total - facts.dlq_run} new record(s) not from this run (e.g. injected poison)`);

  const criticalFail = checks.some((c) => c.critical && c.status === 'fail');
  const exit_code: 0 | 1 | 2 = criticalFail ? 1 : facts.drained ? 0 : 2;
  return {
    run_id: facts.run_id,
    result: criticalFail ? 'NOT RECONCILED' : facts.drained ? 'RECONCILED' : 'NOT DRAINED',
    exit_code,
    numbers: {
      elapsed_s: Math.round(elapsedS),
      sent: k6?.sent ?? null,
      acked_202: acked,
      accepted_unique: accepted,
      replayed_202_k6: k6?.replayed_202 ?? null,
      resends_sent: k6?.resends_sent ?? null,
      status_503: k6?.by_status['503'] ?? null,
      status_4xx: k6?.by_status['4xx'] ?? null,
      status_other: k6 ? k6.by_status.other + k6.network_errors : null,
      api_acked_delta: deltaApiAcked,
      kafka_records_delta: deltaRaw,
      written_not_acked: deltaRaw !== null && accepted !== null ? Math.max(0, deltaRaw - accepted - otherN) : null,
      other_traffic: other ? other.rows : null,
      api_new_delta: idem?.new ?? null,
      api_replayed_delta: idem?.replayed ?? null,
      api_in_progress_delta: idem?.in_progress ?? null,
      api_key_reused_delta: idem?.payload_mismatch ?? null,
      api_fail_open_delta: idem?.fail_open ?? null,
      api_fail_closed_delta: idem?.fail_closed ?? null,
      rows_distinct_run: facts.rows_distinct,
      copies_unmerged_run: facts.copies_unmerged ?? null,
      dlq_run: facts.dlq_run,
      dlq_new_total: facts.dlq_new_total,
      sink_written_delta: perProcess.length ? written : null,
      sink_dead_letters_delta: perProcess.length ? sinkDead : null,
      token_dropped_rows: perProcess.length ? tokenDropped : null,
      dead_letters_new: deadNew,
      committed_delta: committedDelta,
      rows_new_total: end.db.rows_final - start.db.rows_final,
      first_copies_stored: scan?.complete ? scan.first_copies_stored : null,
      extra_copies: extra,
      conflicting_copies: conflicts,
      dead_lettered_committed: scan?.complete ? scan.dead_lettered : null,
      unexplained,
      agg_windows: agg?.windows ?? null,
      agg_windows_differing: agg?.differing ?? null,
      lag_end: facts.lag_end,
      freshness_p50_s: facts.freshness_p50_s,
      freshness_p99_s: facts.freshness_p99_s,
    },
    checks,
    findings,
  };
}

/**
 * Per sink process, the counters for this run. A process present at both ends with enough uptime gives a delta. A
 * process that (re)started during the run gives its counters since it started (whatever the process before it
 * counted is lost), so sums are best-effort.
 */
export function sinkDeltas(start: SinkStats[], end: SinkStats[], elapsedS: number) {
  const perProcess: SinkStats[] = [];
  const notes: string[] = [];
  for (const e of end) {
    const s = start.find((x) => x.url === e.url);
    const restarted = !s || e.uptime_s + 2 < elapsedS;
    if (restarted) {
      notes.push(`${e.url} ${s ? 'restarted' : 'started'} during the run: its counters cover only its own lifetime`);
      perProcess.push(e);
    } else {
      perProcess.push({ url: e.url, uptime_s: e.uptime_s, written: e.written - s.written, dead_letters: e.dead_letters - s.dead_letters, token_dropped_rows: e.token_dropped_rows - s.token_dropped_rows });
    }
  }
  for (const s of start) if (!end.find((e) => e.url === s.url)) notes.push(`${s.url} was gone at the end: its counters are lost`);
  return { perProcess, notes };
}

/** One record of the committed range, decoded (no key when it could not be decoded). */
export interface ScannedRecord {
  partition: number;
  offset: number;
  tenant?: string;
  eventId?: string;
  /** Content hash of the event (packages/idempotency), to tell an exact copy from a conflicting one. */
  content?: string;
  occurredAt?: string;
}

/**
 * Check J's arithmetic: each committed record is dead-lettered (its source offset has a dlq_meta row), or its key is
 * stored (the first record of the key in the range is "the" copy, every later one an extra copy), or it is missing.
 */
export function classifyRecords(records: readonly ScannedRecord[], stored: ReadonlySet<string>, dead: ReadonlySet<string>) {
  const sorted = [...records].sort((a, b) => a.partition - b.partition || a.offset - b.offset);
  const first = new Map<string, string | undefined>();
  let firstCopies = 0;
  let extra = 0;
  let conflicting = 0;
  let deadLettered = 0;
  let missing = 0;
  const sample: string[] = [];
  for (const r of sorted) {
    if (dead.has(`${r.partition}:${r.offset}`)) {
      deadLettered++;
      continue;
    }
    const key = r.tenant && r.eventId ? `${r.tenant}|${r.eventId}` : undefined;
    if (!key || !stored.has(key)) {
      missing++;
      if (sample.length < 5) sample.push(`${r.partition}:${r.offset} ${key ? key.replace('|', '/') : '(undecodable)'}`);
      continue;
    }
    if (!first.has(key)) {
      first.set(key, r.content);
      firstCopies++;
    } else {
      extra++;
      if (r.content !== first.get(key)) conflicting++;
    }
  }
  return { first_copies_stored: firstCopies, extra_copies: extra, conflicting_copies: conflicting, dead_lettered: deadLettered, missing, missing_sample: sample };
}

/** API idempotency counters for the run; null without them or when the API restarted (counters reset). */
export function idemDelta(start: Snapshot, end: Snapshot): IdemCounts | null {
  const s = start.api?.idem;
  const e = end.api?.idem;
  if (!s || !e || !start.api || !end.api) return null;
  const elapsedS = (Date.parse(end.taken_at) - Date.parse(start.taken_at)) / 1000;
  if (end.api.uptime_s + 2 < elapsedS) return null;
  const out = {} as IdemCounts;
  for (const k of Object.keys(e) as (keyof IdemCounts)[]) out[k] = e[k] - (s[k] ?? 0);
  return out;
}

/** Records the group has processed: committed offset per partition (never committed = the log start). */
export function committedSum(s: Snapshot): number {
  return s.raw.reduce((a, p) => {
    const c = s.committed.find((x) => x.partition === p.partition)?.offset ?? -1;
    return a + (c >= 0 ? c : p.low);
  }, 0);
}

/** Lag summed over partitions: end offset - committed (never committed = everything in the log). */
export function groupLag(raw: Snapshot['raw'], committed: Snapshot['committed']): number {
  return raw.reduce((a, p) => {
    const c = committed.find((x) => x.partition === p.partition)?.offset ?? -1;
    return a + Math.max(0, p.high - (c >= 0 ? c : p.low));
  }, 0);
}

// One-off Path A backfill (S4-F7). A materialized view only sees inserts made AFTER it was created; rows already in
// events_raw are not in its target. This copies them in, ONCE:
//
//   - only events_raw rows with inserted_at < the view's creation time (system.tables metadata_modification_time),
//     i.e. the rows the view never saw;
//   - recorded in path_a_backfills (one row per target): a second run refuses, because the target is additive and a
//     second copy would double every backfilled window. --force exists for a target that was emptied by hand.
//
// Rows of one view-creation instant may be missed or counted twice (inserted_at and the creation time are taken on
// different clocks of the same server, milliseconds apart). Run it before traffic, or accept that edge.
// Like the view itself, it reads events_raw WITHOUT FINAL: Path A semantics (what the view would have aggregated).

import type { Ch } from '@eventpulse/clickhouse';

export interface BackfillTarget {
  view: string;
  target: string;
  windowExpr: string;
}

export const PATH_A_TARGETS: readonly BackfillTarget[] = [
  { view: 'agg_1m_mv', target: 'agg_1m_mv_target', windowExpr: 'toStartOfMinute(occurred_at)' },
  { view: 'agg_1h_mv', target: 'agg_1h_mv_target', windowExpr: 'toStartOfHour(occurred_at)' },
];

const LOG_DDL = `
CREATE TABLE IF NOT EXISTS path_a_backfills (
  target   String,
  cutoff   DateTime64(3, 'UTC'),
  rows     UInt64,
  done_at  DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(done_at)
ORDER BY target`;

export interface BackfillResult {
  target: string;
  cutoff: string;
  rows: number;
  skipped?: string;
}

export async function backfillPathA(ch: Ch, opts: { force?: boolean; log?: (s: string) => void } = {}): Promise<BackfillResult[]> {
  const log = opts.log ?? (() => undefined);
  await ch.command(LOG_DDL);
  const out: BackfillResult[] = [];
  for (const t of PATH_A_TARGETS) {
    const created = await ch.query<{ ts: string }>(
      `SELECT toString(toDateTime64(metadata_modification_time, 3, 'UTC')) AS ts FROM system.tables WHERE database = currentDatabase() AND name = {view:String}`,
      { view: t.view },
    );
    if (created.length === 0) throw new Error(`view ${t.view} does not exist: run make ch-migrate first`);
    const cutoff = created[0].ts;
    const done = await ch.query<{ cutoff: string; rows: string }>('SELECT toString(cutoff) AS cutoff, rows FROM path_a_backfills FINAL WHERE target = {target:String}', { target: t.target });
    if (done.length > 0 && !opts.force) {
      out.push({ target: t.target, cutoff: done[0].cutoff, rows: Number(done[0].rows), skipped: 'already backfilled (a second copy would double the windows; --force to override)' });
      log(`${t.target}: already backfilled up to ${done[0].cutoff} (${done[0].rows} rows), skipped`);
      continue;
    }
    const n = await ch.query<{ n: string }>('SELECT count() AS n FROM events_raw WHERE inserted_at < {cutoff:DateTime64(3)}', { cutoff });
    const rows = Number(n[0].n);
    // windowExpr comes from the constant table above, never from input.
    await ch.command(
      `INSERT INTO ${t.target}
       SELECT tenant_id, type, ${t.windowExpr} AS window_start,
              countState(), countIfState(has_value = 1), sumIfState(value, has_value = 1),
              minIfState(value, has_value = 1), maxIfState(value, has_value = 1), maxState(received_at)
       FROM events_raw WHERE inserted_at < {cutoff:DateTime64(3)}
       GROUP BY tenant_id, type, window_start`,
      { cutoff },
    );
    await ch.insertBatch('path_a_backfills', [{ target: t.target, cutoff, rows }]);
    out.push({ target: t.target, cutoff, rows });
    log(`${t.target}: backfilled ${rows} raw row(s) inserted before ${cutoff}`);
  }
  return out;
}

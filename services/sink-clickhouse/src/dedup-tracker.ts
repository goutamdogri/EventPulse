// Counts this process's INSERT blocks that ClickHouse dropped because of their insert_deduplication_token (S4-F1).
//
// Why from system.query_log: ClickHouse (25.8) answers a deduplicated insert exactly like a stored one (same
// written_rows in the summary), so the insert response cannot tell. The server counts it in the query's
// ProfileEvents['DuplicatedInsertedBlocks']. Every INSERT of this process gets a query_id "<prefix>-<seq>", and this
// tracker counts the queries with that prefix whose block was dropped, and the rows THIS process sent in them. (Not the
// query's written_rows: with materialized views on events_raw it also counts the rows written to their targets.)
//
// It runs behind: query_log is flushed every 2 s (infra/compose/clickhouse/config.d), and it is polled every
// pollMs. Each dropped insert is counted once (its query_id is remembered); the rows come from what this process
// recorded when it sent the insert (the last 20000 inserts; dedup hits are found within seconds).

import { randomUUID } from 'node:crypto';
import type { Ch } from '@eventpulse/clickhouse';
import type { SinkMetrics } from './metrics.js';

export class DedupTracker {
  readonly prefix: string;
  private seq = 0;
  private blocks = 0;
  private rows = 0;
  /** Rows sent per query_id (recent inserts only: a hit is found within seconds). */
  private readonly sent = new Map<string, number>();
  private readonly counted = new Set<string>();
  private static readonly KEEP = 20_000;
  private timer?: NodeJS.Timeout;
  private readonly since = new Date();

  constructor(
    private readonly ch: Ch,
    private readonly metrics: SinkMetrics,
    private readonly role: string,
    private readonly pollMs: number,
  ) {
    this.prefix = `sink-clickhouse-${role}-${randomUUID().slice(0, 8)}`;
  }

  /** query_id for the next INSERT of `rows` rows. */
  nextQueryId = (rows: number): string => {
    const id = `${this.prefix}-${++this.seq}`;
    this.sent.set(id, rows);
    if (this.sent.size > DedupTracker.KEEP) this.sent.delete(this.sent.keys().next().value!);
    return id;
  };

  get totals() {
    return { blocks: this.blocks, rows: this.rows };
  }

  start() {
    if (this.pollMs > 0) this.timer = setInterval(() => void this.poll(), this.pollMs);
  }

  stop() {
    if (this.timer) clearInterval(this.timer);
  }

  async poll(): Promise<void> {
    try {
      const r = await this.ch.query<{ query_id: string }>(
        `SELECT DISTINCT query_id
           FROM system.query_log
          WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND ProfileEvents['DuplicatedInsertedBlocks'] > 0
            AND event_time >= {since:DateTime} AND startsWith(query_id, {prefix:String})`,
        { since: Math.floor(this.since.getTime() / 1000) - 60, prefix: `${this.prefix}-` },
      );
      let blocks = 0;
      let rows = 0;
      for (const { query_id } of r) {
        if (this.counted.has(query_id)) continue;
        this.counted.add(query_id);
        blocks++;
        rows += this.sent.get(query_id) ?? 0;
      }
      if (blocks > 0) this.metrics.dedupTokenHits.labels(this.role).inc(blocks);
      if (rows > 0) this.metrics.rowsDeduplicated.labels(this.role).inc(rows);
      this.blocks += blocks;
      this.rows += rows;
    } catch {
      /* ClickHouse down or no access to system.query_log: try again next poll */
    }
  }
}

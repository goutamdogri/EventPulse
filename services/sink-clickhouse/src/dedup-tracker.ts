// Counts this process's INSERT blocks that ClickHouse dropped because of their insert_deduplication_token (S4-F1).
//
// Why from system.query_log: ClickHouse (25.8) answers a deduplicated insert exactly like a stored one (same
// written_rows in the summary), so the insert response cannot tell. The server counts it in the query's
// ProfileEvents['DuplicatedInsertedBlocks']. Every INSERT of this process gets a query_id "<prefix>-<seq>", and this
// tracker sums, for the queries with that prefix, the blocks and rows that were dropped.
//
// It runs behind: query_log is flushed every 2 s (infra/compose/clickhouse/config.d), and it is polled every
// pollMs. Counters only grow (the totals are recomputed and the positive delta is added).

import { randomUUID } from 'node:crypto';
import type { Ch } from '@eventpulse/clickhouse';
import type { SinkMetrics } from './metrics.js';

export class DedupTracker {
  readonly prefix: string;
  private seq = 0;
  private blocks = 0;
  private rows = 0;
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

  /** query_id for the next INSERT. */
  nextQueryId = (): string => `${this.prefix}-${++this.seq}`;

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
      const r = await this.ch.query<{ blocks: string; rows: string }>(
        `SELECT countIf(ProfileEvents['DuplicatedInsertedBlocks'] > 0) AS blocks,
                sumIf(written_rows, ProfileEvents['DuplicatedInsertedBlocks'] > 0) AS rows
           FROM system.query_log
          WHERE type = 'QueryFinish' AND query_kind = 'Insert'
            AND event_time >= {since:DateTime} AND startsWith(query_id, {prefix:String})`,
        { since: Math.floor(this.since.getTime() / 1000) - 60, prefix: `${this.prefix}-` },
      );
      const blocks = Number(r[0]?.blocks ?? 0);
      const rows = Number(r[0]?.rows ?? 0);
      if (blocks > this.blocks) this.metrics.dedupTokenHits.labels(this.role).inc(blocks - this.blocks);
      if (rows > this.rows) this.metrics.rowsDeduplicated.labels(this.role).inc(rows - this.rows);
      this.blocks = Math.max(this.blocks, blocks);
      this.rows = Math.max(this.rows, rows);
    } catch {
      /* ClickHouse down or no access to system.query_log: try again next poll */
    }
  }
}

// The checkpoint store (S4-F5): Postgres tables processor_checkpoint + processor_state (db/migrations/0009).
//
// write(): ONE transaction, both statements conditional on the previous checkpoint_id (fencing):
//   UPDATE processor_state      ... WHERE processor_id = $id AND partition = $p AND checkpoint_id = $prev
//   -- crash point processor:during-checkpoint (state row written, checkpoint row not, transaction open)
//   UPDATE processor_checkpoint ... WHERE ... AND checkpoint_id = $prev
// The first checkpoint of a partition INSERTs both rows (ON CONFLICT DO NOTHING). 0 rows touched = another instance
// wrote since: ROLLBACK, "fenced". A crash inside the transaction rolls it back: the old pair stays fully visible.
//
// claim(): a new owner bumps checkpoint_id on assignment (same conditional form), so a zombie that still holds the
// old id is the one fenced, never the new owner.

import type { Pool, PoolClient } from 'pg';

export class CorruptCheckpointError extends Error {
  readonly name = 'CorruptCheckpointError';
}

export interface StoredCheckpoint {
  partition: number;
  checkpointId: number;
  offset: string;
  watermarkMs: number | null;
  maxEventTs: number | null;
  idle: boolean;
  owner: string;
  updatedAt: Date;
  format: number;
  sizeBytes: number;
  state: Buffer;
}

export interface CheckpointWrite {
  partition: number;
  /** The checkpoint_id this owner holds (null: none yet, the rows are inserted). */
  prev: number | null;
  next: number;
  offset: string;
  watermarkMs: number | null;
  maxEventTs: number | null;
  idle: boolean;
  owner: string;
  format: number;
  state: Buffer;
}

export interface WatermarkRow {
  partition: number;
  watermarkMs: number | null;
  idle: boolean;
  owner: string;
  checkpointId: number;
  updatedAt: Date;
}

const num = (v: string | number | null) => (v === null ? null : Number(v));

export class CheckpointStore {
  constructor(
    private readonly pool: Pool,
    readonly processorId: string,
    /** Called inside the open transaction between the two updates (the processor:during-checkpoint crash point). */
    private readonly duringWrite: () => void | Promise<void> = () => undefined,
  ) {}

  /** The pair of rows of a partition, or null. One row without the other, or two different ids: corrupt. */
  async load(partition: number): Promise<StoredCheckpoint | null> {
    const r = await this.pool.query(
      `SELECT c.checkpoint_id AS c_id, s.checkpoint_id AS s_id, c.kafka_offset, c.watermark_ms, c.max_event_ts, c.idle, c.owner, c.updated_at,
              s.format, s.size_bytes, s.state
         FROM (SELECT * FROM processor_checkpoint WHERE processor_id = $1 AND partition = $2) c
         FULL JOIN (SELECT * FROM processor_state WHERE processor_id = $1 AND partition = $2) s ON true`,
      [this.processorId, partition],
    );
    if (r.rowCount === 0) return null;
    const x = r.rows[0];
    if (x.c_id === null || x.s_id === null || String(x.c_id) !== String(x.s_id)) {
      throw new CorruptCheckpointError(`${this.processorId} p${partition}: checkpoint_id ${x.c_id} vs state ${x.s_id} (they are written in one transaction: this should be impossible)`);
    }
    return {
      partition,
      checkpointId: Number(x.c_id),
      offset: String(x.kafka_offset),
      watermarkMs: num(x.watermark_ms),
      maxEventTs: num(x.max_event_ts),
      idle: x.idle,
      owner: x.owner,
      updatedAt: x.updated_at,
      format: x.format,
      sizeBytes: x.size_bytes,
      state: x.state,
    };
  }

  /** Take ownership on assignment: checkpoint_id prev -> prev + 1 on both rows. null = someone else moved it (fenced). */
  async claim(partition: number, prev: number, owner: string): Promise<number | null> {
    return this.tx(async (c) => {
      const s = await c.query('UPDATE processor_state SET checkpoint_id = checkpoint_id + 1 WHERE processor_id = $1 AND partition = $2 AND checkpoint_id = $3', [this.processorId, partition, prev]);
      if (s.rowCount !== 1) return null;
      const k = await c.query('UPDATE processor_checkpoint SET checkpoint_id = checkpoint_id + 1, owner = $4, updated_at = now() WHERE processor_id = $1 AND partition = $2 AND checkpoint_id = $3', [
        this.processorId,
        partition,
        prev,
        owner,
      ]);
      return k.rowCount === 1 ? prev + 1 : null;
    });
  }

  /** The fenced transaction (see the header). */
  async write(w: CheckpointWrite): Promise<'ok' | 'fenced'> {
    const r = await this.tx(async (c) => {
      const p = [this.processorId, w.partition];
      const s =
        w.prev === null
          ? await c.query('INSERT INTO processor_state (processor_id, partition, checkpoint_id, format, state, size_bytes) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING', [...p, w.next, w.format, w.state, w.state.length])
          : await c.query('UPDATE processor_state SET checkpoint_id = $3, format = $4, state = $5, size_bytes = $6 WHERE processor_id = $1 AND partition = $2 AND checkpoint_id = $7', [...p, w.next, w.format, w.state, w.state.length, w.prev]);
      if (s.rowCount !== 1) return 'fenced' as const;
      await this.duringWrite();
      const vals = [...p, w.next, w.offset, w.watermarkMs, w.maxEventTs, w.idle, w.owner];
      const k =
        w.prev === null
          ? await c.query(
              'INSERT INTO processor_checkpoint (processor_id, partition, checkpoint_id, kafka_offset, watermark_ms, max_event_ts, idle, owner) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING',
              vals,
            )
          : await c.query(
              'UPDATE processor_checkpoint SET checkpoint_id = $3, kafka_offset = $4, watermark_ms = $5, max_event_ts = $6, idle = $7, owner = $8, updated_at = now() WHERE processor_id = $1 AND partition = $2 AND checkpoint_id = $9',
              [...vals, w.prev],
            );
      return k.rowCount === 1 ? ('ok' as const) : ('fenced' as const);
    });
    return r;
  }

  /** Every partition's last checkpointed watermark (watermark sharing across instances). */
  async watermarks(): Promise<WatermarkRow[]> {
    const r = await this.pool.query('SELECT partition, watermark_ms, idle, owner, checkpoint_id, updated_at FROM processor_checkpoint WHERE processor_id = $1 ORDER BY partition', [this.processorId]);
    return r.rows.map((x) => ({ partition: x.partition, watermarkMs: num(x.watermark_ms), idle: x.idle, owner: x.owner, checkpointId: Number(x.checkpoint_id), updatedAt: x.updated_at }));
  }

  /** Inspection (tools/processor-reset): the checkpoint rows and the state sizes, no blobs. */
  async list(): Promise<(WatermarkRow & { offset: string; maxEventTs: number | null; sizeBytes: number | null; stateCheckpointId: number | null })[]> {
    const r = await this.pool.query(
      `SELECT c.partition, c.checkpoint_id, c.kafka_offset, c.watermark_ms, c.max_event_ts, c.idle, c.owner, c.updated_at, s.size_bytes, s.checkpoint_id AS s_id
         FROM processor_checkpoint c LEFT JOIN processor_state s USING (processor_id, partition)
        WHERE c.processor_id = $1 ORDER BY c.partition`,
      [this.processorId],
    );
    return r.rows.map((x) => ({
      partition: x.partition,
      checkpointId: Number(x.checkpoint_id),
      offset: String(x.kafka_offset),
      watermarkMs: num(x.watermark_ms),
      maxEventTs: num(x.max_event_ts),
      idle: x.idle,
      owner: x.owner,
      updatedAt: x.updated_at,
      sizeBytes: x.size_bytes,
      stateCheckpointId: num(x.s_id),
    }));
  }

  /** Forget every checkpoint of this processor id (a reset: the next start rebuilds from PROCESSOR_START). */
  async deleteAll(): Promise<number> {
    return this.tx(async (c) => {
      await c.query('DELETE FROM processor_state WHERE processor_id = $1', [this.processorId]);
      return (await c.query('DELETE FROM processor_checkpoint WHERE processor_id = $1', [this.processorId])).rowCount ?? 0;
    });
  }

  private async tx<T>(f: (c: PoolClient) => Promise<T>): Promise<T> {
    const c = await this.pool.connect();
    // A connection killed while checked out (pg_terminate_backend, a Postgres restart) emits 'error' on the CLIENT,
    // which the pool's idle handler does not cover: without a listener it would crash the process. The failing query
    // rejects anyway; the transaction is rolled back by the server.
    let broken: Error | undefined;
    const onError = (e: Error) => {
      broken = e;
    };
    c.on('error', onError);
    try {
      await c.query('BEGIN');
      const out = await f(c);
      // A fenced result rolls back whatever the first statement did.
      await c.query(out === 'fenced' || out === null ? 'ROLLBACK' : 'COMMIT');
      return out;
    } catch (e) {
      broken ??= e as Error;
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.off('error', onError);
      c.release(broken); // an error destroys the client instead of returning a dead connection to the pool
    }
  }
}

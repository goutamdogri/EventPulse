// Checkpoint serialization (S4-F5), format 1:
//
//   "EPCK" | u8 format | u32 BE header length | header (JSON) | gzip(body JSON)
//
//   header   { format, processorId, partition, checkpointId, offset, windowsConfigHash, createdAt }: readable without
//            inflating the body (inspection, the config check)
//   body     { engine: EngineSnapshot, clock: { maxEventTs }, outbox: { late, letters } }
//
// JSON cannot carry +-Infinity, NaN, -0 or bytes, so the replacer writes them as {"$ep": "inf" | "-inf" | "nan" | "-0"} and
// {"$ep": "b64", "d": "..."} and the reviver turns them back. Nothing user-controlled is a JSON object at those places
// (payloads travel as strings), so the markers cannot collide with data.
//
// windowsConfigHash covers what gives the state its meaning: the window specs, the allowed lateness and the value
// field. Restoring under a different hash is refused by default (ON_CONFIG_CHANGE=refuse): changing the window config
// is a backfill, not a silent restart.

import { createHash } from 'node:crypto';
import { gunzipSync, gzipSync } from 'node:zlib';
import type { EngineSnapshot, WindowSpec } from '@eventpulse/windowing';
import type { DeadLetter } from '@eventpulse/sink-common';
import type { LateRecord } from '../side-output.js';

export const CHECKPOINT_FORMAT = 1;
const MAGIC = Buffer.from('EPCK', 'ascii');

export class CheckpointFormatError extends Error {
  readonly name = 'CheckpointFormatError';
}

export interface CheckpointHeader {
  format: number;
  processorId: string;
  partition: number;
  checkpointId: number;
  /** Next offset to read: the state reflects every offset below it. */
  offset: string;
  windowsConfigHash: string;
  createdAt: string;
}

export interface CheckpointBody {
  engine: EngineSnapshot;
  clock: { maxEventTs: number };
  /** Produced by merged batches, not acknowledged yet when the checkpoint was taken: published after a restore. */
  outbox: { late: LateRecord[]; letters: DeadLetter[] };
}

export function windowsConfigHash(c: { windows: readonly WindowSpec[]; allowedLatenessMs: number; valueField: string }): string {
  const canon = JSON.stringify({ windows: c.windows.map((w) => [w.name, w.sizeMs, w.slideMs]), allowedLatenessMs: c.allowedLatenessMs, valueField: c.valueField });
  return createHash('sha256').update(canon).digest('hex').slice(0, 16);
}

function replacer(this: Record<string, unknown>, key: string, value: unknown): unknown {
  const raw = this[key]; // before toJSON (Buffer.toJSON already ran on `value`)
  if (Buffer.isBuffer(raw) || raw instanceof Uint8Array) return { $ep: 'b64', d: Buffer.from(raw as Uint8Array).toString('base64') };
  if (typeof value === 'number' && !Number.isFinite(value)) return { $ep: Number.isNaN(value) ? 'nan' : value > 0 ? 'inf' : '-inf' };
  if (Object.is(value, -0)) return { $ep: '-0' };
  return value;
}

function reviver(_key: string, value: unknown): unknown {
  if (value && typeof value === 'object' && !Array.isArray(value) && '$ep' in value) {
    const v = value as { $ep: string; d?: string };
    if (v.$ep === 'inf') return Number.POSITIVE_INFINITY;
    if (v.$ep === '-inf') return Number.NEGATIVE_INFINITY;
    if (v.$ep === 'nan') return Number.NaN;
    if (v.$ep === '-0') return -0;
    if (v.$ep === 'b64') return Buffer.from(v.d ?? '', 'base64');
  }
  return value;
}

export const toJson = (x: unknown) => JSON.stringify(x, replacer);
export const fromJson = <T>(s: string): T => JSON.parse(s, reviver) as T;

export function encodeCheckpoint(header: Omit<CheckpointHeader, 'format'>, body: CheckpointBody): Buffer {
  const h = Buffer.from(JSON.stringify({ format: CHECKPOINT_FORMAT, ...header }), 'utf8');
  const len = Buffer.alloc(4);
  len.writeUInt32BE(h.length);
  return Buffer.concat([MAGIC, Buffer.from([CHECKPOINT_FORMAT]), len, h, gzipSync(Buffer.from(toJson(body), 'utf8'), { level: 6 })]);
}

/** Only the header (cheap: no inflate). */
export function decodeHeader(buf: Buffer): CheckpointHeader {
  if (buf.length < 9 || !buf.subarray(0, 4).equals(MAGIC)) throw new CheckpointFormatError('not a checkpoint (bad magic)');
  const format = buf[4];
  if (format !== CHECKPOINT_FORMAT) throw new CheckpointFormatError(`checkpoint format ${format} is not supported (this build reads ${CHECKPOINT_FORMAT})`);
  const len = buf.readUInt32BE(5);
  if (9 + len > buf.length) throw new CheckpointFormatError('truncated checkpoint header');
  return JSON.parse(buf.subarray(9, 9 + len).toString('utf8')) as CheckpointHeader;
}

export function decodeCheckpoint(buf: Buffer): { header: CheckpointHeader; body: CheckpointBody } {
  const header = decodeHeader(buf);
  const start = 9 + buf.readUInt32BE(5);
  let text: string;
  try {
    text = gunzipSync(buf.subarray(start)).toString('utf8');
  } catch (e) {
    throw new CheckpointFormatError(`corrupt checkpoint body: ${(e as Error).message}`);
  }
  return { header, body: fromJson<CheckpointBody>(text) };
}

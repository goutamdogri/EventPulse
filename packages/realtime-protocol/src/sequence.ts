// Sequencing (plan step 5.1), shared by the gateway, the test clients and the dashboard so all three use the one
// tested rule.
//
// Per subscription, `seq` starts at 1 with the snapshot and increases by exactly 1 per frame of that subscription
// (snapshot, update, resync). A client keeps the last seq it applied:
//
//   snapshot          always a new base: apply, last = seq (whatever last was), not resyncing any more
//   resync            the server says the base is gone: last = seq, resyncing until the snapshot that follows
//   update seq=last+1 apply
//   update seq<=last  duplicate (a replay after resume overlapping what was applied): ignore
//   update seq>last+1 gap: do not apply; send {"type":"resync","sub"} and show the series as resyncing
//   any update while resyncing (or before the first snapshot): ignore, it has no base
//
// `resumed` carries no seq: the frames after it continue the subscription from `from + 1`. When `from` is the client's
// own `last` (it always is for a resume the client asked for), a gap it was waiting on is closed by the replay, so
// onResumed() ends the resyncing state.

export type SeqAction = 'apply' | 'ignore' | 'gap';

export interface SequencedFrame {
  type: string;
  seq?: number;
}

export class SeqTracker {
  /** Last seq applied; undefined before the first snapshot. */
  last: number | undefined;
  /** Waiting for a snapshot (after a gap or a server resync): updates are not applied meanwhile. */
  resyncing = false;

  constructor(last?: number) {
    this.last = last;
  }

  /** What to do with one frame of this subscription. Updates `last` when the frame is to be applied. */
  onFrame(f: SequencedFrame): SeqAction {
    if (typeof f.seq !== 'number') return 'ignore';
    if (f.type === 'snapshot') {
      this.last = f.seq;
      this.resyncing = false;
      return 'apply';
    }
    if (f.type === 'resync') {
      this.last = f.seq;
      this.resyncing = true;
      return 'ignore';
    }
    if (this.last === undefined || this.resyncing) return 'ignore';
    if (f.seq <= this.last) return 'ignore';
    if (f.seq === this.last + 1) {
      this.last = f.seq;
      return 'apply';
    }
    this.resyncing = true;
    return 'gap';
  }

  /** A `resumed {from}` frame: the replay continues from `from + 1`. */
  onResumed(from: number): void {
    if (from === this.last) this.resyncing = false;
  }
}

// --- SSE event ids (step 5.4) ---
// `id: <boot>.<session>.<seq1>,<seq2>,...`: the seq of every subscription of the connection, in `subs` order, so the
// Last-Event-ID that EventSource sends on reconnect describes all of them at once.

export interface EventId {
  boot: string;
  session: string;
  seqs: number[];
}

export const formatEventId = (e: EventId): string => `${e.boot}.${e.session}.${e.seqs.join(',')}`;

/** Never throws on client input: null when the id is not one of ours. */
export function parseEventId(v: unknown): EventId | null {
  if (typeof v !== 'string' || v.length > 2048) return null;
  const m = /^([A-Za-z0-9_-]{1,64})\.([A-Za-z0-9_-]{1,64})\.((?:\d{1,15})(?:,\d{1,15})*)?$/.exec(v);
  const [, boot, session, list] = m ?? [];
  if (!boot || !session) return null;
  const seqs = list ? list.split(',').map(Number) : [];
  return { boot, session, seqs };
}

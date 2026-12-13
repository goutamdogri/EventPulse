// One experiment at a time, and every revert survives the runner (Stage 7 step 10.2): the lock is a ConfigMap
// (default/chaos-lock; `kubectl create` fails when it exists, so taking it is atomic). It holds the run, every
// registered revert (in order) and the operator's notes (`chaos note`). `chaos revert-all` replays its reverts after
// a crash; the lock is removed only when every revert succeeded.
import { hostname } from 'node:os';
import type { Undo } from '../injectors/types.ts';
import { kjson, kubectl } from '../injectors/kube.ts';

const NS = 'default';
const NAME = 'chaos-lock';

export interface LockState {
  run: string;
  experiment: string;
  started: string;
  holder: string;
  undos: Undo[];
  notes: { t: number; human: boolean; text: string }[];
}

export async function acquire(ctx: string, run: string, experiment: string): Promise<void> {
  try {
    await kubectl(ctx, '-n', NS, 'create', 'configmap', NAME, `--from-literal=run=${run}`, `--from-literal=experiment=${experiment}`, `--from-literal=started=${new Date().toISOString()}`, `--from-literal=holder=${hostname()}:${process.pid}`, '--from-literal=undos=[]', '--from-literal=notes=[]');
    await kubectl(ctx, '-n', NS, 'label', 'configmap', NAME, `chaos.eventpulse/run=${run}`);
  } catch (e) {
    if (/AlreadyExists|already exists/.test(String((e as Error).message))) {
      const s = await read(ctx);
      throw new Error(`another experiment holds the lock: ${s?.experiment} (run ${s?.run}, ${s?.holder}, since ${s?.started}). If it is dead: chaos revert-all`);
    }
    throw e;
  }
}

export async function read(ctx: string): Promise<LockState | null> {
  const cm = await kjson(ctx, '-n', NS, 'get', 'configmap', NAME).catch(() => null);
  if (!cm) return null;
  const d = cm.data ?? {};
  return { run: d.run, experiment: d.experiment, started: d.started, holder: d.holder, undos: JSON.parse(d.undos ?? '[]'), notes: JSON.parse(d.notes ?? '[]') };
}

async function patch(ctx: string, data: Record<string, string>): Promise<void> {
  await kubectl(ctx, '-n', NS, 'patch', 'configmap', NAME, '--type', 'merge', '-p', JSON.stringify({ data }));
}
export async function saveUndos(ctx: string, undos: Undo[]): Promise<void> {
  await patch(ctx, { undos: JSON.stringify(undos) });
}
export async function note(ctx: string, text: string, human: boolean): Promise<LockState> {
  const s = await read(ctx);
  if (!s) throw new Error('no experiment is running (no chaos-lock)');
  s.notes.push({ t: Date.now(), human, text });
  await patch(ctx, { notes: JSON.stringify(s.notes) });
  return s;
}
export async function release(ctx: string): Promise<void> {
  await kubectl(ctx, '-n', NS, 'delete', 'configmap', NAME, '--ignore-not-found');
}

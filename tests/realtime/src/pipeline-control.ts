// Pausing a service of the running stack (make up) without losing anything: SIGSTOP freezes the process (it reads,
// writes and emits nothing; its sockets stay open), SIGCONT lets it go on exactly where it was. The way the step 6
// suites "stop the processor" and see the pipeline stall, then recover, without a restart or a rebuild of state.
// Only for processes make up started (their pid files in .run/); every pause is undone by resumeAll(), also on exit.

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const RUN = resolve(import.meta.dirname, '../../../.run');
const paused = new Set<number>();

export function servicePid(name: string): number {
  const pid = Number(readFileSync(resolve(RUN, `${name}.pid`), 'utf8').trim());
  process.kill(pid, 0); // throws when it is not running
  return pid;
}

export function pauseService(name: string): void {
  const pid = servicePid(name);
  process.kill(pid, 'SIGSTOP');
  paused.add(pid);
}

export function resumeService(name: string): void {
  const pid = servicePid(name);
  process.kill(pid, 'SIGCONT');
  paused.delete(pid);
}

export function resumeAll(): void {
  for (const pid of paused) {
    try {
      process.kill(pid, 'SIGCONT');
    } catch {
      /* gone */
    }
  }
  paused.clear();
}

process.once('exit', resumeAll);

// A gateway process of the test's own (services/realtime-gateway/dist/main.js, built by make up / make gw-up), with
// env overrides on top of services/realtime-gateway/.env: a private aggregates topic, another port and instance id,
// so a suite can restart it, slow it down or point it elsewhere without touching the gateway of make up.

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';

const ROOT = resolve(import.meta.dirname, '../../..');
const GW_DIR = resolve(ROOT, 'services/realtime-gateway');

export class GatewayProcess {
  private child: ChildProcess | null = null;
  readonly log: string[] = [];

  constructor(
    readonly port: number,
    readonly env: Record<string, string>,
  ) {}

  get url(): string {
    return `http://localhost:${this.port}`;
  }

  /** Spawns the process and resolves once it listens (not necessarily ready). */
  async start(): Promise<void> {
    const main = resolve(GW_DIR, 'dist/main.js');
    if (!existsSync(main)) throw new Error(`${main} missing: build the gateway first (make gw-up or pnpm --filter @eventpulse/realtime-gateway build)`);
    const envFile = resolve(GW_DIR, '.env');
    this.child = spawn(process.execPath, [...(existsSync(envFile) ? [`--env-file=${envFile}`] : []), main], {
      cwd: GW_DIR,
      // no drain unless the suite asks for one (step 8): a stop is then quick
      env: { ...process.env, PORT: String(this.port), LOG_LEVEL: 'info', GW_DRAIN_GRACE_MS: '0', GW_DRAIN_MS: '0', ...this.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const keep = (b: Buffer) => this.log.push(...b.toString().split('\n').filter(Boolean));
    this.child.stdout!.on('data', keep);
    this.child.stderr!.on('data', keep);
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      if (this.child.exitCode !== null) throw new Error(`gateway exited ${this.child.exitCode}: ${this.log.slice(-5).join('\n')}`);
      try {
        if ((await fetch(`${this.url}/healthz`)).ok) return;
      } catch {
        /* not listening yet */
      }
      await new Promise((r) => setTimeout(r, 25));
    }
    throw new Error('gateway did not listen within 15 s');
  }

  async waitReady(timeoutMs = 60_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        if ((await fetch(`${this.url}/readyz`)).status === 200) return;
      } catch {
        /* restarting */
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error(`gateway not ready within ${timeoutMs} ms: ${this.log.slice(-5).join('\n')}`);
  }

  /** SIGSTOP / SIGCONT: a frozen gateway sends nothing and keeps its sockets open (a dead peer, no close). */
  signal(sig: 'SIGSTOP' | 'SIGCONT'): void {
    this.child?.kill(sig);
  }

  /**
   * SIGTERM, then SIGKILL after waitMs (a drain takes GW_DRAIN_GRACE_MS + GW_DRAIN_MS: pass more). Resolves with the
   * exit code (null: killed, or not running).
   */
  async stop(waitMs = 10_000): Promise<number | null> {
    const c = this.child;
    if (!c || c.exitCode !== null) return c?.exitCode ?? null;
    const exited = new Promise((r) => c.once('exit', r));
    c.kill('SIGCONT'); // in case a test froze it
    c.kill('SIGTERM');
    await Promise.race([exited, new Promise((r) => setTimeout(r, waitMs))]);
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGKILL');
    this.child = null;
    return c.exitCode;
  }
}

/** A fresh topic for one suite (same shape as aggregates.out: compact,delete). */
export async function createTestTopic(name: string, partitions = 3): Promise<void> {
  const admin = createKafka(loadKafkaClientConfig(process.env, 'realtime-tests-admin')).admin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: [{ topic: name, numPartitions: partitions, replicationFactor: 3, configEntries: [{ name: 'cleanup.policy', value: 'compact,delete' }, { name: 'retention.ms', value: String(2 * 86_400_000) }] }] });
  } finally {
    await admin.disconnect();
  }
}

export async function deleteTestTopic(name: string): Promise<void> {
  const admin = createKafka(loadKafkaClientConfig(process.env, 'realtime-tests-admin')).admin();
  await admin.connect();
  try {
    await admin.deleteTopics({ topics: [name] });
  } catch {
    /* best effort */
  } finally {
    await admin.disconnect();
  }
}

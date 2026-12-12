// A service process of the test's own (services/<name>/dist/main.js with its .env, plus overrides), on another port:
// Stage 9 step 7 uses it for an admin-api with the dev SSRF settings (http, any port, loopback) so a test endpoint can
// point at the local webhook simulator instead of a public host. Stopped by the test; the stack's own process is
// never touched.

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '../../..');

export class ServiceProcess {
  private child: ChildProcess | null = null;
  readonly log: string[] = [];

  constructor(
    readonly service: string,
    readonly port: number,
    readonly env: Record<string, string>,
  ) {}

  get url(): string {
    return `http://localhost:${this.port}`;
  }

  /** Spawns it and resolves once /healthz answers. */
  async start(timeoutMs = 30_000): Promise<void> {
    const dir = resolve(ROOT, 'services', this.service);
    const main = resolve(dir, 'dist/main.js');
    if (!existsSync(main)) throw new Error(`${main} missing: build ${this.service} first (make up builds it)`);
    const envFile = resolve(dir, '.env');
    this.child = spawn(process.execPath, [...(existsSync(envFile) ? [`--env-file=${envFile}`] : []), main], {
      cwd: dir,
      env: { ...process.env, PORT: String(this.port), ...this.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const keep = (b: Buffer) => this.log.push(...b.toString().split('\n').filter(Boolean));
    this.child.stdout!.on('data', keep);
    this.child.stderr!.on('data', keep);
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (this.child.exitCode !== null) throw new Error(`${this.service} exited ${this.child.exitCode}: ${this.log.slice(-5).join('\n')}`);
      try {
        if ((await fetch(`${this.url}/healthz`)).ok) return;
      } catch {
        /* not listening yet */
      }
      await new Promise((r) => setTimeout(r, 50));
    }
    throw new Error(`${this.service} did not listen within ${timeoutMs} ms`);
  }

  async stop(): Promise<void> {
    const c = this.child;
    if (!c || c.exitCode !== null) return;
    const exited = new Promise((r) => c.once('exit', r));
    c.kill('SIGTERM');
    await Promise.race([exited, new Promise((r) => setTimeout(r, 10_000))]);
    if (c.exitCode === null) c.kill('SIGKILL');
    this.child = null;
  }
}

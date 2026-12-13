// Step 9: two data sources as one (aggregates.out and the dev-only synthetic topic). Ready when both are warm; the
// stats of each under its name.

import type { DataSource } from '../gateway.js';

export class MultiSource implements DataSource {
  constructor(private readonly parts: Record<string, DataSource>) {}

  get warmedUp(): boolean {
    return Object.values(this.parts).every((p) => p.warmedUp);
  }

  get warmedAtMs(): number | null {
    let at = 0;
    for (const p of Object.values(this.parts)) {
      if (p.warmedAtMs === null || p.warmedAtMs === undefined) return null;
      at = Math.max(at, p.warmedAtMs);
    }
    return at;
  }

  async start(): Promise<void> {
    await Promise.all(Object.values(this.parts).map((p) => p.start()));
  }

  async stop(): Promise<void> {
    await Promise.all(Object.values(this.parts).map((p) => p.stop()));
  }

  stats(): unknown {
    return Object.fromEntries(Object.entries(this.parts).map(([k, p]) => [k, p.stats()]));
  }
}

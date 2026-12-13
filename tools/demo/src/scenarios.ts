// Step 10.3: the demo scenarios as data. A scenario is a load plan (one k6 run for all of it, tools/demo/k6/ingest.js)
// and a timeline of phases; each phase says what to point at on the dashboard and what to say, and may act on the
// system when it starts (stop a broker, kill the processor, add a toxic) or undo the previous phase's fault.
//
// The chaos here is LOCAL (containers and processes of `make up`). The fault actions go through the Actions interface
// (runner.ts), so Stage 7 can supply pod and broker kills on Kubernetes without changing a scenario.

import type { Actions } from './runner.ts';

export const SCENARIOS = ['steady', 'spike', 'noisy', 'chaos', 'full'] as const;
export type ScenarioName = (typeof SCENARIOS)[number];
export const CHAOS_KINDS = ['broker', 'processor', 'gateway', 'clickhouse-slow'] as const;
export type ChaosKind = (typeof CHAOS_KINDS)[number];

export interface Phase {
  name: string;
  seconds: number;
  /** what the dashboard should show in this phase */
  show: string;
  /** what to say (the narration of the recorded video) */
  say: string;
  /** done when the phase starts, after its marker */
  enter?: (a: Actions) => Promise<void>;
}

export interface LoadPlan {
  /** tenant -> steady events/s */
  tenants: Record<string, number>;
  spike?: { tenant: string; x: number; atS: number; forS: number };
  noisy?: { tenant: string; rate: number; atS: number; forS: number };
}

export interface Scenario {
  name: ScenarioName;
  title: string;
  load: LoadPlan;
  phases: Phase[];
  /** reconcile the run's events against ClickHouse afterwards ("audit shows no loss") */
  audit: boolean;
  /** extra: agg-flood next to the spike (browser smoothness), off by default */
  flood?: { rate: number; spikeX: number; atS: number; forS: number };
}

export interface ScenarioOptions {
  /** smoke test: every phase SHORT_S seconds (10-20 s per phase, plan 10.5) */
  short?: boolean;
  /** steady: how long (300 s) */
  durationS?: number;
  chaos?: ChaosKind;
  /** spike: run agg-flood next to it */
  flood?: boolean;
  steadyRate?: number;
  noisyLimit?: number;
  spikeX?: number;
}

export const SHORT_S = 15;

const ACME = 'demo-acme';
const GLOBEX = 'demo-globex';
const NOISY = 'demo-noisy';

/** The fault of a chaos kind: what it does, and how it is undone. */
export function fault(kind: ChaosKind): { seconds: number; show: string; say: string; start: (a: Actions) => Promise<void>; stop: (a: Actions) => Promise<void> } {
  switch (kind) {
    case 'broker':
      return {
        seconds: 60,
        show: 'ingest keeps accepting (2 of 3 brokers, min.insync 2); the pipeline status may go degraded; no data lost',
        say: 'We stop one of three Kafka brokers under load.',
        start: (a) => a.dockerStop('ep-kafka2'),
        stop: (a) => a.dockerStart('ep-kafka2'),
      };
    case 'processor':
      return {
        seconds: 45,
        show: 'pipeline status stalled, data age climbing, charts marked stale (not shown as live); then catch-up',
        say: 'We kill the stream processor. The dashboard says the data is stale instead of pretending it is live.',
        start: (a) => a.killService('processor'),
        stop: (a) => a.startService('processor'),
      };
    case 'gateway':
      return {
        seconds: 20,
        show: 'clients on gw-1 go offline, reconnect through the edge to gw-2 without a page reload, resync',
        say: 'We SIGKILL one realtime gateway. Its browsers reconnect to the other one by themselves.',
        start: (a) => a.killService('realtime-gateway-1'),
        stop: (a) => a.startService('realtime-gateway-1'),
      };
    case 'clickhouse-slow':
      return {
        seconds: 60,
        show: 'Explore queries slow (2 s latency on ClickHouse through Toxiproxy); live views unaffected',
        say: 'ClickHouse gets slow. Historical queries wait; the live path does not depend on it.',
        start: (a) => a.toxicAdd('ch', 'demo_latency', { latency: 2000, jitter: 200 }),
        stop: (a) => a.toxicRemove('ch', 'demo_latency'),
      };
  }
}

export function buildScenario(name: ScenarioName, o: ScenarioOptions = {}): Scenario {
  const s = (n: number) => (o.short ? SHORT_S : n);
  const steadyRate = o.steadyRate ?? 200;
  const noisyLimit = o.noisyLimit ?? 50;
  const spikeX = o.spikeX ?? 100;
  const base: Record<string, number> = { [ACME]: steadyRate, [GLOBEX]: steadyRate };
  const steady = (n: number, say = 'Three tenants send steady traffic.'): Phase => ({
    name: 'steady',
    seconds: s(n),
    show: 'live per-type throughput of demo-acme and demo-globex, data age about the SLO, pipeline live',
    say,
  });
  switch (name) {
    case 'steady':
      return { name, title: 'Steady load', load: { tenants: base }, audit: false, phases: [steady(o.durationS ?? 300)] };
    case 'spike': {
      const at = s(60);
      const len = s(60);
      return {
        name,
        title: `Spike: demo-acme x${spikeX} for ${len} s`,
        load: { tenants: base, spike: { tenant: ACME, x: spikeX, atS: at, forS: len } },
        audit: false,
        flood: o.flood ? { rate: 2000, spikeX: 100, atS: at, forS: len } : undefined,
        phases: [
          steady(60),
          { name: 'spike', seconds: len, show: 'browser update rate flat (4 Hz), conflation counter rising, "orders spike" PENDING then FIRING', say: `demo-acme's traffic goes up ${spikeX} times. The browser still gets four updates a second.` },
          { name: 'recover', seconds: s(120), show: 'traffic back to steady, the alert RESOLVED, webhook received', say: 'The spike ends; the alert resolves.' },
        ],
      };
    }
    case 'noisy': {
      const rate = noisyLimit * 20;
      return {
        name,
        title: `Noisy tenant: demo-noisy at ${rate}/s (limit ${noisyLimit}/s)`,
        load: { tenants: base, noisy: { tenant: NOISY, rate, atS: s(30), forS: s(120) } },
        audit: false,
        phases: [
          steady(30),
          { name: 'noisy', seconds: s(120), show: "demo-noisy's usage channel: rate_limited (429) climbing, accepted capped at its limit; demo-acme throughput and data age unchanged", say: 'One tenant floods us. It is rate limited; the others do not notice.' },
          { name: 'after', seconds: s(30), show: '429s stop; nothing else moved', say: 'Isolation held.' },
        ],
      };
    }
    case 'chaos': {
      const kind = o.chaos ?? 'broker';
      const f = fault(kind);
      return {
        name,
        title: `Chaos: ${kind}`,
        load: { tenants: base },
        audit: true,
        phases: [
          steady(30),
          { name: `fault:${kind}`, seconds: s(f.seconds), show: f.show, say: f.say, enter: f.start },
          { name: 'recover', seconds: s(90), show: 'status back to live, stale marks gone, reconnected clients resynced; audit after the run', say: 'It recovers on its own, and the audit shows nothing was lost.', enter: f.stop },
        ],
      };
    }
    case 'full': {
      // the 5-minute video order (docs/demo-script.md): steady -> spike -> noisy -> chaos (broker) -> recovery
      const f = fault('broker');
      const t = { steady: s(60), spike: s(60), cool: s(30), noisy: s(60), broker: s(60), rec: s(90) };
      return {
        name,
        title: 'Full demo (video order)',
        load: {
          tenants: base,
          spike: { tenant: ACME, x: spikeX, atS: t.steady, forS: t.spike },
          noisy: { tenant: NOISY, rate: noisyLimit * 20, atS: t.steady + t.spike + t.cool, forS: t.noisy },
        },
        audit: true,
        phases: [
          steady(60, 'This is EventPulse: three tenants, live.'),
          { name: 'spike', seconds: t.spike, show: 'flat browser update rate, conflation rising, alert PENDING -> FIRING', say: `A ${spikeX}x spike on demo-acme.` },
          { name: 'cool-down', seconds: t.cool, show: 'back to steady, alert resolving', say: 'The spike is over.' },
          { name: 'noisy', seconds: t.noisy, show: "demo-noisy's 429s on its usage channel; demo-acme untouched", say: 'A noisy neighbour is rate limited.' },
          { name: 'fault:broker', seconds: t.broker, show: f.show, say: f.say, enter: f.start },
          { name: 'recovery', seconds: t.rec, show: 'live again; audit after the run shows no loss', say: 'Recovery, and the audit.', enter: f.stop },
        ],
      };
    }
  }
}

export const totalSeconds = (sc: Scenario) => sc.phases.reduce((n, p) => n + p.seconds, 0);

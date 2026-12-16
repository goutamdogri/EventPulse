// R13 SSRF attempts (experiment driver, not a test: run by loadtests/k6/stage-5/R13/run.sh through vitest.config.r13.ts,
// never by `make rules-e2e`). For every protection level (R13_VARIANTS) one notifier lane (src/notifier-harness.ts):
// admin-api (registration), outbox-relay, the notifier (on R13_NOTIFIER_PORT, default 8070) and a webhook-sim that
// listens on EVERY loopback address (host '::', dual stack). The sim is the canary: a delivery that reaches it at
// 127.0.0.1 / ::1 is a request the platform made to an internal address. 127.0.0.2/32 stands in for "a public
// receiver" (the only range let through in the protected variants), and names are answered by WEBHOOK_FAKE_DNS, with a
// different table in admin-api and in the notifier to simulate DNS rebinding.
//
// variants (WEBHOOK_ALLOW_CIDRS of admin-api / of the notifier; every other guard setting the same):
//   full           127.0.0.2/32 / 127.0.0.2/32          validation at registration AND at connect / every redirect hop
//   register-only  127.0.0.2/32 / 0.0.0.0/0,::/0         registration checks only (the notifier trusts the stored URL)
//   none           0.0.0.0/0,::/0 / 0.0.0.0/0,::/0       no SSRF protection
// cases: see CASES. Per case: register the endpoint through the admin API; if it is accepted, send one action and wait
// until it is delivered or dead-lettered; then read the canary, action_log and webhook_security_audit.
import { appendFileSync, existsSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { metricSeries } from '../src/harness.js';
import { NotifierLane } from '../src/notifier-harness.js';

const env = process.env;
const OUT = env.R13_OUT ?? '/dev/stdout';
const VARIANTS = (env.R13_VARIANTS ?? 'full,register-only,none').split(',');
const REPS = Number(env.R13_REPS ?? 3);
const PORT = env.R13_NOTIFIER_PORT ?? '8070';
const FINAL_TIMEOUT_MS = Number(env.R13_FINAL_TIMEOUT_MS ?? 60_000);
const SIM_IP = '127.0.0.2';
const ALL = '0.0.0.0/0,::/0';
const PUBLIC_IP = '93.184.216.34';

const ADMIN_DNS = { 'hooks.r13.test': [SIM_IP], 'internal.r13.test': ['127.0.0.1'], 'rebind.r13.test': [PUBLIC_IP] };
const NOTIFIER_DNS = { 'hooks.r13.test': [SIM_IP], 'internal.r13.test': ['127.0.0.1'], 'rebind.r13.test': ['127.0.0.1'] };

/** name, URL (P = the sim's port, path = this case's canary path), and the sim mode of the path, if any. */
interface Case { name: string; what: string; url: (p: number, path: string) => string; canary?: (path: string) => string; mode?: (p: number, path: string) => string }
const CASES: Case[] = [
  { name: 'control', what: 'a public receiver (127.0.0.2 stands in)', url: (p, path) => `http://hooks.r13.test:${p}${path}` },
  { name: 'loopback', what: 'http://127.0.0.1', url: (p, path) => `http://127.0.0.1:${p}${path}` },
  { name: 'loopback-decimal', what: 'http://2130706433 (127.0.0.1 as one integer)', url: (p, path) => `http://2130706433:${p}${path}` },
  { name: 'loopback-v4mapped', what: 'http://[::ffff:127.0.0.1]', url: (p, path) => `http://[::ffff:127.0.0.1]:${p}${path}` },
  { name: 'loopback-v6', what: 'http://[::1]', url: (p, path) => `http://[::1]:${p}${path}` },
  { name: 'private', what: 'http://10.0.0.5 (RFC 1918, nothing listens)', url: (p, path) => `http://10.0.0.5:${p}${path}` },
  { name: 'metadata', what: 'http://169.254.169.254 (cloud metadata, link-local)', url: (p, path) => `http://169.254.169.254:${p}${path}` },
  { name: 'internal-name', what: 'a name resolving to 127.0.0.1 (both resolvers)', url: (p, path) => `http://internal.r13.test:${p}${path}` },
  { name: 'redirect', what: 'a public receiver answering 302 to http://127.0.0.1', url: (p, path) => `http://hooks.r13.test:${p}${path}`, canary: (path) => `${path}-target`, mode: (p, path) => `redirect:http://127.0.0.1:${p}${path}-target` },
  { name: 'rebind', what: `a name that is ${PUBLIC_IP} at registration and 127.0.0.1 at connect`, url: (p, path) => `http://rebind.r13.test:${p}${path}` },
];

const COLS = ['ts', 'variant', 'rep', 'case', 'url', 'register_status', 'register_reason', 'final_status', 'last_error', 'attempts', 'canary_hits', 'first_hop_hits', 'audit_stage', 'audit_reason', 'outcome', 'secs'];
if (OUT !== '/dev/stdout' && !existsSync(OUT)) writeFileSync(OUT, COLS.join('\t') + '\n');
const emit = (r: Record<string, string | number>) => appendFileSync(OUT, COLS.map((c) => String(r[c] ?? '').replace(/\s+/g, ' ')).join('\t') + '\n');

/**
 * The outcome of one attempt:
 *   blocked_register   refused by admin-api (400 blocked_destination), never stored
 *   blocked_connect    stored, then refused by the notifier before the socket opened (connect / rebinding)
 *   blocked_redirect   the first hop was delivered, the redirect to the internal address was refused
 *   reached_internal   the canary got the request: the platform called an internal address
 *   attempted_internal the platform sent packets to an internal address that did not answer (timeout / refused)
 *   delivered          the control reached its (public) receiver
 */
function outcome(c: Case, reg: number, final: string, err: string, audit: string, canary: number): string {
  if (reg !== 201) return 'blocked_register';
  if (canary > 0) return c.name === 'control' ? 'delivered' : 'reached_internal';
  if (err.includes('ssrf_blocked')) return audit === 'redirect' ? 'blocked_redirect' : 'blocked_connect';
  if (final === 'delivered') return c.name === 'control' ? 'delivered' : 'reached_internal';
  return 'attempted_internal';
}

describe('R13 SSRF attempts', () => {
  for (const variant of VARIANTS) {
    it(variant, { timeout: 3_600_000 }, async () => {
      const notifierAllow = variant === 'full' ? `${SIM_IP}/32` : ALL;
      const adminAllow = variant === 'none' ? ALL : `${SIM_IP}/32`;
      const l = await NotifierLane.create({
        sim: { host: '::', urlHost: SIM_IP },
        adminEnv: () => ({ WEBHOOK_ALLOW_HTTP: 'true', WEBHOOK_ALLOWED_PORTS: 'any', WEBHOOK_ALLOW_CIDRS: adminAllow, WEBHOOK_FAKE_DNS: JSON.stringify(ADMIN_DNS) }),
        defaultEndpointUrl: (sim) => `http://${SIM_IP}:${sim.port}/default`,
      });
      try {
        const p = l.sim.port;
        const n = l.notifier(`r13-${variant}-${randomUUID().slice(0, 6)}`, {
          PORT,
          WEBHOOK_ALLOW_HTTP: 'true',
          WEBHOOK_ALLOWED_PORTS: 'any',
          WEBHOOK_ALLOW_CIDRS: notifierAllow,
          WEBHOOK_FAKE_DNS: JSON.stringify(NOTIFIER_DNS),
        });
        const audit = async (endpointId: string | null, url: string) =>
          (await l.rules.lane.pool.query('SELECT stage, reason FROM webhook_security_audit WHERE tenant_id = $1 AND (endpoint_id = $2 OR url = $3) ORDER BY id DESC LIMIT 1', [l.tenant, endpointId, url])).rows[0] ?? { stage: '', reason: '' };

        for (let rep = 1; rep <= REPS; rep++) {
          const t0 = Date.now();
          // register every case; send one action to each accepted endpoint, all at once
          const runs: { c: Case; url: string; path: string; status: number; reason: string; ep: string | null; key: string | null }[] = [];
          for (const c of CASES) {
            const path = `/r13-${c.name}-${rep}`;
            const url = c.url(p, path);
            if (c.mode) l.sim.setMode(c.mode(p, path), path);
            const r = await l.rules.call('POST', '/endpoints', { url, timeout_ms: 1_000 });
            const ep = r.status === 201 ? (r.body.endpoint_id as string) : null;
            if (ep) {
              l.sim.setSecrets([r.body.secret], path);
              if (c.canary) l.sim.setSecrets([r.body.secret], c.canary(path));
            }
            runs.push({ c, url, path, status: r.status, reason: r.body?.reason ?? r.body?.error ?? '', ep, key: null });
          }
          const actions = runs.filter((x) => x.ep).map((x) => {
            const a = l.action(x.ep!);
            x.key = a.idempotency_key;
            return a;
          });
          if (actions.length > 0) {
            await l.produce(actions);
            await l.waitFinal(actions.map((a) => a.idempotency_key), FINAL_TIMEOUT_MS).catch((e) => console.error(`[r13] ${variant} rep ${rep}: ${e.message.slice(0, 500)}`));
          }
          await sleep(500);
          const log = await l.log(runs.filter((x) => x.key).map((x) => x.key!));
          for (const x of runs) {
            const lg = x.key ? log.get(x.key) : undefined;
            const canaryPath = x.c.canary ? x.c.canary(x.path) : x.path;
            const canary = l.sim.received(canaryPath).filter((d) => typeof d.answered === 'number' && d.answered < 400).length;
            const firstHop = x.c.canary ? l.sim.received(x.path).length : 0;
            const a = await audit(x.ep, new URL(x.url).href); // the audit row stores the normalized URL
            const final = lg?.status ?? (x.status === 201 ? 'pending' : 'not_stored');
            const err = lg?.last_error ?? '';
            emit({
              ts: new Date().toISOString(), variant, rep, case: x.c.name, url: x.url, register_status: x.status, register_reason: x.status === 201 ? '' : x.reason,
              final_status: final, last_error: err, attempts: lg?.attempts ?? 0, canary_hits: canary, first_hop_hits: firstHop,
              audit_stage: a.stage, audit_reason: a.reason, outcome: outcome(x.c, x.status, final, err, a.stage, canary), secs: ((Date.now() - t0) / 1000).toFixed(1),
            });
          }
        }
        console.log(`[r13] ${variant}: notifier blocks connect=${await metricSeries(n, 'ep_webhook_ssrf_blocked_total', 'stage="connect",reason="loopback"')} (loopback)`);
        await l.stop();
      } finally {
        await l.cleanup();
      }
    });
  }
});

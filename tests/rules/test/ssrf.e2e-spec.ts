// S5-F9 (step 10), the webhook security suite: SSRF blocks at registration, at a redirect and at connect time (DNS
// rebinding), each one with an audit row and a metric; signed deliveries verified at the receiver, and both secrets
// verifying during a rotation overlap.
//
// No loopback allow list here. The one exception is the webhook-sim itself: it listens on 127.0.0.2, and
// WEBHOOK_ALLOW_CIDRS lets exactly 127.0.0.2/32 through (it stands in for a public receiver). Every blocked target
// below is something else: 127.0.0.1, ::1, 10/8, 169.254.169.254, 192.168/16. Names are answered by WEBHOOK_FAKE_DNS,
// with a DIFFERENT table in each process to simulate rebinding: admin-api (registration) is told
// rebind.example.test is 93.184.216.34 (public); the notifier (connect) is told 127.0.0.1.
import { randomUUID } from 'node:crypto';
import { metricSeries } from '../src/harness.js';
import { NotifierLane } from '../src/notifier-harness.js';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';

const SIM_IP = '127.0.0.2';
const OVERLAP_S = 12;

describe('webhook security (S5-F9)', () => {
  let l: NotifierLane;
  let notifier: NodeProcess;
  const ports = () => `443,8443,${l.sim.port}`;

  beforeAll(async () => {
    l = await NotifierLane.create({
      sim: { urlHost: SIM_IP },
      adminEnv: (sim) => ({
        WEBHOOK_ALLOW_HTTP: 'true', // the sim speaks http; https -> http downgrades are covered by the unit tests
        WEBHOOK_ALLOWED_PORTS: `443,8443,${sim.port}`,
        WEBHOOK_ALLOW_CIDRS: `${SIM_IP}/32`,
        WEBHOOK_SECRET_OVERLAP_S: String(OVERLAP_S),
        WEBHOOK_FAKE_DNS: JSON.stringify({ 'private.example.test': ['192.168.1.10'], 'rebind.example.test': ['93.184.216.34'], 'hooks.example.test': [SIM_IP] }),
      }),
      defaultEndpointUrl: (sim) => `http://${SIM_IP}:${sim.port}/default`,
    });
    notifier = l.notifier(`notifier-ssrf-${randomUUID().slice(0, 6)}`, {
      WEBHOOK_ALLOWED_PORTS: ports(),
      WEBHOOK_ALLOW_CIDRS: `${SIM_IP}/32`,
      WEBHOOK_FAKE_DNS: JSON.stringify({ 'rebind.example.test': ['127.0.0.1'], 'hooks.example.test': [SIM_IP] }),
    });
  }, 180_000);

  afterAll(async () => {
    await l?.cleanup();
  });

  const audits = async () => (await l.rules.lane.tenantPool.query('SELECT stage, url, resolved_ips, reason, endpoint_id FROM webhook_security_audit WHERE tenant_id = $1 ORDER BY id', [l.tenant])).rows;

  it('[G24.register] registration: loopback, private, metadata, IPv6 loopback and a name resolving to a private address are refused, audited and counted', async () => {
    const cases: [string, string, string[]][] = [
      ['https://127.0.0.1/hook', 'loopback', ['127.0.0.1']],
      ['https://10.0.0.5/hook', 'private', ['10.0.0.5']],
      ['https://169.254.169.254/latest/meta-data', 'metadata', ['169.254.169.254']],
      ['https://[::1]/hook', 'loopback', ['::1']],
      ['https://private.example.test/hook', 'private', ['192.168.1.10']],
    ];
    const before = (await audits()).length;
    for (const [url, reason, ips] of cases) {
      const r = await l.rules.call('POST', '/endpoints', { url });
      expect(r.status, url).toBe(400);
      expect(r.body, url).toMatchObject({ error: 'blocked_destination', reason });
    }
    const rows = (await audits()).slice(before);
    expect(rows.map((r) => [r.stage, r.url, r.reason, r.resolved_ips])).toEqual(cases.map(([url, reason, ips]) => ['register', new URL(url).href, reason, ips]));
    for (const reason of ['loopback', 'private', 'metadata']) expect(await metricSeries(l.rules.admin, 'ep_webhook_ssrf_blocked_total', `stage="register",reason="${reason}"`)).toBeGreaterThan(0);
    const n = await l.rules.lane.tenantPool.query("SELECT count(*)::int AS n FROM webhook_endpoints WHERE tenant_id = $1 AND url NOT LIKE 'http://127.0.0.2:%'", [l.tenant]);
    expect(n.rows[0].n).toBe(0);
  });

  it('[G24.redirect] redirect: a validated receiver redirecting to http://127.0.0.1:8090 is blocked at the redirect stage -> DLQ ssrf_blocked, audited', async () => {
    const ep = await l.endpoint('/redir', { url: `http://hooks.example.test:${l.sim.port}/redir` });
    l.sim.setMode('redirect:http://127.0.0.1:8090/', '/redir');
    const a = l.action(ep);
    await l.produce([a]);
    const log = await l.waitFinal([a.idempotency_key]);
    expect(log.get(a.idempotency_key)).toMatchObject({ status: 'dlq', last_error: 'PERMANENT_DELIVERY:ssrf_blocked' });
    expect(l.sim.received('/redir')).toHaveLength(1); // the first hop was delivered to, the second never happened
    const row = (await audits()).find((r) => r.endpoint_id === ep && r.stage === 'redirect');
    expect(row).toMatchObject({ url: 'http://127.0.0.1:8090/', reason: 'loopback', resolved_ips: ['127.0.0.1'] });
    expect(await metricSeries(notifier, 'ep_webhook_ssrf_blocked_total', 'stage="redirect",reason="loopback"')).toBe(1);
  });

  it('[G24.rebinding] DNS rebinding: public at registration, 127.0.0.1 at connect -> blocked at the connect stage, nothing reaches 127.0.0.1', async () => {
    const r = await l.rules.call('POST', '/endpoints', { url: `http://rebind.example.test:${l.sim.port}/rebind` });
    expect(r.status).toBe(201); // admin-api saw 93.184.216.34
    const ep = r.body.endpoint_id;
    const a = l.action(ep);
    await l.produce([a]);
    const log = await l.waitFinal([a.idempotency_key]);
    expect(log.get(a.idempotency_key)).toMatchObject({ status: 'dlq', last_error: 'PERMANENT_DELIVERY:ssrf_blocked', attempts: 1 });
    expect(l.sim.received('/rebind')).toHaveLength(0); // the sim also listens on 127.0.0.1: the socket never got there
    const row = (await audits()).find((x) => x.endpoint_id === ep);
    expect(row).toMatchObject({ stage: 'connect', reason: 'loopback', resolved_ips: ['127.0.0.1'], url: `http://rebind.example.test:${l.sim.port}/rebind` });
    expect(await metricSeries(notifier, 'ep_webhook_ssrf_blocked_total', 'stage="connect",reason="loopback"')).toBe(1);
  });

  it('[G23.signed] signatures: every delivery verifies at the receiver with the endpoint secret; after rotate-secret both secrets verify during the overlap, then only the new one', async () => {
    const ep = await l.endpoint('/signed');
    const oldSecret = l.secrets.get(ep)!;
    const deliver = async () => {
      const a = l.action(ep);
      await l.produce([a]);
      await l.waitFinal([a.idempotency_key]);
      return l.sim.received('/signed').find((d) => d.idempotencyKey === a.idempotency_key)!;
    };
    for (let i = 0; i < 3; i++) expect(await deliver()).toMatchObject({ signature: 'valid', signatureSecretIndex: 0 });

    const rot = await l.rules.call('POST', `/endpoints/${ep}/rotate-secret`);
    expect(rot.status).toBe(200);
    const newSecret = rot.body.secret as string;
    const rotatedAt = Date.now();
    // the notifier reloads the endpoint on config.changed; deliveries then carry two v1= signatures
    l.sim.setSecrets([oldSecret, newSecret], '/signed');
    let d = await deliver();
    for (let i = 0; i < 20 && String(d.headers['x-eventpulse-signature']).split('v1=').length !== 3; i++) {
      await sleep(250);
      d = await deliver();
    }
    expect(String(d.headers['x-eventpulse-signature']).split('v1=')).toHaveLength(3);
    expect(Date.now() - rotatedAt).toBeLessThan(OVERLAP_S * 1000 - 2_000); // still inside the overlap
    l.sim.setSecrets([oldSecret], '/signed'); // a receiver that has not switched yet
    expect(await deliver()).toMatchObject({ signature: 'valid' });
    l.sim.setSecrets([newSecret], '/signed'); // a receiver that already has
    expect(await deliver()).toMatchObject({ signature: 'valid' });

    // overlap over: only the new secret signs, and the row is folded (lazily: by the notifier that saw it end)
    await sleep(Math.max(0, rotatedAt + OVERLAP_S * 1000 + 500 - Date.now()));
    l.sim.setSecrets([oldSecret], '/signed');
    d = await deliver();
    expect(d).toMatchObject({ signature: 'invalid', signatureError: 'mismatch' });
    expect(String(d.headers['x-eventpulse-signature']).split('v1=')).toHaveLength(2);
    l.sim.setSecrets([newSecret], '/signed');
    expect(await deliver()).toMatchObject({ signature: 'valid' });
    const row = (await l.rules.lane.tenantPool.query('SELECT secret_next_enc, secret_overlap_until FROM webhook_endpoints WHERE endpoint_id = $1', [ep])).rows[0];
    expect(row).toEqual({ secret_next_enc: null, secret_overlap_until: null });
    expect(l.sim.stats('/signed').signatureInvalid).toBe(1); // the one delivery checked with the dropped secret only
  });
});

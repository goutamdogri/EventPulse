import { signatureHeaders } from '@eventpulse/webhook-signing';
import { ModeError, parseMode, startSim } from './sim.ts';
import type { Sim } from './sim.ts';

let sim: Sim;
beforeEach(async () => {
  sim = await startSim({ random: () => 0.5 });
});
afterEach(async () => {
  await sim.close();
});

const post = (path: string, key: string | null, headers: Record<string, string> = {}, signal?: AbortSignal) =>
  fetch(sim.url(path), { method: 'POST', headers: { 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}), ...headers }, body: JSON.stringify({ type: 'alert.firing' }), redirect: 'manual', signal });

describe('webhook-sim (S5-F8, 9b)', () => {
  it('parses every mode; rejects bad ones', () => {
    expect(['ok', 'status:503', 'slow:10', 'hang', 'flaky:0.3', 'fail-n:2', 'redirect:http://x/y', 'big:100', 'reset', 'retry-after:3'].map((m) => parseMode(m).kind)).toEqual(['ok', 'status', 'slow', 'hang', 'flaky', 'fail-n', 'redirect', 'big', 'reset', 'retry-after']);
    for (const bad of ['nope', 'status:99', 'flaky:2', 'slow:', 'redirect:ftp://x']) expect(() => parseMode(bad)).toThrow(ModeError);
  });

  it('ok, status, per-path mode, header override; dedup: effective per key, duplicates after a 2xx', async () => {
    sim.setMode('status:503', '/b');
    expect((await post('/a', 'k1')).status).toBe(200);
    expect((await post('/a', 'k1')).status).toBe(200); // a duplicate of k1
    expect((await post('/b', 'k2')).status).toBe(503);
    expect((await post('/b', 'k2', { 'x-sim-mode': 'ok' })).status).toBe(200);
    expect(sim.stats()).toMatchObject({ deliveries: 4, effective: 2, duplicates: 1, byStatus: { 200: 3, 503: 1 } });
    expect(sim.stats('/a')).toMatchObject({ deliveries: 2, effective: 1, duplicates: 1 });
    const r = sim.received('/a')[0];
    expect(r).toMatchObject({ idempotencyKey: 'k1', body: { type: 'alert.firing' }, signature: 'unchecked', answered: 200 });
  });

  it('fail-n: n failures per key then success; retry-after: 429 + Retry-After once per key', async () => {
    sim.setMode('fail-n:2');
    expect([(await post('/h', 'k')).status, (await post('/h', 'k')).status, (await post('/h', 'k')).status]).toEqual([500, 500, 200]);
    expect((await post('/h', 'other')).status).toBe(500); // its own count
    sim.setMode('retry-after:7');
    const first = await post('/r', 'k9');
    expect([first.status, first.headers.get('retry-after')]).toEqual([429, '7']);
    expect((await post('/r', 'k9')).status).toBe(200);
  });

  it('flaky by probability, slow, redirect, big body', async () => {
    sim.setMode('flaky:0.6'); // random 0.5 < 0.6: fail
    expect((await post('/f', 'a')).status).toBe(500);
    sim.setMode('flaky:0.4');
    expect((await post('/f', 'b')).status).toBe(200);
    sim.setMode('slow:120');
    const t0 = Date.now();
    expect((await post('/s', 'c')).status).toBe(200);
    expect(Date.now() - t0).toBeGreaterThanOrEqual(110);
    sim.setMode('redirect:http://elsewhere.example/x');
    const r = await post('/d', 'd');
    expect([r.status, r.headers.get('location')]).toEqual([302, 'http://elsewhere.example/x']);
    sim.setMode('big:300000');
    const b = await post('/g', 'e');
    expect((await b.arrayBuffer()).byteLength).toBe(300_000);
  });

  it('hang never answers (the client times out); reset destroys the socket', async () => {
    sim.setMode('hang');
    await expect(post('/x', 'h', {}, AbortSignal.timeout(150))).rejects.toThrow();
    sim.setMode('reset');
    await expect(post('/x', 'r')).rejects.toThrow();
    expect(sim.received('/x').map((d) => d.answered)).toEqual(['hang', 'reset']);
  });

  it('control API over HTTP: set mode, read deliveries, clear, reset', async () => {
    const c = await fetch(sim.url('/_control'), { method: 'POST', body: JSON.stringify({ mode: 'status:410', path: '/gone' }) });
    expect(await c.json()).toMatchObject({ paths: { '/gone': 'status:410' } });
    expect((await post('/gone', 'z')).status).toBe(410);
    expect((await fetch(sim.url('/_control'), { method: 'POST', body: JSON.stringify({ mode: 'bogus' }) })).status).toBe(400);
    const got = await (await fetch(sim.url('/_received?path=/gone'))).json();
    expect(got.stats).toMatchObject({ deliveries: 1, effective: 0 });
    await fetch(sim.url('/_received'), { method: 'DELETE' });
    expect(sim.stats().deliveries).toBe(0);
    await fetch(sim.url('/_control'), { method: 'POST', body: JSON.stringify({ reset: true }) });
    expect((await post('/gone', 'z')).status).toBe(200);
  });

  it('reports the most requests in flight at once per path (bulkheads)', async () => {
    sim.setMode('slow:150', '/c');
    await Promise.all([post('/c', 'a'), post('/c', 'b'), post('/c', 'c')]);
    expect(sim.stats('/c')).toMatchObject({ maxConcurrent: 3, inflight: 0 });
    await post('/d', 'x');
    expect(sim.stats('/d').maxConcurrent).toBe(1);
  });

  it('S5-F9: verifies X-EventPulse-Signature over the raw body with the secrets it is given', async () => {
    const body = '{"type":"alert.firing"}';
    const send = (path: string, headers: Record<string, string>, b = body) => fetch(sim.url(path), { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: b });
    await send('/u', signatureHeaders(['whsec_one'], body));
    expect(sim.received('/u')[0]).toMatchObject({ signature: 'unchecked', signatureValid: null });
    sim.setSecrets(['whsec_one']);
    sim.setSecrets(['whsec_old', 'whsec_two'], '/rot');
    await send('/s', signatureHeaders(['whsec_one'], body));
    await send('/s', signatureHeaders(['whsec_one'], body), body.replace('firing', 'resolved')); // tampered
    await send('/s', signatureHeaders(['whsec_wrong'], body));
    await send('/s', {});
    await send('/rot', signatureHeaders(['whsec_one', 'whsec_two'], body)); // rotation: the second v1= matches
    expect(sim.received('/s').map((d) => [d.signature, d.signatureError ?? null])).toEqual([['valid', null], ['invalid', 'mismatch'], ['invalid', 'mismatch'], ['missing', 'missing']]);
    expect(sim.received('/rot')[0]).toMatchObject({ signature: 'valid', signatureValid: true, signatureSecretIndex: 1 });
    expect(sim.stats('/s')).toMatchObject({ signatureValid: 1, signatureInvalid: 3 });
    // over the control API too
    await fetch(sim.url('/_control'), { method: 'POST', body: JSON.stringify({ secrets: ['whsec_c'], path: '/c2' }) });
    await send('/c2', signatureHeaders(['whsec_c'], body));
    expect(sim.received('/c2')[0].signatureValid).toBe(true);
  });
});

import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Agent, request } from 'undici';
import { blockedReason, isBlockedIp, parseCidrList } from './ip.js';
import { DEFAULT_POLICY, loadResolver, loadSsrfPolicy } from './policy.js';
import type { SsrfPolicy } from './policy.js';
import { validateUrl } from './url.js';
import { mapResolver, resolveAndValidate } from './resolve.js';
import { SsrfBlockedError, findSsrfError, safeLookup } from './lookup.js';
import { redactUrl } from './audit.js';

describe('[G24.ip-table] isBlockedIp: every built-in range', () => {
  it.each([
    ['0.0.0.0', 'this_network'], ['0.1.2.3', 'this_network'],
    ['10.0.0.5', 'private'], ['10.255.255.255', 'private'],
    ['100.64.0.1', 'cgnat'], ['100.127.255.254', 'cgnat'],
    ['127.0.0.1', 'loopback'], ['127.1.2.3', 'loopback'],
    ['169.254.169.254', 'metadata'], ['169.254.1.1', 'link_local'],
    ['172.16.0.1', 'private'], ['172.31.255.255', 'private'],
    ['192.0.0.8', 'ietf_reserved'], ['192.0.2.1', 'documentation'], ['192.88.99.1', 'relay_6to4'],
    ['192.168.1.10', 'private'], ['198.18.0.1', 'benchmark'], ['198.19.255.255', 'benchmark'],
    ['198.51.100.7', 'documentation'], ['203.0.113.9', 'documentation'],
    ['224.0.0.1', 'multicast'], ['239.255.255.250', 'multicast'], ['240.0.0.1', 'reserved'], ['255.255.255.255', 'broadcast'],
    ['::', 'unspecified'], ['::1', 'loopback'], ['::7f00:1', 'ipv4_compatible'],
    ['fc00::1', 'unique_local'], ['fd12:3456::1', 'unique_local'], ['fd00:ec2::254', 'metadata'],
    ['fe80::1', 'link_local'], ['fe80::1%eth0', 'link_local'], ['fec0::1', 'site_local'], ['ff02::1', 'multicast'],
    ['2001:db8::1', 'documentation'], ['100::1', 'discard'], ['2001:0:4136:e378::1', 'teredo'], ['64:ff9b:1::1', 'nat64_local'],
    // v4 inside v6: the embedded address decides
    ['::ffff:127.0.0.1', 'loopback'], ['::ffff:7f00:1', 'loopback'], ['::ffff:169.254.169.254', 'metadata'], ['::ffff:10.0.0.1', 'private'],
    ['64:ff9b::7f00:1', 'loopback'], ['64:ff9b::a9fe:a9fe', 'metadata'], ['2002:c0a8:010a::1', 'private'], ['2002:7f00:1::', 'loopback'],
    // legacy IPv4 shorthands still land on the address
    ['0x7f.0.0.1', 'loopback'], ['2130706433', 'loopback'],
  ])('%s -> %s', (ip, reason) => {
    expect(blockedReason(ip)).toBe(reason);
    expect(isBlockedIp(ip)).toBe(true);
  });

  it.each(['93.184.216.34', '8.8.8.8', '1.1.1.1', '172.32.0.1', '100.128.0.1', '198.20.0.1', '2606:4700::1111', '::ffff:8.8.8.8', '64:ff9b::808:808', '2002:0808:0808::1'])('%s is reachable', (ip) => {
    expect(blockedReason(ip)).toBeNull();
  });

  it('not an IP: invalid_ip', () => expect(blockedReason('example.com')).toBe('invalid_ip'));

  it('deny list blocks on top; allow list (dev) lets a range through, deny still wins', () => {
    const deny = parseCidrList('93.184.216.0/24, 2606:4700::/32', 'd');
    expect(blockedReason('93.184.216.34', { deny })).toBe('deny_list');
    expect(blockedReason('2606:4700::1111', { deny })).toBe('deny_list');
    const allow = parseCidrList('127.0.0.0/8,::1', 'a');
    expect(blockedReason('127.0.0.1', { allow })).toBeNull();
    expect(blockedReason('::ffff:127.0.0.1', { allow })).toBeNull();
    expect(blockedReason('::1', { allow })).toBeNull();
    expect(blockedReason('10.0.0.1', { allow })).toBe('private');
    expect(blockedReason('127.0.0.1', { allow, deny: parseCidrList('127.0.0.1', 'd') })).toBe('deny_list');
    expect(() => parseCidrList('nope', 'X')).toThrow(/X: "nope"/);
  });
});

describe('[G24.url-table] validateUrl', () => {
  const p = DEFAULT_POLICY;
  const dev: SsrfPolicy = { ...p, allowHttp: true, allowedPorts: 'any' };
  it.each([
    ['https://hooks.example.com/x', p, null],
    ['https://hooks.example.com:8443/x', p, null],
    ['https://hooks.example.com./x', p, null],
    ['https://BÜCHER.example/x', p, null], // IDN -> punycode
    ['https://93.184.216.34/x', p, null],
    ['not a url', p, 'bad_url'],
    ['http://hooks.example.com/x', p, 'scheme'],
    ['ftp://hooks.example.com/x', dev, 'scheme'],
    ['https://user:pw@hooks.example.com/x', p, 'userinfo'],
    ['https://hooks.example.com:22/x', p, 'port'],
    ['http://hooks.example.com/x', { ...p, allowHttp: true }, 'port'], // 80 is not in 443,8443
    ['https://127.0.0.1:22/', p, 'loopback'], // the address is reported before the port
    ['https://127.0.0.1/', p, 'loopback'],
    ['https://10.0.0.5/', p, 'private'],
    ['https://169.254.169.254/latest/meta-data', p, 'metadata'],
    ['https://[::1]/', p, 'loopback'],
    ['https://[::ffff:127.0.0.1]/', p, 'loopback'],
    ['https://[64:ff9b::a9fe:a9fe]/', p, 'metadata'],
    ['https://[fd00:ec2::254]/', p, 'metadata'],
    ['https://2130706433/', p, 'loopback'], // decimal
    ['https://0x7f000001/', p, 'loopback'], // hex
    ['https://0177.0.0.1/', p, 'loopback'], // octal
    ['https://127.1/', p, 'loopback'], // short form
    ['https://0/', p, 'this_network'],
    ['https://localhost/', p, 'blocked_name'],
    ['https://api.localhost/', p, 'blocked_name'],
    ['https://metadata.google.internal/', p, 'blocked_name'],
    ['https://printer.local/', p, 'blocked_name'],
    ['https://intranet/', p, 'blocked_name'],
    ['https://under_score.example.com/', p, 'hostname'],
    [`https://${'a'.repeat(64)}.example.com/`, p, 'hostname'],
  ])('%s -> %s', (url, policy, reason) => {
    const r = validateUrl(url, policy as SsrfPolicy);
    if (reason === null) expect(r.ok).toBe(true);
    else expect(r).toMatchObject({ ok: false, reason });
  });

  it('IDN hosts are checked as punycode', () => {
    const r = validateUrl('https://bücher.example/x', p);
    expect(r).toMatchObject({ ok: true, host: 'xn--bcher-kva.example' });
  });

  it('redirects resolve relative to the hop and a https -> http downgrade is blocked, even where http is allowed', () => {
    const from = new URL('https://hooks.example.com/a/b');
    expect(validateUrl('/c', dev, from)).toMatchObject({ ok: true });
    expect((validateUrl('/c', dev, from) as any).url.href).toBe('https://hooks.example.com/c');
    expect(validateUrl('http://hooks.example.com/c', dev, from)).toMatchObject({ ok: false, reason: 'downgrade' });
    expect(validateUrl('http://127.0.0.1:8090/', dev, new URL('http://hooks.example.com/'))).toMatchObject({ ok: false, reason: 'loopback' });
  });

  it('allow list (dev) lets the sim on loopback through', () => {
    const local = { ...dev, allow: parseCidrList('127.0.0.0/8', 'a') };
    expect(validateUrl('http://127.0.0.1:8090/hook', local)).toMatchObject({ ok: true, ip: '127.0.0.1' });
    expect(validateUrl('http://localhost:8090/hook', local)).toMatchObject({ ok: false, reason: 'blocked_name' });
  });
});

describe('policy from env', () => {
  it('defaults and parsing', () => {
    const p = loadSsrfPolicy({});
    expect(p.allowHttp).toBe(false);
    expect([...(p.allowedPorts as Set<number>)]).toEqual([443, 8443]);
    expect(p.maxRedirects).toBe(2);
    expect(loadSsrfPolicy({ WEBHOOK_ALLOWED_PORTS: 'any' }).allowedPorts).toBe('any');
    expect(() => loadSsrfPolicy({ WEBHOOK_ALLOWED_PORTS: '0' })).toThrow();
  });
  it('dev escape hatches are refused in production', () => {
    expect(() => loadSsrfPolicy({ NODE_ENV: 'production', WEBHOOK_ALLOW_CIDRS: '127.0.0.0/8' })).toThrow(/production/);
    expect(() => loadSsrfPolicy({ NODE_ENV: 'production', WEBHOOK_ALLOWED_PORTS: 'any' })).toThrow(/production/);
    expect(() => loadResolver({ NODE_ENV: 'production', WEBHOOK_FAKE_DNS: '{}' })).toThrow(/production/);
  });
});

describe('[G24.resolve-all] resolveAndValidate', () => {
  it('every address must pass: one private address blocks the host', async () => {
    const r = mapResolver({ 'ok.example.com': ['93.184.216.34', '2606:4700::1111'], 'mixed.example.com': ['93.184.216.34', '192.168.1.10'], 'priv.example.com': ['192.168.1.10'], 'empty.example.com': [] });
    expect(await resolveAndValidate('ok.example.com', {}, r)).toMatchObject({ ok: true });
    expect(await resolveAndValidate('mixed.example.com', {}, r)).toMatchObject({ ok: false, reason: 'private' });
    expect(await resolveAndValidate('priv.example.com', {}, r)).toMatchObject({ ok: false, reason: 'private', addresses: [{ address: '192.168.1.10', family: 4 }] });
    expect(await resolveAndValidate('empty.example.com', {}, r)).toMatchObject({ ok: false, reason: 'unresolvable' });
    expect(await resolveAndValidate('nx.example.com', {}, r)).toMatchObject({ ok: false, reason: 'unresolvable' });
  });

  it('a sequence answers the n-th lookup with the n-th answer (rebinding)', async () => {
    const r = mapResolver({ 'rebind.example.com': [['93.184.216.34'], ['127.0.0.1']] });
    expect(await resolveAndValidate('rebind.example.com', {}, r)).toMatchObject({ ok: true });
    expect(await resolveAndValidate('rebind.example.com', {}, r)).toMatchObject({ ok: false, reason: 'loopback' });
    expect(await resolveAndValidate('rebind.example.com', {}, r)).toMatchObject({ ok: false, reason: 'loopback' });
  });
});

describe('[G24.pinning] safeLookup (undici connect)', () => {
  let server: ReturnType<typeof createServer>;
  let port = 0;
  beforeAll(async () => {
    server = createServer((_q, s) => s.end('ok'));
    await new Promise<void>((r) => server.listen(0, '127.0.0.2', r));
    port = (server.address() as AddressInfo).port;
  });
  afterAll(() => new Promise<void>((r) => server.close(() => r())));

  it('connects to the validated address only; a rebinding answer is blocked at connect', async () => {
    const blocks: SsrfBlockedError[] = [];
    // "public" at the first lookup is 127.0.0.2 let through by the allow list; the next answer is 127.0.0.1 (blocked)
    const resolver = mapResolver({ 'rebind.example.com': [['127.0.0.2'], ['127.0.0.1']] });
    const lists = { allow: parseCidrList('127.0.0.2', 'a') };
    const mk = () => new Agent({ connect: { lookup: safeLookup({ lists, resolver, onBlock: (e) => blocks.push(e) }) as any }, keepAliveTimeout: 1 });
    const a1 = mk();
    const ok = await request(`http://rebind.example.com:${port}/`, { dispatcher: a1 });
    expect(ok.statusCode).toBe(200);
    await ok.body.text();
    await a1.close();
    const a2 = mk();
    const err = await request(`http://rebind.example.com:${port}/`, { dispatcher: a2 }).then(() => null, (e) => e);
    await a2.close();
    const s = findSsrfError(err);
    expect(s).toBeInstanceOf(SsrfBlockedError);
    expect(s).toMatchObject({ stage: 'connect', reason: 'loopback', host: 'rebind.example.com', addresses: ['127.0.0.1'] });
    expect(blocks).toHaveLength(1);
  });

  it('dns.lookup call shapes: callback only, family number, all:true', async () => {
    const lookup = safeLookup({ lists: {}, resolver: mapResolver({ 'two.example.com': ['93.184.216.34', '2606:4700::1111'] }) });
    const call = (opts: any) => new Promise<any[]>((res) => (opts === undefined ? lookup('two.example.com', (...a: any[]) => res(a)) : lookup('two.example.com', opts, (...a: any[]) => res(a))));
    expect(await call(undefined)).toEqual([null, '93.184.216.34', 4]);
    expect(await call(6)).toEqual([null, '2606:4700::1111', 6]);
    expect(await call({ all: true })).toEqual([null, [{ address: '93.184.216.34', family: 4 }, { address: '2606:4700::1111', family: 6 }]]);
  });
});

it('redactUrl drops the query string', () => {
  expect(redactUrl('https://h.example.com/p?token=abc')).toBe('https://h.example.com/p?…');
  expect(redactUrl('https://h.example.com/p')).toBe('https://h.example.com/p');
});

import type { IncomingMessage } from 'node:http';
import { ClientIp } from './client-ip.js';
import { parseCidr } from '../config.js';

const req = (remote: string, xff?: string) => ({ socket: { remoteAddress: remote }, headers: xff === undefined ? {} : { 'x-forwarded-for': xff } }) as unknown as IncomingMessage;

describe('client IP (step 8.2, GW_TRUSTED_PROXIES)', () => {
  const edge = new ClientIp(['172.16.0.0/12'].map(parseCidr));

  it('no trusted proxies: the socket address, X-Forwarded-For ignored (a client cannot pick its IP)', () => {
    const none = new ClientIp([]);
    expect(none.of(req('203.0.113.9', '1.1.1.1'))).toBe('203.0.113.9');
  });

  it('from a trusted proxy: the LAST X-Forwarded-For entry, the one the edge appended (one trusted hop)', () => {
    expect(edge.of(req('::ffff:172.18.0.1', '198.51.100.7'))).toBe('198.51.100.7');
    // entries the client sent itself are ignored
    expect(edge.of(req('172.18.0.1', '1.1.1.1, 198.51.100.7'))).toBe('198.51.100.7');
    // compose: the edge saw the Docker bridge gateway (inside the trusted range); a forged entry before it still loses
    expect(edge.of(req('172.18.0.1', '1.1.1.1, 172.20.0.1'))).toBe('172.20.0.1');
  });

  it('from an untrusted peer the header is ignored, and junk in it is skipped', () => {
    expect(edge.of(req('203.0.113.9', '198.51.100.7'))).toBe('203.0.113.9');
    expect(edge.of(req('172.18.0.1', '198.51.100.7, not-an-ip'))).toBe('172.18.0.1');
    expect(edge.of(req('172.18.0.1'))).toBe('172.18.0.1');
  });

  it('parseCidr: a bare address is a /32 (/128); bad input names the variable', () => {
    expect(parseCidr('127.0.0.1')).toBe('127.0.0.1/32');
    expect(parseCidr('::1')).toBe('::1/128');
    expect(() => parseCidr('10.0.0.0/33')).toThrow(/GW_TRUSTED_PROXIES/);
    expect(() => parseCidr('localhost')).toThrow(/GW_TRUSTED_PROXIES/);
    expect(() => parseCidr('10.0.0.0/8x')).toThrow(/GW_TRUSTED_PROXIES/);
  });
});

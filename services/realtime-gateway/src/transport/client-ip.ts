// The client's IP for the per-IP connect limit (plan steps 1.5 and 8.2). Behind the edge every connection comes from
// Envoy, so the socket address is Envoy's; Envoy appends the address IT saw to X-Forwarded-For (use_remote_address).
// That header is believed only when the direct peer is a trusted proxy (GW_TRUSTED_PROXIES): otherwise any client
// could pick its own IP and dodge the limit. ONE trusted hop: the client is the LAST entry, the one the edge itself
// appended; everything before it came from the client and is ignored. (Not "the rightmost untrusted entry": in compose
// the edge sees every host client as the Docker bridge gateway, 172.x.0.1, inside the trusted range, so that walk
// would end on a client-forged entry.) A chain of proxies (a CDN in front of the edge) would need a hop count.

import { BlockList, isIP } from 'node:net';
import type { IncomingMessage } from 'node:http';

/** "::ffff:1.2.3.4" (an IPv4 peer on a dual-stack socket) -> "1.2.3.4". */
const plain = (ip: string) => (ip.startsWith('::ffff:') && isIP(ip.slice(7)) === 4 ? ip.slice(7) : ip);

export class ClientIp {
  private readonly trusted = new BlockList();
  private readonly any: boolean;

  /** cidrs: "addr/prefix" (config parseCidr). */
  constructor(cidrs: string[]) {
    for (const c of cidrs) {
      const [addr, len] = c.split('/');
      this.trusted.addSubnet(addr, Number(len), isIP(addr) === 6 ? 'ipv6' : 'ipv4');
    }
    this.any = cidrs.length > 0;
  }

  isTrusted(ip: string): boolean {
    const p = plain(ip);
    const family = isIP(p);
    return family !== 0 && this.trusted.check(p, family === 6 ? 'ipv6' : 'ipv4');
  }

  of(req: IncomingMessage): string {
    const peer = plain(req.socket.remoteAddress ?? 'unknown');
    if (!this.any || !this.isTrusted(peer)) return peer;
    const xff = req.headers['x-forwarded-for'];
    const last = plain((Array.isArray(xff) ? xff.join(',') : (xff ?? '')).split(',').pop()?.trim() ?? '');
    return isIP(last) ? last : peer;
  }
}

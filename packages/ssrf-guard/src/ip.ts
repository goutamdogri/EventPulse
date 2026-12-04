// S5-F9: which IP addresses a webhook may never reach. Pure.
//
// One table per family, checked in order (the first match names the reason). Addresses that carry an IPv4 address
// inside an IPv6 one are unwrapped and the IPv4 address is checked instead:
//   ::ffff:a.b.c.d   (v4-mapped)      the socket really goes to a.b.c.d
//   64:ff9b::a.b.c.d (NAT64, RFC 6052) the translator forwards to a.b.c.d
//   2002:AABB:CCDD:: (6to4)            the relay forwards to AA.BB.CC.DD
// Order of the lists: WEBHOOK_DENY_CIDRS (always wins) -> WEBHOOK_ALLOW_CIDRS (dev only) -> the built-in table.
import ipaddr from 'ipaddr.js';

type V4 = ipaddr.IPv4;
type V6 = ipaddr.IPv6;
export type Cidr = [V4 | V6, number];

const v4 = (cidr: string, reason: string) => ({ cidr: ipaddr.IPv4.parseCIDR(cidr), reason });
const v6 = (cidr: string, reason: string) => ({ cidr: ipaddr.IPv6.parseCIDR(cidr), reason });

/** The built-in IPv4 table (reason = the metric's / audit row's label). */
export const BLOCKED_V4 = [
  v4('0.0.0.0/8', 'this_network'),
  v4('10.0.0.0/8', 'private'),
  v4('100.64.0.0/10', 'cgnat'),
  v4('127.0.0.0/8', 'loopback'),
  v4('169.254.169.254/32', 'metadata'),
  v4('169.254.0.0/16', 'link_local'),
  v4('172.16.0.0/12', 'private'),
  v4('192.0.0.0/24', 'ietf_reserved'),
  v4('192.0.2.0/24', 'documentation'),
  v4('192.88.99.0/24', 'relay_6to4'),
  v4('192.168.0.0/16', 'private'),
  v4('198.18.0.0/15', 'benchmark'),
  v4('198.51.100.0/24', 'documentation'),
  v4('203.0.113.0/24', 'documentation'),
  v4('224.0.0.0/4', 'multicast'),
  v4('255.255.255.255/32', 'broadcast'),
  v4('240.0.0.0/4', 'reserved'),
];

/** The built-in IPv6 table. The mapped / NAT64 / 6to4 prefixes are unwrapped before this table is consulted. */
export const BLOCKED_V6 = [
  v6('::/128', 'unspecified'),
  v6('::1/128', 'loopback'),
  v6('::/96', 'ipv4_compatible'),
  v6('fd00:ec2::254/128', 'metadata'),
  v6('fc00::/7', 'unique_local'),
  v6('fe80::/10', 'link_local'),
  v6('fec0::/10', 'site_local'),
  v6('ff00::/8', 'multicast'),
  v6('2001:db8::/32', 'documentation'),
  v6('100::/64', 'discard'),
  v6('2001::/32', 'teredo'),
  v6('64:ff9b:1::/48', 'nat64_local'),
];

const MAPPED = ipaddr.IPv6.parseCIDR('::ffff:0:0/96');
const NAT64 = ipaddr.IPv6.parseCIDR('64:ff9b::/96');
const SIX_TO_FOUR = ipaddr.IPv6.parseCIDR('2002::/16');

export interface IpLists {
  /** WEBHOOK_DENY_CIDRS: blocked on top of the table, always. */
  deny?: readonly Cidr[];
  /** WEBHOOK_ALLOW_CIDRS: dev only (reach webhook-sim on loopback); refused in production. */
  allow?: readonly Cidr[];
}

export function parseCidrList(raw: string | undefined, name: string): Cidr[] {
  const out: Cidr[] = [];
  for (const s of (raw ?? '').split(',').map((x) => x.trim()).filter(Boolean)) {
    try {
      out.push(s.includes('/') ? ipaddr.parseCIDR(s) : (() => {
        const a = ipaddr.parse(s);
        return [a, a.kind() === 'ipv4' ? 32 : 128] as Cidr;
      })());
    } catch {
      throw new Error(`${name}: "${s}" is not an IP address or CIDR`);
    }
  }
  return out;
}

/** The IPv4 address an IPv6 address really leads to (mapped, NAT64, 6to4), or null. */
export function embeddedV4(a: V6): V4 | null {
  if (a.match(MAPPED)) return a.toIPv4Address();
  if (a.match(NAT64)) {
    const p = a.parts;
    return new ipaddr.IPv4([p[6] >> 8, p[6] & 0xff, p[7] >> 8, p[7] & 0xff]);
  }
  if (a.match(SIX_TO_FOUR)) {
    const p = a.parts;
    return new ipaddr.IPv4([p[1] >> 8, p[1] & 0xff, p[2] >> 8, p[2] & 0xff]);
  }
  return null;
}

const inList = (a: V4 | V6, list: readonly Cidr[] | undefined) =>
  (list ?? []).some(([net, bits]) => net.kind() === a.kind() && (a as V4).match(net as V4, bits));

/** Parse an address (v4, v6, zone ids dropped) -> the address the socket would really reach. null = not an IP. */
export function normalizeIp(ip: string): V4 | V6 | null {
  const s = ip.trim().replace(/^\[(.*)\]$/, '$1').replace(/%.*$/, '');
  if (!ipaddr.isValid(s)) return null;
  // ipaddr.parse accepts the legacy IPv4 shorthands (0x7f.1, 017700000001); the URL parser normalizes those too.
  const a = ipaddr.parse(s);
  if (a.kind() === 'ipv6') return embeddedV4(a as V6) ?? a;
  return a;
}

/** Why `ip` must not be reached, or null when it may be. Not an IP at all: 'invalid_ip'. */
export function blockedReason(ip: string, lists: IpLists = {}): string | null {
  const a = normalizeIp(ip);
  if (!a) return 'invalid_ip';
  if (inList(a, lists.deny)) return 'deny_list';
  if (inList(a, lists.allow)) return null;
  const table = a.kind() === 'ipv4' ? BLOCKED_V4 : BLOCKED_V6;
  for (const { cidr, reason } of table) if (cidr[0].kind() === a.kind() && (a as V4).match(cidr[0] as V4, cidr[1])) return reason;
  return null;
}

export const isBlockedIp = (ip: string, lists: IpLists = {}) => blockedReason(ip, lists) !== null;

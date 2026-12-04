// Two hashes the ring must NOT use (Stage 6, step 4b, S6-F4), kept only to show why: the benchmark
// (tools/ring-bench hash-quality) and tests/ring compare them with murmur3 on sequential ids.
//
//   charSum   sum of the UTF-16 code units: anagrams collide, sequential ids land next to each other, vnode labels
//             "node-1#0", "node-1#1", ... sit in a tiny arc of the 2^32 circle. Bad.
//   fnv1a32   Fowler-Noll-Vo 1a, 32-bit: decent spread, weaker avalanche than murmur3 on short similar keys.
// A lint test (tests/ring) fails if services or other packages import them (or the modulo / rendezvous baselines).

/** Sum of the string's UTF-16 code units, unsigned 32-bit. Deliberately bad. */
export function charSum(key: string): number {
  let h = 0;
  for (let i = 0; i < key.length; i++) h = (h + key.charCodeAt(i)) >>> 0;
  return h;
}

/** FNV-1a 32-bit over the UTF-8 bytes. */
export function fnv1a32(key: string): number {
  const b = new TextEncoder().encode(key);
  let h = 0x811c9dc5;
  for (let i = 0; i < b.length; i++) {
    h ^= b[i];
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

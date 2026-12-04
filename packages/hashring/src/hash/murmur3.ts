// MurmurHash3, x86 32-bit variant (Austin Appleby, public domain), implemented here (Stage 6, S6-F4): the ring's hash
// for keys and virtual-node labels. Strings are hashed as their UTF-8 bytes, so the same key hashes the same in any
// language that implements murmur3 over UTF-8 (verified against published test vectors in murmur3.spec.ts).
//
// Why murmur3: fast, non-cryptographic, good avalanche (one changed input bit flips about half of the output bits),
// so sequential tenant ids (t_000001, t_000002, ...) spread uniformly. A weak hash does not (step 4b compares).

const C1 = 0xcc9e2d51;
const C2 = 0x1b873593;
const encoder = new TextEncoder();
const scratch = new Uint8Array(512); // reused for keys up to 512 bytes: no allocation per lookup

const rotl32 = (x: number, r: number) => (x << r) | (x >>> (32 - r));

/** murmur3_x86_32 of bytes: an unsigned 32-bit integer. */
export function murmur3Bytes(b: Uint8Array, len: number = b.length, seed = 0): number {
  let h = seed >>> 0;
  const nblocks = len >>> 2;
  for (let i = 0; i < nblocks; i++) {
    const j = i << 2;
    let k = b[j] | (b[j + 1] << 8) | (b[j + 2] << 16) | (b[j + 3] << 24);
    k = Math.imul(k, C1);
    k = rotl32(k, 15);
    k = Math.imul(k, C2);
    h ^= k;
    h = rotl32(h, 13);
    h = (Math.imul(h, 5) + 0xe6546b64) | 0;
  }
  const tail = nblocks << 2;
  let k = 0;
  switch (len & 3) {
    case 3:
      k ^= b[tail + 2] << 16;
    // falls through
    case 2:
      k ^= b[tail + 1] << 8;
    // falls through
    case 1:
      k ^= b[tail];
      k = Math.imul(k, C1);
      k = rotl32(k, 15);
      k = Math.imul(k, C2);
      h ^= k;
  }
  h ^= len;
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

/** murmur3_x86_32 of the UTF-8 bytes of a string. */
export function murmur3(key: string, seed = 0): number {
  const r = encoder.encodeInto(key, scratch);
  if (r.read === key.length) return murmur3Bytes(scratch, r.written, seed);
  const b = encoder.encode(key); // longer than the scratch buffer
  return murmur3Bytes(b, b.length, seed);
}

import { murmur3, murmur3Bytes } from './murmur3.js';

// Published murmur3_x86_32 test vectors (SMHasher reference implementation; the same set many ports test against).
const VECTORS: [string | number[], number, number][] = [
  ['', 0, 0x00000000],
  ['', 1, 0x514e28b7],
  ['', 0xffffffff, 0x81f16f39],
  [[0xff, 0xff, 0xff, 0xff], 0, 0x76293b50],
  [[0x21, 0x43, 0x65, 0x87], 0, 0xf55b516b],
  [[0x21, 0x43, 0x65, 0x87], 0x5082edee, 0x2362f9de],
  [[0x21, 0x43, 0x65], 0, 0x7e4a8634],
  [[0x21, 0x43], 0, 0xa0f7b07a],
  [[0x21], 0, 0x72661cf4],
  [[0x00, 0x00, 0x00, 0x00], 0, 0x2362f9de],
  [[0x00, 0x00, 0x00], 0, 0x85f0b427],
  [[0x00, 0x00], 0, 0x30f4c306],
  [[0x00], 0, 0x514e28b7],
  ['aaaa', 0x9747b28c, 0x5a97808a],
  ['aaa', 0x9747b28c, 0x283e0130],
  ['aa', 0x9747b28c, 0x5d211726],
  ['a', 0x9747b28c, 0x7fa09ea6],
  ['abcd', 0x9747b28c, 0xf0478627],
  ['abc', 0x9747b28c, 0xc84a62dd],
  ['ab', 0x9747b28c, 0x74875592],
  ['Hello, world!', 0x9747b28c, 0x24884cba],
  ['ππππππππ', 0x9747b28c, 0xd58063c1],
  ['The quick brown fox jumps over the lazy dog', 0x9747b28c, 0x2fa826cd],
];

describe('murmur3_x86_32', () => {
  it.each(VECTORS.map(([input, seed, expected]) => [typeof input === 'string' ? JSON.stringify(input) : `[${input.map((x) => x.toString(16)).join(' ')}]`, input, seed, expected] as const))(
    '%s seed %#',
    (_label, input, seed, expected) => {
      const got = typeof input === 'string' ? murmur3(input, seed) : murmur3Bytes(Uint8Array.from(input), input.length, seed);
      expect(got.toString(16)).toBe(expected.toString(16));
    },
  );

  it('a string hashes its UTF-8 bytes, also past the 512-byte scratch buffer', () => {
    const long = 'é'.repeat(400); // 800 UTF-8 bytes
    const bytes = new TextEncoder().encode(long);
    expect(murmur3(long, 7)).toBe(murmur3Bytes(bytes, bytes.length, 7));
    expect(murmur3('t_000001')).toBe(murmur3Bytes(new TextEncoder().encode('t_000001')));
  });

  it('unsigned 32-bit output, deterministic', () => {
    for (const k of ['x', 'tenant-42', '']) {
      const h = murmur3(k);
      expect(Number.isInteger(h) && h >= 0 && h <= 0xffffffff).toBe(true);
      expect(murmur3(k)).toBe(h);
    }
  });
});

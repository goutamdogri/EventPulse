import { murmur2, partitionForKey, tenantPartition } from './partitioner.js';

const bytes = (s: string) => new TextEncoder().encode(s);

describe('Kafka default partitioner (step 6c)', () => {
  // Kafka's own vectors (clients/src/test/java/org/apache/kafka/common/utils/UtilsTest.java, testMurmur2)
  it.each([
    ['21', -973932308],
    ['foobar', -790332482],
    ['a-little-bit-long-string', -985981536],
    ['a-little-bit-longer-string', -1486304829],
    ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
    ['abc', 479470107],
  ])('murmur2(%s) = %d (the Java client)', (s, want) => {
    expect(murmur2(bytes(s))).toBe(want);
  });

  it('is deterministic and in range', () => {
    for (const n of [1, 3, 6, 12]) {
      for (let i = 0; i < 500; i++) {
        const t = `tenant-${i}`;
        const p = tenantPartition(t, n);
        expect(p).toBeGreaterThanOrEqual(0);
        expect(p).toBeLessThan(n);
        expect(tenantPartition(t, n)).toBe(p);
      }
    }
  });

  it('spreads tenants over the partitions', () => {
    const counts = new Array(6).fill(0);
    for (let i = 0; i < 6000; i++) counts[tenantPartition(`t_${i}`, 6)]++;
    for (const c of counts) expect(c).toBeGreaterThan(800); // ~1000 each
  });

  it('string and bytes agree (UTF-8)', () => {
    expect(partitionForKey('tenant-é', 6)).toBe(partitionForKey(bytes('tenant-é'), 6));
  });

  it('refuses a bad partition count', () => {
    expect(() => partitionForKey('x', 0)).toThrow(/positive integer/);
  });
});

// Heap limit vs memory limit (Stage 7 step 1b, PRD section 5).
//
// V8's heap limit (--max-old-space-size, from NODE_OPTIONS) must fit inside the container's memory limit with room
// for everything that is not the JS heap (buffers, librdkafka, native code, the stack). The chart (step 3b) sets
// NODE_OPTIONS=--max-old-space-size=<75% of the memory limit>. Every service logs both numbers at startup and warns
// when the heap limit is above 85% of the memory limit (an OOM kill instead of a GC would follow).
import { readFileSync } from 'node:fs';
import { getHeapStatistics } from 'node:v8';
import { getLogger } from '@eventpulse/logger';

export const HEAP_WARN_RATIO = 0.85;

export interface HeapReport {
  heapLimitMb: number;
  /** cgroup memory limit, null when unlimited or unknown (a process on the host). */
  memoryLimitMb: number | null;
  ratio: number | null;
  warn: boolean;
  line: string;
}

/** cgroup v2 memory.max, else cgroup v1 memory.limit_in_bytes; null when unlimited or not in a cgroup. */
export function cgroupMemoryLimitBytes(read: (p: string) => string = (p) => readFileSync(p, 'utf8')): number | null {
  for (const p of ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']) {
    try {
      const raw = read(p).trim();
      if (raw === 'max') return null;
      const n = Number(raw);
      // cgroup v1 reports "unlimited" as a huge number (PAGE_COUNTER_MAX pages)
      if (Number.isFinite(n) && n > 0 && n < 2 ** 60) return n;
      return null;
    } catch {
      /* not this cgroup version */
    }
  }
  return null;
}

export function heapReport(service: string, o: { heapLimitBytes?: number; memoryLimitBytes?: number | null } = {}): HeapReport {
  const heap = o.heapLimitBytes ?? getHeapStatistics().heap_size_limit;
  const mem = o.memoryLimitBytes !== undefined ? o.memoryLimitBytes : cgroupMemoryLimitBytes();
  const mb = (b: number) => Math.round(b / 1048576);
  const ratio = mem ? heap / mem : null;
  const warn = ratio !== null && ratio > HEAP_WARN_RATIO;
  const line =
    mem === null
      ? `[${service}] heap limit ${mb(heap)} MiB, no memory limit (not in a limited cgroup); NODE_OPTIONS=${process.env.NODE_OPTIONS ?? ''}`
      : `[${service}] heap limit ${mb(heap)} MiB = ${Math.round(ratio! * 100)}% of the memory limit ${mb(mem)} MiB${warn ? ` WARNING: above ${HEAP_WARN_RATIO * 100}%: the process can be OOM-killed before V8 collects; set NODE_OPTIONS=--max-old-space-size=${Math.floor(mb(mem) * 0.75)}` : ''}`;
  return { heapLimitMb: mb(heap), memoryLimitMb: mem === null ? null : mb(mem), ratio, warn, line };
}

/** Logs the heap report (at warn level when it warns). */
export function logHeap(service: string): HeapReport {
  const r = heapReport(service);
  const fields = { heap_limit_mb: r.heapLimitMb, memory_limit_mb: r.memoryLimitMb, heap_ratio: r.ratio };
  if (r.warn) getLogger().warn(fields, r.line);
  else getLogger().info(fields, r.line);
  return r;
}

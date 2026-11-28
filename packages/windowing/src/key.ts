// The identity of one window's aggregate (S4-F2): (tenant, type, window spec, window start), plus the source
// partition that computed it.
//
// Why the partition is part of the output key (plan, "cross-cutting decisions"): state is owned and checkpointed
// per source partition (step 7), so each partition's contribution must be a sub-aggregate that can be replaced on its
// own; readers sum over partitions. With KAFKA_KEY_MODE=tenant there is exactly one partition per tenant anyway.
//
// keyString is deterministic and reversible: it becomes the Kafka key of aggregates.out (step 6) and the state map
// key. Tenant ids and types may contain any character, so "\" and "|" are escaped.

export interface WindowKey {
  tenantId: string;
  type: string;
  window: string;
  /** UTC epoch ms. */
  windowStart: number;
}

const esc = (s: string) => s.replace(/\\/g, '\\\\').replace(/\|/g, '\\|');

/** "tenant|type|window|start|partition", with \ and | in tenant and type escaped. */
export function keyString(k: WindowKey, srcPartition: number): string {
  return `${esc(k.tenantId)}|${esc(k.type)}|${k.window}|${k.windowStart}|${srcPartition}`;
}

/** Inverse of keyString. Throws on a malformed key. */
export function parseKeyString(s: string): WindowKey & { srcPartition: number } {
  const parts: string[] = [];
  let cur = '';
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === '\\') {
      if (i + 1 >= s.length) throw new Error(`bad key (trailing escape): ${s}`);
      cur += s[++i];
    } else if (c === '|') {
      parts.push(cur);
      cur = '';
    } else cur += c;
  }
  parts.push(cur);
  if (parts.length !== 5) throw new Error(`bad key (expected 5 fields): ${s}`);
  const windowStart = Number(parts[3]);
  const srcPartition = Number(parts[4]);
  if (!Number.isSafeInteger(windowStart) || !Number.isInteger(srcPartition)) throw new Error(`bad key (start / partition): ${s}`);
  return { tenantId: parts[0], type: parts[1], window: parts[2], windowStart, srcPartition };
}

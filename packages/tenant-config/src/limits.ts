// A tenant's limits (S5-F1, S5-F6). Stored in tenant_limits (0012); a tenant without a row gets DEFAULT_TENANT_LIMITS.
// The defaults live HERE, in code, not in each service's environment: admin-api (which publishes the effective
// limits in config.changed) and the ingest nodes (which load them from Postgres on a cache miss, step 2b) must agree.
//
//   rate_per_s           sustained requests per second (token refill rate), > 0, at most 3 decimals
//   burst                bucket capacity; >= ceil(rate_per_s) so one second of the sustained rate always fits
//   max_payload_bytes    request body cap (413 above it); 256 .. 1 MiB, and <= the ingest node's BODY_LIMIT
//   max_inflight         concurrent requests per ingest node (step 7 bulkhead)
//   action_rate_per_min  outbound alert actions per minute (step 9a, alert storms)
//   action_concurrency   concurrent webhook deliveries for the tenant (step 9c bulkhead)
//   max_rules            rules the tenant may have (deleted ones do not count)

export interface TenantLimits {
  rate_per_s: number;
  burst: number;
  max_payload_bytes: number;
  max_inflight: number;
  action_rate_per_min: number;
  action_concurrency: number;
  max_rules: number;
}

export interface EffectiveLimits extends TenantLimits {
  /** row: the tenant's tenant_limits row; default: DEFAULT_TENANT_LIMITS. */
  source: 'row' | 'default';
  /** tenant_limits.version, 0 for the defaults. */
  version: number;
}

export const DEFAULT_TENANT_LIMITS: Readonly<TenantLimits> = Object.freeze({
  rate_per_s: 100,
  burst: 200,
  max_payload_bytes: 65_536,
  max_inflight: 64,
  action_rate_per_min: 60,
  action_concurrency: 4,
  max_rules: 100,
});

/** Bounds per field: the same as the CHECK constraints of 0012 (one source for the admin DTO and the tests). */
export const LIMIT_BOUNDS: Readonly<Record<keyof TenantLimits, { min: number; max: number; integer: boolean }>> = Object.freeze({
  rate_per_s: { min: 0.001, max: 1_000_000, integer: false },
  burst: { min: 1, max: 100_000_000, integer: true },
  max_payload_bytes: { min: 256, max: 1_048_576, integer: true },
  max_inflight: { min: 1, max: 10_000, integer: true },
  action_rate_per_min: { min: 1, max: 100_000, integer: true },
  action_concurrency: { min: 1, max: 256, integer: true },
  max_rules: { min: 0, max: 10_000, integer: true },
});

export const LIMIT_FIELDS = Object.keys(LIMIT_BOUNDS) as (keyof TenantLimits)[];

export interface LimitError {
  path: string;
  message: string;
}

/**
 * Check a full limits document (every field required: PUT replaces the document). `maxPayloadCeiling` is the
 * ingest BODY_LIMIT the operator configured (a tenant cannot be allowed more than the node accepts at all).
 */
export function validateLimits(input: unknown, maxPayloadCeiling = DEFAULT_TENANT_LIMITS.max_payload_bytes): { ok: true; limits: TenantLimits } | { ok: false; errors: LimitError[] } {
  const errors: LimitError[] = [];
  if (typeof input !== 'object' || input === null || Array.isArray(input)) return { ok: false, errors: [{ path: '', message: 'must be a JSON object' }] };
  const o = input as Record<string, unknown>;
  for (const k of Object.keys(o)) if (!(LIMIT_FIELDS as string[]).includes(k)) errors.push({ path: k, message: 'unknown field' });
  for (const f of LIMIT_FIELDS) {
    const v = o[f];
    const b = LIMIT_BOUNDS[f];
    if (typeof v !== 'number' || !Number.isFinite(v)) errors.push({ path: f, message: 'required, a number' });
    else if (b.integer && !Number.isInteger(v)) errors.push({ path: f, message: 'must be an integer' });
    else if (v < b.min || v > b.max) errors.push({ path: f, message: `must be in [${b.min}, ${b.max}]` });
    else if (f === 'rate_per_s' && Math.round(v * 1000) !== v * 1000) errors.push({ path: f, message: 'at most 3 decimals' });
  }
  if (errors.length === 0) {
    if ((o.burst as number) < Math.ceil(o.rate_per_s as number)) errors.push({ path: 'burst', message: 'must be >= ceil(rate_per_s): one second of the sustained rate must fit in the bucket' });
    if ((o.max_payload_bytes as number) > maxPayloadCeiling) errors.push({ path: 'max_payload_bytes', message: `must be <= ${maxPayloadCeiling} (the ingest BODY_LIMIT ceiling, LIMITS_MAX_PAYLOAD_BYTES)` });
  }
  if (errors.length > 0) return { ok: false, errors };
  const limits = Object.fromEntries(LIMIT_FIELDS.map((f) => [f, o[f] as number])) as unknown as TenantLimits;
  return { ok: true, limits };
}

/** A tenant_limits row (or no row) -> the effective limits. pg returns numeric(12,3) as a string. */
export function effectiveLimits(row: Record<string, unknown> | null | undefined): EffectiveLimits {
  if (!row || row.rate_per_s === null || row.rate_per_s === undefined) return { ...DEFAULT_TENANT_LIMITS, source: 'default', version: 0 };
  return {
    rate_per_s: Number(row.rate_per_s),
    burst: Number(row.burst),
    max_payload_bytes: Number(row.max_payload_bytes),
    max_inflight: Number(row.max_inflight),
    action_rate_per_min: Number(row.action_rate_per_min),
    action_concurrency: Number(row.action_concurrency),
    max_rules: Number(row.max_rules),
    source: 'row',
    version: Number(row.version),
  };
}

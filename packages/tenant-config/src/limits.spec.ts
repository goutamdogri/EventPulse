import { DEFAULT_TENANT_LIMITS, effectiveLimits, validateLimits } from './limits.js';
import { snapshotFromRow } from './snapshot.js';

const ok = { ...DEFAULT_TENANT_LIMITS };

describe('validateLimits', () => {
  it('accepts the defaults and a fractional rate with 3 decimals', () => {
    expect(validateLimits(ok)).toEqual({ ok: true, limits: ok });
    expect(validateLimits({ ...ok, rate_per_s: 0.5, burst: 1 }).ok).toBe(true);
  });

  it.each([
    ['missing field', { ...ok, burst: undefined }, 'burst'],
    ['unknown field', { ...ok, rate: 5 }, 'rate'],
    ['rate 0', { ...ok, rate_per_s: 0 }, 'rate_per_s'],
    ['rate with 4 decimals', { ...ok, rate_per_s: 1.2345 }, 'rate_per_s'],
    ['burst below one second of rate', { ...ok, rate_per_s: 100.5, burst: 100 }, 'burst'],
    ['burst not integer', { ...ok, burst: 1.5 }, 'burst'],
    ['payload too small', { ...ok, max_payload_bytes: 255 }, 'max_payload_bytes'],
    ['payload above the ingest ceiling', { ...ok, max_payload_bytes: 65_537 }, 'max_payload_bytes'],
    ['max_rules negative', { ...ok, max_rules: -1 }, 'max_rules'],
    ['string number', { ...ok, max_inflight: '5' }, 'max_inflight'],
  ])('%s -> error at %s', (_n, input, path) => {
    const r = validateLimits(input);
    expect(r.ok).toBe(false);
    expect(!r.ok && r.errors.map((e) => e.path)).toContain(path);
  });

  it('the payload ceiling is configurable', () => {
    expect(validateLimits({ ...ok, max_payload_bytes: 1_000_000 }, 1_048_576).ok).toBe(true);
  });

  it('non-objects are rejected', () => {
    for (const bad of [null, [], 'x', 3]) expect(validateLimits(bad).ok).toBe(false);
  });
});

describe('effectiveLimits / snapshotFromRow', () => {
  it('no row -> defaults, version 0', () => {
    expect(effectiveLimits(null)).toEqual({ ...DEFAULT_TENANT_LIMITS, source: 'default', version: 0 });
    expect(effectiveLimits({ rate_per_s: null })).toMatchObject({ source: 'default' });
  });

  it('a row: numeric(12,3) arrives as a string', () => {
    expect(effectiveLimits({ rate_per_s: '12.500', burst: 20, max_payload_bytes: 1024, max_inflight: 8, action_rate_per_min: 6, action_concurrency: 2, max_rules: 3, version: '4' })).toEqual({
      rate_per_s: 12.5,
      burst: 20,
      max_payload_bytes: 1024,
      max_inflight: 8,
      action_rate_per_min: 6,
      action_concurrency: 2,
      max_rules: 3,
      source: 'row',
      version: 4,
    });
  });

  it('snapshot of a tenant with nothing configured', () => {
    expect(snapshotFromRow({ tenant_id: 't', config_version: '0', config: null, tenant_config_version: null, rate_per_s: null, endpoint_ids: [] })).toEqual({
      tenantId: 't',
      version: 0,
      config: {},
      configVersion: 0,
      limits: { ...DEFAULT_TENANT_LIMITS, source: 'default', version: 0 },
      endpointIds: [],
    });
  });
});

import { RecordSerde, SUBJECT_CONFIG_CHANGED, latestSchema } from '@eventpulse/schema';
import { revocationGroup, revocationOf } from './revocation.js';

const serde = new RecordSerde<any>(undefined, { subject: SUBJECT_CONFIG_CHANGED, schema: latestSchema(SUBJECT_CONFIG_CHANGED).parsed });
serde.useWriterId(7);
const HASH = 'ab'.repeat(32);

const record = (o: Record<string, unknown> = {}) =>
  serde.encode({
    event_id: '00000000-0000-4000-8000-000000000001',
    tenant_id: 'acme',
    version: 3,
    changed_at: 0,
    config_json: '{}',
    kind: 'api_key',
    entity_id: HASH,
    entity_version: 2,
    deleted: true,
    entity_json: null,
    limits_json: '{}',
    endpoint_ids: [],
    ...o,
  });
const decode = (b: Buffer) => serde.decodeAsync(b);

describe('revocationOf (config.changed -> revocation)', () => {
  it('api_key deleted -> the full key hash and tenant', async () => {
    expect(await revocationOf({ kind: Buffer.from('api_key') }, record(), decode)).toEqual({ keyHash: HASH, tenant: 'acme' });
    expect(await revocationOf({ kind: 'api_key' }, record({ entity_id: HASH.toUpperCase() }), decode)).toEqual({ keyHash: HASH, tenant: 'acme' });
  });

  it('records without the kind header (pre Stage 5) are decoded', async () => {
    expect(await revocationOf(undefined, record(), decode)).toEqual({ keyHash: HASH, tenant: 'acme' });
  });

  it('a key creation (deleted false) is not a revocation', async () => {
    expect(await revocationOf({ kind: 'api_key' }, record({ deleted: false, entity_version: 1 }), decode)).toBeNull();
  });

  it('other kinds are skipped by header, without decoding', async () => {
    let decoded = 0;
    const counting = (b: Buffer) => {
      decoded++;
      return decode(b);
    };
    for (const k of ['tenant_config', 'limits', 'rule', 'endpoint', 'shard_map']) expect(await revocationOf({ kind: k }, record({ kind: k }), counting)).toBeNull();
    expect(decoded).toBe(0);
  });

  it('a malformed entity id or no value is ignored', async () => {
    expect(await revocationOf({ kind: 'api_key' }, record({ entity_id: 'not-a-hash' }), decode)).toBeNull();
    expect(await revocationOf({ kind: 'api_key' }, record({ entity_id: null }), decode)).toBeNull();
    expect(await revocationOf({ kind: 'api_key' }, null, decode)).toBeNull();
  });

  it('a group per node and process: every gateway sees every revocation', () => {
    expect(revocationGroup('gw-1', 'host', 42)).toBe('realtime-gateway.gw-1.host.42');
    expect(revocationGroup('gw-1', 'host', 42)).not.toBe(revocationGroup('gw-2', 'host', 42));
  });
});

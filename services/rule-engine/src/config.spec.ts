import { loadConfig } from './config.js';

describe('rule-engine config', () => {
  it('S6-F3: the transaction-pool URL; DATABASE_URL required', () => {
    const viaBouncer = { DATABASE_URL: 'postgres://u:p@localhost:6432/eventpulse_test' };
    expect(loadConfig(viaBouncer).databaseUrl).toBe(viaBouncer.DATABASE_URL);
    expect(() => loadConfig({})).toThrow(/DATABASE_URL/);
  });

  it('step 6c: an owner id per instance, and a config.changed group of its own (every instance sees every change)', () => {
    const a = loadConfig({ DATABASE_URL: 'postgres://x/y', HOSTNAME: 'rule-engine-7d9f-abc' });
    expect(a.ownerId).toBe(`rule-engine-7d9f-abc-${process.pid}`);
    expect(a.configGroupId).toBe(`rule-engine-config-${a.ownerId}`);
    const b = loadConfig({ DATABASE_URL: 'postgres://x/y', RULE_OWNER_ID: 'e2/1', RULE_CONFIG_GROUP_ID: 'cfg' });
    expect(b.ownerId).toBe('e2_1'); // safe in a group id and in the claim token (<owner>#<random>)
    expect(b.configGroupId).toBe('cfg-e2_1');
  });
});

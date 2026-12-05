import { loadConfig } from './config.js';

describe('rule-engine config (S6-F3 URLs)', () => {
  it('the leader lock uses the session URL: <db>_session behind PgBouncer, the URL itself when direct, or explicit', () => {
    expect(loadConfig({ DATABASE_URL: 'postgres://u:p@localhost:5434/x' }).databaseUrlSession).toBe('postgres://u:p@localhost:5434/x');
    const viaBouncer = { DATABASE_URL: 'postgres://u:p@localhost:6432/eventpulse_test' };
    const c = loadConfig(viaBouncer);
    expect(c.databaseUrl).toBe(viaBouncer.DATABASE_URL);
    expect(c.databaseUrlSession).toBe('postgres://u:p@localhost:6432/eventpulse_test_session');
    expect(loadConfig({ ...viaBouncer, DATABASE_URL_SESSION: 'postgres://s@h:1/d' }).databaseUrlSession).toBe('postgres://s@h:1/d');
    expect(() => loadConfig({})).toThrow(/DATABASE_URL/);
  });
});

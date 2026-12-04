import { deriveReplicaUrl, deriveSessionUrl, isPgBouncerUrl, pgUrlsFromEnv } from './urls.js';

describe('session URL derivation', () => {
  it('PgBouncer URL -> <db>_session on the same host and port', () => {
    expect(deriveSessionUrl('postgres://u:p@localhost:6432/eventpulse')).toBe('postgres://u:p@localhost:6432/eventpulse_session');
    expect(deriveSessionUrl('postgres://u:p@localhost:6432/eventpulse_test?x=1')).toBe('postgres://u:p@localhost:6432/eventpulse_test_session?x=1');
    expect(deriveSessionUrl('postgres://u:p@localhost:6432/eventpulse_session')).toBe('postgres://u:p@localhost:6432/eventpulse_session');
  });

  it('a direct Postgres URL is its own session URL; explicit always wins', () => {
    expect(deriveSessionUrl('postgres://u:p@localhost:5434/eventpulse')).toBe('postgres://u:p@localhost:5434/eventpulse');
    expect(deriveSessionUrl('postgres://u:p@localhost:6432/eventpulse', 'postgres://x@y:1/z')).toBe('postgres://x@y:1/z');
    expect(isPgBouncerUrl('postgres://h/db')).toBe(false);
    expect(isPgBouncerUrl('postgres://h:7000/db', 7000)).toBe(true);
  });

  it('pgUrlsFromEnv', () => {
    expect(pgUrlsFromEnv({ DATABASE_URL: 'postgres://u@h:6432/db' })).toEqual({
      url: 'postgres://u@h:6432/db', sessionUrl: 'postgres://u@h:6432/db_session', directUrl: 'postgres://u@h:6432/db',
      replicaUrl: 'postgres://u@h:6432/db_ro', viaPgBouncer: true,
    });
    expect(pgUrlsFromEnv({ DATABASE_URL: 'postgres://u@h:5434/db' }).replicaUrl).toBeUndefined();
    const e = pgUrlsFromEnv({ DATABASE_URL: 'postgres://u@h:6432/db', DATABASE_URL_DIRECT: 'postgres://u@h:5434/db', PGBOUNCER_PORT: '6432' });
    expect(e.directUrl).toBe('postgres://u@h:5434/db');
    expect(() => pgUrlsFromEnv({})).toThrow(/DATABASE_URL is required/);
  });
});

describe('replica URL derivation (S6-F2)', () => {
  it('PgBouncer URL -> <db>_ro; direct URL -> none; explicit wins', () => {
    expect(deriveReplicaUrl('postgres://u:p@localhost:6432/eventpulse_test')).toBe('postgres://u:p@localhost:6432/eventpulse_test_ro');
    expect(deriveReplicaUrl('postgres://u:p@localhost:6432/eventpulse_session')).toBe('postgres://u:p@localhost:6432/eventpulse_ro');
    expect(deriveReplicaUrl('postgres://u:p@localhost:5434/eventpulse')).toBeUndefined();
    expect(deriveReplicaUrl('postgres://u:p@localhost:5434/eventpulse', 'postgres://u:p@localhost:5436/eventpulse')).toBe('postgres://u:p@localhost:5436/eventpulse');
  });
});

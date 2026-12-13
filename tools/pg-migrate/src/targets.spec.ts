import { databaseName, parseTargetList, redact, resolveTargets } from './targets.ts';

const env = { POSTGRES_USER: 'u', POSTGRES_PASSWORD: 'p@ss', POSTGRES_DB: 'eventpulse' } as NodeJS.ProcessEnv;

describe('resolveTargets', () => {
  it('shards dev: s1 (core :5434) then s2..s4 on their compose ports, dev database', () => {
    const t = resolveTargets('shards', 'dev', env);
    expect(t.map((x) => x.id)).toEqual(['s1', 's2', 's3', 's4']);
    expect(t.map((x) => new URL(x.url).port)).toEqual(['5434', '5442', '5443', '5444']);
    expect(t.every((x) => databaseName(x.url) === 'eventpulse')).toBe(true);
    expect(new URL(t[0].url).password).toBe('p%40ss');
  });

  it('shards test: every database is the _test one', () => {
    expect(resolveTargets('shards', 'test', env).every((x) => databaseName(x.url) === 'eventpulse_test')).toBe(true);
  });

  it('directory: pg-directory :5437, directory / directory_test', () => {
    expect(resolveTargets('directory', 'dev', env).map((x) => [x.id, databaseName(x.url), new URL(x.url).port])).toEqual([['directory', 'directory', '5437']]);
    expect(databaseName(resolveTargets('directory', 'test', env)[0].url)).toBe('directory_test');
  });

  it('overrides win and a test override must name a test database', () => {
    const t = resolveTargets('shards', 'dev', { ...env, SHARD_URLS: 'a=postgres://x@h:1/d1,b=postgres://x@h:2/d2' });
    expect(t).toEqual([{ id: 'a', url: 'postgres://x@h:1/d1' }, { id: 'b', url: 'postgres://x@h:2/d2' }]);
    expect(() => resolveTargets('shards', 'test', { ...env, SHARD_URLS_TEST: 'a=postgres://x@h:1/prod' })).toThrow(/test/);
    expect(resolveTargets('directory', 'test', { ...env, DIRECTORY_URL_TEST: 'postgres://x@h:1/dir_test' })[0].id).toBe('directory');
  });

  it('core: DATABASE_URL_DIRECT (DATABASE_URL_DIRECT_TEST for test, which must name a test database)', () => {
    expect(resolveTargets('core', 'dev', { DATABASE_URL_DIRECT: 'postgres://u:p@postgres:5432/eventpulse' })).toEqual([{ id: 'core', url: 'postgres://u:p@postgres:5432/eventpulse' }]);
    expect(() => resolveTargets('core', 'dev', {})).toThrow(/DATABASE_URL_DIRECT/);
    expect(() => resolveTargets('core', 'test', { DATABASE_URL_DIRECT_TEST: 'postgres://u@h:1/eventpulse' })).toThrow(/test/);
    expect(resolveTargets('core', 'test', { DATABASE_URL_DIRECT_TEST: 'postgres://u@h:1/eventpulse_test' })[0].id).toBe('core');
  });

  it('needs credentials when there is no override', () => {
    expect(() => resolveTargets('shards', 'dev', {})).toThrow(/POSTGRES_USER/);
  });
});

describe('parseTargetList', () => {
  it('rejects malformed, duplicate and empty lists', () => {
    expect(() => parseTargetList('s1')).toThrow(/expected/);
    expect(() => parseTargetList('s1=mysql://x')).toThrow(/postgres/);
    expect(() => parseTargetList('s1=postgres://a/b,s1=postgres://a/c')).toThrow(/duplicate/);
    expect(() => parseTargetList(' , ')).toThrow(/empty/);
  });
});

it('redact hides the password only', () => {
  expect(redact('postgres://u:secret@h:1/db')).toBe('postgres://u:***@h:1/db');
  expect(redact('postgres://u@h:1/db')).toBe('postgres://u@h:1/db');
});

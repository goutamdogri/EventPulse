import { describe as describeVar, namesIn, parseDescriptions, parseEnvExample, placeholderFor, recordingEnv, renderTable } from './docs.ts';

describe('parseDescriptions', () => {
  it('reads "//   NAME   text" lines, joined names and deeper-indented continuation lines', () => {
    const src = [
      '// header',
      '//   PORT                       HTTP port (default 8021)',
      '//   RELAY_BACKOFF_INITIAL_MS / RELAY_BACKOFF_MAX_MS   after a failed cycle,',
      '//                              with jitter',
      '//   KAFKA_*                    packages/kafka-config',
      '//   RELAY_RETENTION_BATCH',
      'const x = 1;',
    ].join('\n');
    const d = parseDescriptions(src, 'f');
    expect(d.map((x) => [x.names, x.text])).toEqual([
      [['PORT'], 'HTTP port (default 8021)'],
      [['RELAY_BACKOFF_INITIAL_MS', 'RELAY_BACKOFF_MAX_MS'], 'after a failed cycle, with jitter'],
      [['KAFKA_*'], 'packages/kafka-config'],
      [['RELAY_RETENTION_BATCH'], ''],
    ]);
    expect(describeVar('KAFKA_BROKERS', d)?.text).toBe('packages/kafka-config');
    expect(describeVar('RELAY_BACKOFF_MAX_MS', d)?.source).toBe('f');
    expect(describeVar('RELAY_RETENTION_BATCH', d)).toBeUndefined(); // a bare name documents nothing
  });

  it('.env.example: the comment lines directly above NAME=, section headings reset', () => {
    const src = ['# --- Stage 2 ---', '# tenant (default) | event', 'KAFKA_KEY_MODE=', 'BARE=', '# a', '# b', 'TWO=x'].join('\n');
    expect(parseEnvExample(src, 'e').map((x) => [x.names[0], x.text])).toEqual([
      ['KAFKA_KEY_MODE', 'tenant (default) | event'],
      ['TWO', 'a b'],
    ]);
  });
});

describe('recording environment', () => {
  it('records every UPPER_CASE key read, holds only the placeholders given', () => {
    const { env, read } = recordingEnv({ DATABASE_URL: 'postgres://x' });
    expect(env.DATABASE_URL).toBe('postgres://x');
    expect(env.PORT).toBeUndefined();
    expect('KAFKA_BROKERS' in env).toBe(false);
    expect([...read].sort()).toEqual(['DATABASE_URL', 'KAFKA_BROKERS', 'PORT']);
  });

  it('placeholders by shape; names in an error message', () => {
    expect(placeholderFor('DATABASE_URL')).toMatch(/^postgres:\/\//);
    expect(placeholderFor('SCHEMA_REGISTRY_URL')).toMatch(/^http:\/\//);
    expect(placeholderFor('API_KEYS')).toContain(':');
    expect(namesIn('AUTH_SOURCE=postgres needs DATABASE_URL (api_keys)')).toEqual(['AUTH_SOURCE', 'DATABASE_URL']);
  });
});

it('renderTable marks secrets and lists the variables every service reads', () => {
  const t = renderTable('svc', [{ name: 'DATABASE_URL', text: 'a | b', source: 'packages/pg', secret: true }]);
  expect(t).toContain('| `DATABASE_URL` | yes | a \\| b | packages/pg |');
  expect(t).toContain('SHUTDOWN_DEADLINE_MS');
  expect(t).toContain('exit code 78');
});

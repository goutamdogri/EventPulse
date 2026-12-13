import { Writable } from 'node:stream';
import { addContextProvider, addLogContext, createLogger, levelFromEnv, lineLogger, slowRequestPolicy, textLogger, withLogContext } from './logger.js';
import { PinoNestLogger } from './nest.js';

function capture(level: 'debug' | 'info' = 'info') {
  const lines: any[] = [];
  const destination = new Writable({
    write(chunk, _enc, cb) {
      for (const l of String(chunk).split('\n').filter(Boolean)) lines.push(JSON.parse(l));
      cb();
    },
  });
  const logger = createLogger({ service: 'svc', version: 'v1', level, destination, env: { HOSTNAME: 'pod-1' } });
  return { logger, lines };
}

describe('createLogger', () => {
  it('one JSON object per line with ts, level (as text), service, version, pod, msg', () => {
    const { logger, lines } = capture();
    logger.info('hello');
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ level: 'info', service: 'svc', version: 'v1', pod: 'pod-1', msg: 'hello' });
    expect(new Date(lines[0].ts).toISOString()).toBe(lines[0].ts);
  });

  it('context fields from AsyncLocalStorage, nested contexts merge, and they do not leak out', async () => {
    const { logger, lines } = capture();
    await withLogContext({ request_id: 'r1', tenant_id: 't1' }, async () => {
      await new Promise((r) => setTimeout(r, 1)); // across an await
      logger.info('in request');
      withLogContext({ tenant_id: 't2' }, () => logger.info('nested'));
      addLogContext({ trace_id: 'abc' });
      logger.info('after add');
    });
    logger.info('outside');
    expect(lines.map((l) => [l.msg, l.request_id, l.tenant_id, l.trace_id])).toEqual([
      ['in request', 'r1', 't1', undefined],
      ['nested', 'r1', 't2', undefined],
      ['after add', 'r1', 't1', 'abc'],
      ['outside', undefined, undefined, undefined],
    ]);
  });

  it('context providers (the trace context of step 2b) add fields to every line', () => {
    const { logger, lines } = capture();
    addContextProvider(() => ({ span_id: 'span-9' }));
    logger.warn('x');
    expect(lines[0]).toMatchObject({ level: 'warn', span_id: 'span-9' });
  });

  it('redacts authorization, api keys, passwords and secrets wherever they appear', () => {
    const { logger, lines } = capture();
    logger.info({ req: { headers: { authorization: 'Bearer k', 'x-api-key': 'k2', host: 'h' } }, db: { password: 'p' }, endpoint: { secret: 's' }, password: 'top' }, 'req');
    expect(lines[0].req.headers).toEqual({ authorization: '[redacted]', 'x-api-key': '[redacted]', host: 'h' });
    expect(lines[0].db.password).toBe('[redacted]');
    expect(lines[0].endpoint.secret).toBe('[redacted]');
    expect(lines[0].password).toBe('[redacted]');
  });

  it('level: LOG_LEVEL wins; LOG_ENABLED=true is the old verbose switch (debug), else info; a bad level is an error', () => {
    expect(levelFromEnv({ LOG_LEVEL: 'WARN' })).toBe('warn');
    expect(levelFromEnv({ LOG_ENABLED: 'true' })).toBe('debug');
    expect(levelFromEnv({ LOG_ENABLED: 'false' })).toBe('info');
    expect(levelFromEnv({})).toBe('info');
    expect(() => levelFromEnv({ LOG_LEVEL: 'loud' })).toThrow(/LOG_LEVEL/);
    const { logger, lines } = capture('info');
    logger.debug('hidden');
    lineLogger(logger, 'debug')('also hidden');
    lineLogger(logger)('shown');
    expect(lines.map((l) => l.msg)).toEqual(['shown']);
  });

  it('slow-request sampling: only above LOG_SLOW_MS, at LOG_SAMPLE_RATE', () => {
    const always = slowRequestPolicy({ LOG_SLOW_MS: '100', LOG_SAMPLE_RATE: '1' });
    expect(always(99)).toBe(false);
    expect(always(100)).toBe(true);
    expect(slowRequestPolicy({ LOG_SLOW_MS: '100', LOG_SAMPLE_RATE: '0.5' }, () => 0.7)(500)).toBe(false);
  });

  it('PinoNestLogger: Nest lines become JSON with the Nest context; errors keep their stack', () => {
    const { logger, lines } = capture('debug');
    const nest = new PinoNestLogger(logger);
    nest.log('Mapped {/v1/events, POST} route', 'RouterExplorer');
    nest.error('boom', 'Error: boom\n    at x', 'ExceptionHandler');
    nest.error(new Error('as error'));
    expect(lines[0]).toMatchObject({ level: 'info', msg: 'Mapped {/v1/events, POST} route', nest_context: 'RouterExplorer' });
    expect(lines[1]).toMatchObject({ level: 'error', msg: 'boom', nest_context: 'ExceptionHandler', stack: 'Error: boom\n    at x' });
    expect(lines[2]).toMatchObject({ level: 'error', msg: 'as error' });
    expect(lines[2].err.stack).toContain('as error');
  });

  it('textLogger: console-style calls (several args, errors) become one JSON line; the pino shape passes through', () => {
    const { logger, lines } = capture('debug');
    const t = textLogger(logger);
    t.error('[pg idle client error]', 'conn reset');
    t.error(new Error('boom'));
    t.warn('stop failed:', new Error('E2'), 42);
    t.info({ partition: 3 }, 'assigned %s', 'p3');
    t.debug('x %d', 7);
    expect(lines.map((l) => [l.level, l.msg])).toEqual([
      ['error', '[pg idle client error] conn reset'],
      ['error', 'boom'],
      ['warn', 'stop failed: E2 42'],
      ['info', 'assigned p3'],
      ['debug', 'x 7'],
    ]);
    expect(lines[1].err.stack).toContain('boom');
    expect(lines[2].err.message).toBe('E2');
    expect(lines[3].partition).toBe(3);
  });
});

import { hostname } from 'node:os';
import { loadConfig } from './config.js';

describe('realtime-gateway config', () => {
  it('defaults', () => {
    expect(loadConfig({})).toEqual({ port: 8120, instanceId: hostname(), shutdownTimeoutMs: 25_000, logLevel: 'info', production: false });
  });

  it('reads every documented variable', () => {
    const c = loadConfig({ PORT: '8121', GW_INSTANCE_ID: 'gw-2', GW_SHUTDOWN_TIMEOUT_MS: '5000', LOG_LEVEL: 'debug', NODE_ENV: 'production' });
    expect(c).toEqual({ port: 8121, instanceId: 'gw-2', shutdownTimeoutMs: 5000, logLevel: 'debug', production: true });
  });

  it.each([
    [{ PORT: 'abc' }, /PORT must be a number/],
    [{ PORT: '70000' }, /PORT must be <= 65535/],
    [{ PORT: '-1' }, /PORT must be >= 0/],
    [{ GW_INSTANCE_ID: 'bad id' }, /GW_INSTANCE_ID/],
    [{ GW_SHUTDOWN_TIMEOUT_MS: '10' }, /GW_SHUTDOWN_TIMEOUT_MS must be >= 1000/],
    [{ LOG_LEVEL: 'loud' }, /LOG_LEVEL must be one of/],
  ])('fails fast with the variable name: %j', (env, msg) => {
    expect(() => loadConfig(env)).toThrow(msg);
  });
});

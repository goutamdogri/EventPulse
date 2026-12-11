import { CloseCode, closeAction, ERROR_CODES } from './codes.js';
import { SUB_ID_PATTERN } from './limits.js';

describe('close codes', () => {
  it('application codes are in the 4000-4999 range RFC 6455 leaves to applications', () => {
    for (const [name, code] of Object.entries(CloseCode)) {
      if (code >= 4000) expect(code, name).toBeLessThan(5000);
      else expect([1000, 1001, 1009, 1012], name).toContain(code);
    }
  });

  it('codes are unique', () => {
    const codes = Object.values(CloseCode);
    expect(new Set(codes).size).toBe(codes.length);
  });

  it('maps every code to a client action', () => {
    expect(closeAction(CloseCode.UNAUTHORIZED)).toBe('reconnect_new_ticket');
    expect(closeAction(CloseCode.REVOKED)).toBe('reconnect_new_ticket');
    expect(closeAction(CloseCode.REAUTH)).toBe('reconnect_new_ticket');
    expect(closeAction(CloseCode.SLOW)).toBe('backoff_then_reconnect');
    expect(closeAction(CloseCode.POLICY)).toBe('backoff_then_reconnect');
    expect(closeAction(CloseCode.FORBIDDEN)).toBe('stop');
    expect(closeAction(CloseCode.SERVICE_RESTART)).toBe('reconnect');
    expect(closeAction(1006)).toBe('reconnect'); // abnormal close (network): reconnect
  });

  it('error codes are unique', () => {
    expect(new Set(ERROR_CODES).size).toBe(ERROR_CODES.length);
  });
});

describe('subscription id pattern', () => {
  it('accepts ids that need no JSON escaping and rejects the rest', () => {
    expect(SUB_ID_PATTERN.test('s1')).toBe(true);
    expect(SUB_ID_PATTERN.test('overview_1m-count')).toBe(true);
    for (const bad of ['', 'a"b', 'a\\b', 'x'.repeat(33), 'a b', 'é']) expect(SUB_ID_PATTERN.test(bad), bad).toBe(false);
  });
});

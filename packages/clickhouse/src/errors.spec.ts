import { ClickHouseError } from '@clickhouse/client';
import { chErrorName, classifyChError } from './errors.js';

const chErr = (type: string, code = '0') => new ClickHouseError({ message: `${type} happened`, code, type });

describe('classifyChError', () => {
  it.each([
    ['CANNOT_PARSE_TEXT', 'permanent'],
    ['TYPE_MISMATCH', 'permanent'],
    ['CANNOT_PARSE_UUID', 'permanent'],
    ['UNKNOWN_TABLE', 'config'],
    ['NO_SUCH_COLUMN_IN_TABLE', 'config'],
    ['AUTHENTICATION_FAILED', 'config'],
    ['TOO_MANY_PARTS', 'retryable'],
    ['MEMORY_LIMIT_EXCEEDED', 'retryable'],
    ['TIMEOUT_EXCEEDED', 'retryable'],
    ['SOMETHING_NEW', 'retryable'],
  ])('server error %s is %s', (type, kind) => {
    expect(classifyChError(chErr(type))).toBe(kind);
  });

  it('network errors are retryable', () => {
    expect(classifyChError(Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' }))).toBe('retryable');
    expect(classifyChError(new Error('Timeout error.'))).toBe('retryable');
  });

  it('an injected fault is classified by its code', () => {
    expect(classifyChError({ code: 'CANNOT_PARSE_TEXT' })).toBe('permanent');
    expect(chErrorName({ code: 'ECONNRESET' })).toBe('ECONNRESET');
    expect(chErrorName(undefined)).toBe('none');
  });
});

// What a failed ClickHouse call means for a sink (S4-F1). Three answers:
//
//   retryable   the server is down, slow, overloaded or temporarily refusing (network errors, timeouts,
//               TOO_MANY_PARTS, MEMORY_LIMIT_EXCEEDED, 5xx). Retry the SAME batch with the SAME dedup token,
//               without limit, and let the consumer lag grow. Never dead-letter: the data is fine.
//   permanent   THIS data cannot be inserted (CANNOT_PARSE_*, TYPE_MISMATCH, out-of-range values...). Retrying the
//               same rows never helps: bisect the batch to find the row(s), dead-letter them, insert the rest.
//   config      the schema or the credentials are wrong (unknown table or column, auth, access). Retrying will not
//               help until a human fixes it, but the data is fine, so it BLOCKS like a retryable error (and is
//               logged and counted separately) instead of dead-lettering every record.
//
// The same split as packages/retry's classifier (block vs isolate-then-DLQ), for ClickHouse's error names.

export type ChErrorKind = 'retryable' | 'permanent' | 'config';

/** Error names (ClickHouseError.type) of bad DATA. */
export const PERMANENT_TYPES = new Set([
  'CANNOT_PARSE_TEXT',
  'CANNOT_PARSE_ESCAPE_SEQUENCE',
  'CANNOT_PARSE_QUOTED_STRING',
  'CANNOT_PARSE_INPUT_ASSERTION_FAILED',
  'CANNOT_PARSE_DATE',
  'CANNOT_PARSE_DATETIME',
  'CANNOT_PARSE_NUMBER',
  'CANNOT_PARSE_UUID',
  'CANNOT_PARSE_BOOL',
  'CANNOT_READ_ALL_DATA',
  'INCORRECT_DATA',
  'TYPE_MISMATCH',
  'ILLEGAL_TYPE_OF_ARGUMENT',
  'VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE',
  'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN',
  'ARGUMENT_OUT_OF_BOUND',
  'TOO_LARGE_STRING_SIZE',
  'UNKNOWN_FIELD',
]);

/** Error names of a wrong schema or wrong credentials. */
export const CONFIG_TYPES = new Set([
  'UNKNOWN_TABLE',
  'UNKNOWN_DATABASE',
  'UNKNOWN_IDENTIFIER',
  'NO_SUCH_COLUMN_IN_TABLE',
  'THERE_IS_NO_COLUMN',
  'AUTHENTICATION_FAILED',
  'REQUIRED_PASSWORD',
  'ACCESS_DENIED',
  'UNKNOWN_USER',
  'READONLY',
  'SYNTAX_ERROR',
]);

/** The error name: ClickHouseError.type, or an injected fault's / Node error's .code. */
export function chErrorName(e: unknown): string {
  const o = e as { type?: unknown; code?: unknown };
  if (typeof o?.type === 'string' && o.type) return o.type;
  if (typeof o?.code === 'string' && o.code) return o.code;
  return 'none';
}

export function classifyChError(e: unknown): ChErrorKind {
  const name = chErrorName(e);
  if (PERMANENT_TYPES.has(name)) return 'permanent';
  if (CONFIG_TYPES.has(name)) return 'config';
  return 'retryable'; // network, timeouts, TOO_MANY_PARTS, MEMORY_LIMIT_EXCEEDED, 5xx, anything unknown
}

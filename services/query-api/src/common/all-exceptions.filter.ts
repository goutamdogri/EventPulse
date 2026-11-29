// The error format of every EventPulse API: { statusCode, error, message, reason? } (docs/api-contract.md).
import { ArgumentsHost, Catch, ExceptionFilter, HttpException } from '@nestjs/common';
import type { Response } from 'express';
import { chErrorName } from '@eventpulse/clickhouse';
import { BadRequest } from '../query/range.js';

@Catch()
export class AllExceptionsFilter implements ExceptionFilter {
  catch(err: any, host: ArgumentsHost) {
    const res = host.switchToHttp().getResponse<Response>();
    if (err instanceof HttpException) return res.status(err.getStatus()).json(err.getResponse());
    if (err instanceof BadRequest) return res.status(400).json({ statusCode: 400, error: 'Bad Request', message: err.message });
    const name = err?.code !== undefined || err?.type !== undefined ? chErrorName(err) : '';
    // ClickHouse limits of the query_api profile: the query was too expensive, not the server broken.
    if (name === 'TIMEOUT_EXCEEDED') return res.status(504).json({ statusCode: 504, error: 'Gateway Timeout', message: 'the query took longer than QUERY_MAX_EXECUTION_S', reason: 'query_timeout' });
    if (name === 'TOO_MANY_ROWS_OR_BYTES' || name === 'TOO_MANY_ROWS') return res.status(422).json({ statusCode: 422, error: 'Unprocessable Entity', message: 'the result is too large: narrow the range or the types', reason: 'result_too_large' });
    if (['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'Timeout error.'].includes(err?.code) || /ECONNREFUSED|socket hang up|Timeout error/.test(String(err?.message))) {
      return res.status(503).set('Retry-After', '1').json({ statusCode: 503, error: 'Service Unavailable', message: 'the analytics store is unavailable', reason: 'clickhouse_unavailable' });
    }
    console.error('[unhandled]', err);
    return res.status(500).json({ statusCode: 500, error: 'Internal Server Error' });
  }
}

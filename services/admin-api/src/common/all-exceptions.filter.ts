// Errors -> responses, and the result label of ep_admin_config_puts_total for PUTs.
//   HttpException as is (400 validation, 401, 404, 412, 413...)
//   Postgres / connection trouble the classifier calls TRANSIENT_* -> 503 + Retry-After (the change did NOT happen:
//   its transaction rolled back), everything else 500.
//   Step 6b: a write a shard still fences after the retries (EP001 / EP002) -> 503 tenant_migrating + Retry-After.
import { ArgumentsHost, Catch, HttpException, HttpStatus } from '@nestjs/common';
import type { ExceptionFilter } from '@nestjs/common';
import type { Request, Response } from 'express';
import { classifyError } from '@eventpulse/retry';
import { fenceCode } from '@eventpulse/shard-router';
import { httpOf } from '../directory/directory.service.js';
import type { AdminMetrics, PutResult } from '../observability/metrics.js';
import { logger } from '../log.js';

function resultOf(status: number): PutResult {
  if (status === 404) return 'not_found';
  if (status === 412) return 'precondition_failed';
  if (status === 503) return 'unavailable';
  if (status >= 400 && status < 500) return 'invalid';
  return 'error';
}

@Catch()
export class AllExceptionsFilter implements ExceptionFilter {
  constructor(private readonly metrics: AdminMetrics, private readonly retryAfterS: number) {}

  catch(e0: unknown, host: ArgumentsHost) {
    const e = httpOf(e0); // S6-F5: NotPlacedError 404, DirectoryUnavailableError 503, DirectoryConflictError 409
    const http = host.switchToHttp();
    const req = http.getRequest<Request>();
    const res = http.getResponse<Response>();
    let status: number;
    let body: unknown;
    if (e instanceof HttpException) {
      status = e.getStatus();
      const r = e.getResponse();
      body = typeof r === 'string' ? { statusCode: status, message: r } : { statusCode: status, ...(r as object) };
    } else if (fenceCode(e0) !== null) {
      // step 6b: still fenced after the retries (a cutover freeze longer than the retry budget): nothing was written
      status = HttpStatus.SERVICE_UNAVAILABLE;
      body = { statusCode: status, error: 'tenant_migrating', message: 'the tenant is being moved to another shard; retry shortly' };
    } else {
      const cls = classifyError(e);
      status = cls === 'TRANSIENT_SYSTEMIC' || cls === 'TRANSIENT_RECORD' ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.INTERNAL_SERVER_ERROR;
      body = { statusCode: status, error: status === 503 ? 'unavailable' : 'internal_error', message: (e as Error)?.message ?? String(e) };
      if (status === 500) logger.error('[admin-api] unhandled', e);
    }
    if (status === 503) res.setHeader('Retry-After', String(this.retryAfterS));
    // ep_admin_config_puts_total is the Stage 3 series of the CONFIG document only; every write kind is in
    // ep_admin_writes_total (AdminMetrics.track).
    if (req.method === 'PUT' && /^\/v1\/admin\/tenants\/[^/]+\/config\/?$/.test(req.path)) this.metrics.puts.labels(resultOf(status)).inc();
    if (!res.headersSent) res.status(status).json(body);
  }
}

// Tenant from the API key only (S1; shared with query-api through packages/tenant-auth since S4-F8).
// AUTH_SOURCE=env (default): API_KEYS. AUTH_SOURCE=postgres: api_keys (hashed) through the key:{sha256} cache
// (S5-F5: L1 + redis-cache, invalidated by config.changed kind api_key), API_KEYS as fallback.
// The key store failing (CacheOriginError / CacheOverloadError) is a 503 (all-exceptions.filter), never a 401.
import { CanActivate, ExecutionContext, Inject, Injectable, UnauthorizedException, createParamDecorator } from '@nestjs/common';
import { UnauthorizedError, authenticate } from '@eventpulse/tenant-auth';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import { KEY_RESOLVER } from '../tenant-cache/tenant-cache.module.js';

@Injectable()
export class ApiKeyGuard implements CanActivate {
  constructor(@Inject(KEY_RESOLVER) private readonly resolver: KeyResolver) {}

  async canActivate(ctx: ExecutionContext): Promise<boolean> {
    const req = ctx.switchToHttp().getRequest();
    // S5-F1: POST /v1/events was already authenticated by the limits middleware (before the body was read).
    // Only server code sets req.tenantId; a client cannot (it is not a header or a body field).
    if (typeof req.tenantId === 'string' && req.tenantId) return true;
    try {
      req.tenantId = await authenticate(this.resolver, req.headers['authorization']); // never from the body
    } catch (e) {
      if (e instanceof UnauthorizedError) throw new UnauthorizedException(e.message);
      throw e;
    }
    return true;
  }
}

export const TenantId = createParamDecorator((_d: unknown, ctx: ExecutionContext) => ctx.switchToHttp().getRequest().tenantId as string);

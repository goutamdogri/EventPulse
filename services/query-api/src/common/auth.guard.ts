// The tenant comes ONLY from the API key (packages/tenant-auth). No endpoint takes a tenant parameter.
// S5-F5: the resolver is the key:{sha256} cache (src/tenant-cache), API_KEYS as fallback. A failing key store is a
// 503 (all-exceptions.filter), never a 401.
import { CanActivate, ExecutionContext, Inject, Injectable, UnauthorizedException, createParamDecorator } from '@nestjs/common';
import { UnauthorizedError, authenticate } from '@eventpulse/tenant-auth';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import { KEY_RESOLVER } from '../tenant-cache/tenant-cache.js';

@Injectable()
export class ApiKeyGuard implements CanActivate {
  constructor(@Inject(KEY_RESOLVER) private readonly resolver: KeyResolver) {}

  async canActivate(ctx: ExecutionContext): Promise<boolean> {
    const req = ctx.switchToHttp().getRequest();
    try {
      req.tenantId = await authenticate(this.resolver, req.headers['authorization']);
    } catch (e) {
      if (e instanceof UnauthorizedError) throw new UnauthorizedException(e.message);
      throw e;
    }
    return true;
  }
}

export const TenantId = createParamDecorator((_d: unknown, ctx: ExecutionContext) => ctx.switchToHttp().getRequest().tenantId as string);

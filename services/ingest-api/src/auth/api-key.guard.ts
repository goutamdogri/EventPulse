// Tenant from the API key only (S1; shared with query-api through packages/tenant-auth since S4-F8).
// AUTH_SOURCE=env (default): API_KEYS. AUTH_SOURCE=postgres: api_keys (hashed), cached, API_KEYS as fallback.
import { CanActivate, ExecutionContext, Inject, Injectable, OnModuleDestroy, UnauthorizedException, createParamDecorator } from '@nestjs/common';
import pg from 'pg';
import { UnauthorizedError, authenticate, resolverFor } from '@eventpulse/tenant-auth';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';

@Injectable()
export class ApiKeyGuard implements CanActivate, OnModuleDestroy {
  private readonly resolver: KeyResolver;
  private readonly pool?: pg.Pool;

  constructor(@Inject(CONFIG) cfg: Pick<AppConfig, 'apiKeys'> & Partial<Pick<AppConfig, 'auth'>>) {
    const auth = cfg.auth ?? { source: 'env' as const, cacheTtlMs: 30_000 };
    if (auth.source === 'postgres') {
      this.pool = new pg.Pool({ connectionString: auth.databaseUrl, max: 4, application_name: 'ingest-api-auth' });
      this.pool.on('error', () => undefined);
    }
    this.resolver = resolverFor(auth.source, { pool: this.pool, apiKeys: cfg.apiKeys, ttlMs: auth.cacheTtlMs });
  }

  async canActivate(ctx: ExecutionContext): Promise<boolean> {
    const req = ctx.switchToHttp().getRequest();
    try {
      req.tenantId = await authenticate(this.resolver, req.headers['authorization']); // never from the body
    } catch (e) {
      if (e instanceof UnauthorizedError) throw new UnauthorizedException(e.message);
      throw e;
    }
    return true;
  }

  async onModuleDestroy() {
    await this.pool?.end().catch(() => undefined);
  }
}

export const TenantId = createParamDecorator((_d: unknown, ctx: ExecutionContext) => ctx.switchToHttp().getRequest().tenantId as string);

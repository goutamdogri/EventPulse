// The tenant comes ONLY from the API key (packages/tenant-auth). No endpoint takes a tenant parameter.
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

  constructor(@Inject(CONFIG) cfg: Pick<AppConfig, 'auth'>) {
    if (cfg.auth.source === 'postgres') {
      this.pool = new pg.Pool({ connectionString: cfg.auth.databaseUrl, max: 4, application_name: 'query-api-auth' });
      this.pool.on('error', () => undefined);
    }
    this.resolver = resolverFor(cfg.auth.source, { pool: this.pool, apiKeys: cfg.auth.apiKeys, ttlMs: cfg.auth.cacheTtlMs });
  }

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

  async onModuleDestroy() {
    await this.pool?.end().catch(() => undefined);
  }
}

export const TenantId = createParamDecorator((_d: unknown, ctx: ExecutionContext) => ctx.switchToHttp().getRequest().tenantId as string);

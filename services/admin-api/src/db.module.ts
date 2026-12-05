import { Global, Inject, Injectable, Module, OnApplicationShutdown } from '@nestjs/common';
import type { Pool } from 'pg';
import { createPool } from '@eventpulse/pg';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';

export const PG_POOL = Symbol('PG_POOL');

@Injectable()
class DbShutdown implements OnApplicationShutdown {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}
  async onApplicationShutdown() {
    await this.pool.end();
  }
}

@Global()
@Module({
  providers: [
    {
      provide: PG_POOL,
      inject: [CONFIG],
      useFactory: (c: AppConfig) => {
        // S6-F3: through PgBouncer (transaction mode), so no statement_timeout startup parameter. The limit is
        // enforced per transaction (SET LOCAL, TenantWriteService) and per read by the client (query_timeout).
        return createPool({ url: c.databaseUrl, name: 'admin-api', max: c.pgPoolMax, queryTimeoutMs: c.pgStatementTimeoutMs });
      },
    },
    DbShutdown,
  ],
  exports: [PG_POOL],
})
export class DbModule {}

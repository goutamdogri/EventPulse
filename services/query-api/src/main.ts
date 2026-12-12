// services/query-api (S4-F8): tenant-scoped aggregates (Path B / Path A), raw event lookup and pagination, freshness.
// docs/api-contract.md "Query API". GET /healthz /readyz /metrics.
import { logger, pinoLogger } from './log.js';
import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module.js';
import { appLifecycle, configureApp } from './bootstrap.js';
import { loadConfig, preloadConfig } from './config.js';
import { loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import { PinoNestLogger } from '@eventpulse/logger';

async function main() {
  preloadConfig(loadConfigOrExit('query-api', loadConfig));
  logHeap('query-api');
  const app = await NestFactory.create<NestExpressApplication>(AppModule, { logger: new PinoNestLogger(pinoLogger) });
  const cfg = configureApp(app);
  appLifecycle(app).installSignalHandlers();
  await app.listen(cfg.port, '0.0.0.0');
  logger.info(`query-api listening on :${cfg.port} pid=${process.pid} clickhouse=${cfg.clickhouse.url}/${cfg.clickhouse.database} as ${cfg.clickhouse.username} auth=${cfg.auth.source}`);
}
void main().catch((err) => {
  logger.error(err);
  process.exitCode = 1;
});

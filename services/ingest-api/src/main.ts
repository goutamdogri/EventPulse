import { logger, pinoLogger } from './log.js';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module.js';
import { appLifecycle, configureApp } from './bootstrap.js';
import { loadConfig, preloadConfig } from './config.js';
import { loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import { PinoNestLogger } from '@eventpulse/logger';
import { badModeFrom } from './common/bad-mode.js';

async function main() {
  preloadConfig(loadConfigOrExit('ingest-api', loadConfig));
  logHeap('ingest-api');
  // S7 step 7b: a rollback-drill build (never a release image) that dies at start, after its config was validated
  const bad = badModeFrom();
  if (bad) logger.warn(`EP_BAD_MODE=${bad.mode}: a deliberately bad build for the rollback drill (S7 step 7b)`);
  if (bad?.mode === 'crashloop') {
    logger.error('EP_BAD_MODE=crashloop: exiting at start');
    process.exit(1);
  }
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bodyParser: false,
    logger: new PinoNestLogger(pinoLogger), // JSON lines, the level is LOG_LEVEL (packages/logger)
  });
  const cfg = configureApp(app);
  appLifecycle(app).installSignalHandlers();
  await app.listen(cfg.port, '0.0.0.0');
  logger.info(`ingest-api listening on :${cfg.port} pid=${process.pid}`);
}
void main().catch((err) => {
  logger.error(err);
  process.exitCode = 1;
});

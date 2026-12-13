// The service's logger (Stage 7 step 2a, packages/logger): JSON lines on stdout. Imported first by main.ts, so it is
// also the process logger every shared package writes through (getLogger()).
//   logger     console-style calls (several arguments, errors) and the pino shape logger.info({ field }, 'msg')
//   debugLog   the Stage 0-6 `log(line)` callbacks: per-batch and per-assignment chatter, so debug level
//              (LOG_ENABLED=true still turns it on: it maps to LOG_LEVEL=debug)
import { createLogger, lineLogger, textLogger } from '@eventpulse/logger';
import type { Logger, TextLogger } from '@eventpulse/logger';

export const pinoLogger: Logger = createLogger({ service: process.env.SERVICE_NAME || 'sink-clickhouse' });
export const logger: TextLogger = textLogger(pinoLogger);
export const debugLog: (line: string) => void = lineLogger(pinoLogger, 'debug');

// The preload: node --import @eventpulse/telemetry/register dist/main.js   (Stage 7 step 2b)
//
// ESM: the module hook (import-in-the-middle, through @opentelemetry/instrumentation/hook.mjs) must be registered
// before the app's import graph is loaded, which is why this runs as --import and not as an import inside main.ts
// (static imports are all linked before main.ts runs). The image's entrypoint imports this file first, then the app.
// The service name: SERVICE_NAME, else the package name of the working directory (services/<name>).
import { readFileSync } from 'node:fs';
import { register } from 'node:module';
import { resolve } from 'node:path';
import { startTelemetry } from './sdk.js';

function serviceName(): string {
  if (process.env.SERVICE_NAME) return process.env.SERVICE_NAME;
  try {
    const name = JSON.parse(readFileSync(resolve(process.cwd(), 'package.json'), 'utf8')).name as string;
    return name.replace(/^@[^/]+\//, '');
  } catch {
    return 'eventpulse';
  }
}

if ((process.env.OTEL_SDK_DISABLED ?? '').toLowerCase() !== 'true') {
  register('@opentelemetry/instrumentation/hook.mjs', import.meta.url);
  startTelemetry({ service: serviceName() });
}

// realtime-gateway env (Stage 9). Every variable of the service is documented here, added by the step that uses it
// (docs/plans/stage-9-server-build-plan.md). Parsed and validated once at startup: a bad value stops the process with
// the variable's name (cloud-readiness rule 1). Secrets are never logged.
//
// Step 0 (lifecycle):
//   PORT                     HTTP: /healthz /readyz /metrics /debug/stats, later the WS and SSE routes (8120)
//   GW_INSTANCE_ID           instance identity in logs, metrics and the Kafka client id (default: the hostname; a pod
//                            name in Kubernetes)
//   GW_SHUTDOWN_TIMEOUT_MS   SIGTERM -> exit within this, connections or not (25000; keep it below the pod's
//                            terminationGracePeriodSeconds)
//   LOG_LEVEL                debug | info | warn | error (info)
//   NODE_ENV                 production refuses the dev-only knobs added in later steps

import { hostname } from 'node:os';
import { envEnum, envInt } from '@eventpulse/kafka-config';
import type { Env } from '@eventpulse/kafka-config';

export const LOG_LEVELS = ['debug', 'info', 'warn', 'error'] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];

export interface GatewayConfig {
  port: number;
  instanceId: string;
  shutdownTimeoutMs: number;
  logLevel: LogLevel;
  production: boolean;
}

const INSTANCE_ID = /^[A-Za-z0-9._-]{1,64}$/;

export function loadConfig(env: Env = process.env): GatewayConfig {
  const instanceId = env.GW_INSTANCE_ID || hostname();
  if (!INSTANCE_ID.test(instanceId)) throw new Error(`GW_INSTANCE_ID must be 1-64 of A-Z a-z 0-9 . _ -, got "${instanceId}"`);
  const port = envInt(env, 'PORT', 8120, 0);
  if (port > 65535) throw new Error(`PORT must be <= 65535, got ${port}`);
  return {
    port,
    instanceId,
    shutdownTimeoutMs: envInt(env, 'GW_SHUTDOWN_TIMEOUT_MS', 25_000, 1_000),
    logLevel: envEnum(env, 'LOG_LEVEL', LOG_LEVELS, 'info'),
    production: env.NODE_ENV === 'production',
  };
}

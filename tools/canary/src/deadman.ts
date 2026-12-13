// The deadman checker (Stage 7 step 4b, S7-F9): who watches the watchers. Prometheus always fires the Watchdog alert;
// Alertmanager routes it here (POST /heartbeat) every minute. If the heartbeats stop for DEADMAN_SILENCE_MS (default
// 3 min), the alerting pipeline itself is broken (Prometheus down, rules not evaluated, Alertmanager down, the route
// broken): this process raises the alarm on a path that needs none of them (an error log line, and a POST to
// DEADMAN_ALERT_URL), once, and resolves it when the heartbeats come back. Pure state machine; main.ts wires it.
import { Counter, Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export type DeadmanEvent = { kind: 'alarm'; silentForMs: number; lastBeatAt: number | null } | { kind: 'resolved'; silentForMs: number };

export interface DeadmanMetrics {
  beats: Counter<string>;
  age: Gauge<string>;
  alarm: Gauge<string>;
  notifications: Counter<string>;
}

export function deadmanMetrics(registers: Registry[]): DeadmanMetrics {
  return {
    beats: new Counter({ name: 'ep_deadman_heartbeats_total', help: 'Watchdog notifications received from Alertmanager.', registers }),
    age: new Gauge({ name: 'ep_deadman_last_heartbeat_age_seconds', help: 'Seconds since the last Watchdog notification (since start, before the first).', registers }),
    alarm: new Gauge({ name: 'ep_deadman_alarm', help: '1 while the alerting pipeline is silent past DEADMAN_SILENCE_MS (the alarm went out).', registers }),
    notifications: new Counter({ name: 'ep_deadman_notifications_total', help: 'Alarms and resolutions sent to DEADMAN_ALERT_URL, by kind and result.', labelNames: ['kind', 'result'], registers }),
  };
}

export class Deadman {
  private lastBeatAt: number | null = null;
  private alarmed = false;
  private readonly o: { silenceMs: number; now: () => number; startedAt: number; metrics?: DeadmanMetrics };

  constructor(o: { silenceMs: number; now: () => number; startedAt: number; metrics?: DeadmanMetrics }) {
    this.o = o;
  }

  beat(): DeadmanEvent | null {
    const now = this.o.now();
    const silentForMs = now - (this.lastBeatAt ?? this.o.startedAt);
    this.lastBeatAt = now;
    this.o.metrics?.beats.inc();
    if (!this.alarmed) return null;
    this.alarmed = false;
    this.o.metrics?.alarm.set(0);
    return { kind: 'resolved', silentForMs };
  }

  /** Called every DEADMAN_CHECK_MS. Counts silence from the start too: a deadman that never hears anything alarms. */
  check(): DeadmanEvent | null {
    const now = this.o.now();
    const silentForMs = now - (this.lastBeatAt ?? this.o.startedAt);
    this.o.metrics?.age.set(silentForMs / 1000);
    if (this.alarmed || silentForMs <= this.o.silenceMs) return null;
    this.alarmed = true;
    this.o.metrics?.alarm.set(1);
    return { kind: 'alarm', silentForMs, lastBeatAt: this.lastBeatAt };
  }

  get state() {
    return { alarmed: this.alarmed, lastBeatAt: this.lastBeatAt };
  }
}

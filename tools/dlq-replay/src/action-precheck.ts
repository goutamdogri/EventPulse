// Pre-check for the notifier's DLQ (S5-F8, step 9c): a dead letter of actions.dlq is an Avro actions.pending-value
// record. Re-injecting one that no longer decodes would only come back, so it is skipped by default like an event
// that fails the sink's parse. Whether the action was delivered meanwhile is NOT checked here: the notifier skips an
// already-delivered idempotency key (action_log) when the replayed record arrives.
import { RecordSerde, RegistryClient, SUBJECT_ACTIONS_PENDING, latestSchema } from '@eventpulse/schema';
import type { CheckResult } from './decide.ts';

export class ActionPreCheck {
  private readonly serde: RecordSerde<Record<string, unknown>>;

  constructor(registryUrl: string, timeoutMs: number) {
    this.serde = new RecordSerde(new RegistryClient({ url: registryUrl, timeoutMs }), { subject: SUBJECT_ACTIONS_PENDING, schema: latestSchema(SUBJECT_ACTIONS_PENDING).parsed });
  }

  prepare(values: (Buffer | null)[]): Promise<void> {
    return this.serde.prefetch(values);
  }

  check(m: { value: Buffer | null }): CheckResult {
    if (!m.value) return { ok: false, errorClass: 'PERMANENT_PARSE', code: 'empty', message: 'no value' };
    try {
      this.serde.decode(m.value);
      return { ok: true };
    } catch (e) {
      return { ok: false, errorClass: 'PERMANENT_PARSE', code: (e as Error).name, message: (e as Error).message };
    }
  }
}

/** --source-topic names the notifier's DLQ (actions.dlq or a test copy of it). */
export const isActionsDlq = (topic: string | undefined) => !!topic && /^actions[.-]/.test(topic);

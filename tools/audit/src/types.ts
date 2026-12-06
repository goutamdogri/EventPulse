// Data shapes of the S2-F7 audit (S4-F9: storage is ClickHouse events_raw, the sink is sink-clickhouse).

export interface PartitionOffsets {
  partition: number;
  low: number; // log start offset (moves when retention deletes data)
  high: number; // log end offset (next offset to be written)
}

export interface ApiStats {
  url: string;
  uptime_s: number;
  acked: number; // ep_kafka_messages_acked_total
  failed: number;
  http_202: number;
  by503: Record<string, number>;
  /** S3-F1/F3: ep_idem_requests_total by result (absent on a Stage 2 API). */
  idem?: IdemCounts;
}

export interface IdemCounts {
  new: number;
  replayed: number;
  in_progress: number;
  payload_mismatch: number;
  fail_open: number;
  fail_closed: number;
  disabled: number;
}

/** One sink-clickhouse process, role raw (its /debug/stats). */
export interface SinkStats {
  url: string;
  uptime_s: number;
  /** Rows the sink sent in acknowledged INSERTs (rows ClickHouse then dropped by their batch token included). */
  written: number;
  /** Records it dead-lettered (events.dlq + dlq_meta). */
  dead_letters: number;
  /** Rows ClickHouse dropped because their batch carried the token of an earlier insert (a re-read batch). */
  token_dropped_rows: number;
}

export interface Snapshot {
  taken_at: string;
  topic: string;
  dlq_topic: string;
  group: string;
  raw: PartitionOffsets[];
  dlq: PartitionOffsets[];
  committed: { partition: number; offset: number }[]; // -1 = never committed
  /**
   * rows_final: events_raw under FINAL (what a correct query sees); rows_stored: as stored, copies not merged yet
   * included. dlq_meta_rows: dead-lettered SOURCE records (one per record); outbox: unpublished rows and the oldest
   * age (S3-F4). null when the table is not there.
   */
  db: { rows_final: number; rows_stored: number; dlq_meta_rows?: number | null; outbox?: { unpublished: number; oldest_age_s: number | null } | null };
  api: ApiStats | null;
  sinks: SinkStats[];
  notes: string[];
}

export interface K6Summary {
  run_id?: string;
  sent: number;
  by_status: { '202': number; '4xx': number; '503': number; other: number };
  network_errors: number;
  retries_sent?: number;
  /** Stage 3: distinct events (iterations) that got at least one 202, and the resend counters. */
  unique_202?: number;
  replayed_202?: number;
  status_409?: number;
  status_422?: number;
  resends_sent?: number;
  dropped_iterations?: number;
  latency_ms?: { p50: number | null; p99: number | null; max: number | null };
}

/**
 * Every record the group committed during the run, read back from the log and looked up in ClickHouse (S4-F9).
 * committed = first_copies_stored + extra_copies + dead_lettered + missing.
 */
export interface LogScan {
  /** Records in [committed at start, committed at end) of every partition. */
  committed_records: number;
  /** Read back from the log (< committed_records: retention deleted some, or the read timed out). */
  read: number;
  /** The first record of a (tenant_id, event_id) in the range, found in events_raw under FINAL. */
  first_copies_stored: number;
  /** Later records of a key already seen in the range and stored (resends past API dedup, replays): absorbed. */
  extra_copies: number;
  /** ... of which with content different from the first copy (a reused event_id: the later copy wins in FINAL). */
  conflicting_copies: number;
  /** Records with a dlq_meta row (their source partition and offset). */
  dead_lettered: number;
  /** Neither stored nor dead-lettered: LOSS (or a record that is still in flight). */
  missing: number;
  /** A few missing records, "partition:offset tenant/event_id" (undecodable ones without a key). */
  missing_sample: string[];
  /** Tenants of this run's events (event_id prefix = run id), for the aggregate check. */
  run_tenants: string[];
  /** occurred_at range of this run's events (ISO), null without any. */
  run_from: string | null;
  run_to: string | null;
  complete: boolean;
  note?: string;
}

/** Check M: Path B (the processor's aggregates) against the SQL reference over events_raw, for the run. */
export interface AggCheck {
  status: 'ok' | 'different' | 'skipped';
  detail: string;
  /** Windows compared, windows that differ (summed over tenants and window specs). */
  windows?: number;
  differing?: number;
}

/** Facts measured once at the end of the run. */
export interface RunFacts {
  run_id: string;
  rows_distinct: number; // distinct events with this run's event_id prefix, under FINAL
  /** Copies of this run's events stored and not merged yet (rows as stored - rows under FINAL). */
  copies_unmerged?: number;
  freshness_p50_s: number | null;
  freshness_p99_s: number | null;
  dlq_new_total: number; // DLQ records added during the run (any origin, e.g. injected poison)
  dlq_run: number; // ... of which carry this run's event_id prefix (API-acked events that were dead-lettered)
  lag_end: number; // group lag summed over partitions after the drain wait
  drained: boolean;
  drain_waited_s: number;
  log?: LogScan | null;
  agg?: AggCheck | null;
  /** Events of other tenants the API accepted during the run (freshness prober, canary): subtracted in B and D. */
  other_traffic?: { rows: number; by_tenant: Record<string, number> } | null;
}

export type CheckStatus = 'ok' | 'fail' | 'finding' | 'skipped' | 'not_drained';

export interface Check {
  id: string; // A..M
  title: string;
  status: CheckStatus;
  critical: boolean; // a failed critical check means acknowledged data may be lost (or the numbers are invalid)
  detail: string;
}

export interface AuditResult {
  run_id: string;
  result: 'RECONCILED' | 'NOT RECONCILED' | 'NOT DRAINED';
  exit_code: 0 | 1 | 2;
  numbers: Record<string, number | null>;
  checks: Check[];
  findings: string[];
}

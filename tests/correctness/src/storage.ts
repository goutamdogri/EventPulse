// Read side of the correctness suite (S4-F9): what the pipeline stored, read from ClickHouse events_raw.
//
// Until S4-F9 this read Postgres `events`. The claims are the same; what "stored once" means changed with the store:
//   - Postgres refused a duplicate at INSERT (primary key, ON CONFLICT DO NOTHING).
//   - ClickHouse may hold several copies of one event until a background merge collapses them
//     (ReplacingMergeTree, ORDER BY (tenant_id, type, occurred_at, event_id)). A correct query reads with FINAL.
// So every "what is stored" question here reads FINAL, and the copies not merged yet are a separate number
// (`copies`), never mixed into the answer.
//
// A run of a test is scoped by its tenant (every test uses its own), so nothing here needs a "run id" column.
import { Ch, loadChConfig } from '@eventpulse/clickhouse';

export interface StoredEvent {
  tenant_id: string;
  event_id: string;
  type: string;
  /** UTC, millisecond precision. */
  occurred_at: Date;
  received_at: Date;
  /** When ClickHouse stored this copy (DEFAULT now64(3)): the "stored_at" of Stage 3. */
  inserted_at: Date;
  schema_version: number;
  /** Parsed payload (stored as JSON text). */
  payload: unknown;
  kafka_partition: number;
  kafka_offset: number;
}

/**
 * fingerprint(tenant, { receivedAt: false }): without received_at. A resend of one event through the API (dedup off,
 * or after the idempotency window) is a NEW request: same event, a later received_at. ClickHouse keeps the copy
 * inserted last, so received_at may change while the event (type, occurred_at, payload) does not. A replay of the
 * SAME record (offset reset, DLQ replay) carries the original received_at: the full fingerprint holds there.
 */
export interface FingerprintOptions {
  receivedAt?: boolean;
}

export interface Fingerprint {
  /** Rows a correct query sees (FINAL). */
  rows: number;
  /** Distinct (tenant_id, event_id) among them: rows - distinct = an event stored twice. */
  distinct: number;
  /**
   * md5 over every event column a duplicate could change, in a fixed order. NOT the provenance columns
   * (inserted_at, kafka_partition, kafka_offset): a copy that a merge keeps instead of the original changes those
   * and nothing else (ReplacingMergeTree keeps the latest inserted_at; copies of one event are identical by S3-F2).
   */
  md5: string;
}

/** What the correctness suites ask of storage. */
export interface StorageReader {
  countTenant(tenant: string): Promise<number>;
  countIds(tenant: string, ids: readonly string[]): Promise<number>;
  keys(tenant: string): Promise<string[]>;
  get(tenant: string, eventId: string): Promise<StoredEvent | undefined>;
  rows(tenant: string | readonly string[], ids?: readonly string[]): Promise<StoredEvent[]>;
  fingerprint(tenant: string, opts?: FingerprintOptions): Promise<Fingerprint>;
  /** Rows as stored, copies not merged yet included (>= countTenant). */
  storedCopies(tenant: string): Promise<number>;
  cleanup(tenant: string | readonly string[]): Promise<void>;
  end(): Promise<void>;
}

// The id is selected as `eid`: an alias named event_id would shadow the column in WHERE (event_id = {id:UUID}).
const COLUMNS = 'tenant_id, toString(event_id) AS eid, type, occurred_at, received_at, inserted_at, schema_version, payload, kafka_partition, kafka_offset';
/** DateTime64(3) comes back as "YYYY-MM-DD hh:mm:ss.sss" in UTC (the column's time zone). */
const utc = (s: string) => new Date(`${s.replace(' ', 'T')}Z`);

function toEvent(r: any): StoredEvent {
  let payload: unknown = r.payload;
  try {
    payload = JSON.parse(r.payload);
  } catch {
    /* not JSON: keep the text */
  }
  return {
    tenant_id: r.tenant_id,
    event_id: r.eid,
    type: r.type,
    occurred_at: utc(r.occurred_at),
    received_at: utc(r.received_at),
    inserted_at: utc(r.inserted_at),
    schema_version: Number(r.schema_version),
    payload,
    kafka_partition: Number(r.kafka_partition),
    kafka_offset: Number(r.kafka_offset),
  };
}

export class ClickHouseStorageReader implements StorageReader {
  readonly ch: Ch;

  constructor(env: Record<string, string | undefined> = process.env) {
    this.ch = new Ch(loadChConfig(env, 'correctness-storage'));
  }

  private async n(sql: string, params: Record<string, unknown>): Promise<number> {
    return Number((await this.ch.query<{ n: string }>(sql, params))[0].n);
  }

  countTenant(tenant: string) {
    return this.n('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {tenant:String}', { tenant });
  }

  countIds(tenant: string, ids: readonly string[]) {
    if (ids.length === 0) return Promise.resolve(0);
    return this.n('SELECT uniqExact(event_id) AS n FROM events_raw FINAL WHERE tenant_id = {tenant:String} AND event_id IN {ids:Array(UUID)}', { tenant, ids });
  }

  async keys(tenant: string) {
    const r = await this.ch.query<{ id: string }>('SELECT DISTINCT toString(event_id) AS id FROM events_raw FINAL WHERE tenant_id = {tenant:String} ORDER BY id', { tenant });
    return r.map((x) => x.id);
  }

  async get(tenant: string, eventId: string) {
    const r = await this.ch.query<any>(`SELECT ${COLUMNS} FROM events_raw FINAL WHERE tenant_id = {tenant:String} AND event_id = {id:UUID}`, { tenant, id: eventId });
    return r[0] ? toEvent(r[0]) : undefined;
  }

  async rows(tenant: string | readonly string[], ids?: readonly string[]) {
    const tenants = typeof tenant === 'string' ? [tenant] : [...tenant];
    const where = ids ? ' AND event_id IN {ids:Array(UUID)}' : '';
    const r = await this.ch.query<any>(`SELECT ${COLUMNS} FROM events_raw FINAL WHERE tenant_id IN {tenants:Array(String)}${where} ORDER BY event_id`, { tenants, ...(ids ? { ids } : {}) });
    return r.map(toEvent);
  }

  async fingerprint(tenant: string, opts: FingerprintOptions = {}): Promise<Fingerprint> {
    const received = opts.receivedAt === false ? "''" : 'toString(received_at)';
    const r = await this.ch.query<{ rows: string; distinct: string; md5: string }>(
      `SELECT count() AS rows, uniqExact(event_id) AS distinct,
              lower(hex(MD5(arrayStringConcat(arraySort(groupArray(
                concat(toString(event_id), '|', type, '|', toString(occurred_at), '|', ${received}, '|',
                       toString(schema_version), '|', payload)
              )), ',')))) AS md5
         FROM events_raw FINAL WHERE tenant_id = {tenant:String}`,
      { tenant },
    );
    return { rows: Number(r[0].rows), distinct: Number(r[0].distinct), md5: r[0].md5 };
  }

  storedCopies(tenant: string) {
    return this.n('SELECT count() AS n FROM events_raw WHERE tenant_id = {tenant:String}', { tenant });
  }

  /** Merge the tenant's copies now (tests that assert "collapsed", not "eventually collapsed"). */
  async optimize() {
    await this.ch.command('OPTIMIZE TABLE events_raw FINAL');
  }

  /** Lightweight DELETE of the test tenants' rows (every test uses its own tenants; this only keeps the table small). */
  async cleanup(tenant: string | readonly string[]) {
    const tenants = typeof tenant === 'string' ? [tenant] : [...tenant];
    if (tenants.length === 0) return;
    await this.ch.command('DELETE FROM events_raw WHERE tenant_id IN {tenants:Array(String)}', { tenants });
  }

  end() {
    return this.ch.close();
  }
}

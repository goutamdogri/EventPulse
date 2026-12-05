// S6-F2 / S6-F3: the relay's session clients (leader lock, LISTEN) under a failover. Found in the step 2a failover
// test: a lock query that failed AFTER the session client was checked out left the client in use with no 'error'
// listener, and the connection dying later crashed the process (unhandled 'error' event).
import { EventEmitter } from 'node:events';
import { DEFAULT_RELAY_OPTIONS, PollingRelay } from './relay.js';

class FakeClient extends EventEmitter {
  released: (boolean | undefined)[] = [];
  constructor(private readonly onQuery: (sql: string) => Promise<unknown>) {
    super();
  }
  query(sql: string) {
    return this.onQuery(sql);
  }
  release(destroy?: boolean) {
    this.released.push(destroy);
  }
}

const faults = { startBatch() {}, hit() {}, maybeFail() {} };
const producer = { async send() {} };

function relayWith(sessionClients: FakeClient[], listen = false) {
  const requestPool = { query: async () => ({ rows: [], rowCount: 0 }), connect: async () => { throw new Error('unused'); } };
  let i = 0;
  const sessionPool = { connect: async () => sessionClients[i++] ?? sessionClients[sessionClients.length - 1] };
  const relay = new PollingRelay(requestPool as never, producer, { ...DEFAULT_RELAY_OPTIONS, listen, standbyPollMs: 5, pollMs: 5 }, faults, {}, () => undefined, sessionPool as never);
  return relay;
}

describe('relay session clients (S6-F2)', () => {
  it('a lock query that fails destroys its client; the connection erroring later does not crash the process', async () => {
    const c = new FakeClient(async () => { throw new Error('query_wait_timeout'); });
    const relay = relayWith([c]);
    expect(await (relay as unknown as { ensureLeader(): Promise<boolean> }).ensureLeader()).toBe(false);
    expect(c.released).toEqual([true]);
    // a late 'error' on that (destroyed) client must have a listener, or Node throws
    expect(() => c.emit('error', new Error('Connection terminated unexpectedly'))).not.toThrow();
  });

  it('a lock that is taken keeps the client; its error means lost leadership, not a crash', async () => {
    const c = new FakeClient(async () => ({ rows: [{ ok: true }] }));
    const relay = relayWith([c]);
    expect(await (relay as unknown as { ensureLeader(): Promise<boolean> }).ensureLeader()).toBe(true);
    expect(relay.isLeader).toBe(true);
    expect(() => c.emit('error', new Error('server closed the connection'))).not.toThrow();
    await new Promise((r) => setImmediate(r));
    expect(relay.isLeader).toBe(false);
    expect(c.released).toEqual([true]);
  });

  it('LISTEN lost in a failover is set up again on a new session client', async () => {
    const first = new FakeClient(async () => ({ rows: [] }));
    const second = new FakeClient(async () => ({ rows: [] }));
    const relay = relayWith([first, second], true) as unknown as {
      startListening(): Promise<void>; maybeRelisten(): Promise<void>; listenClient?: unknown; lastListenAttempt: number;
    };
    await relay.startListening();
    expect(relay.listenClient).toBe(first);
    first.emit('error', new Error('terminating connection due to administrator command'));
    expect(relay.listenClient).toBeUndefined();
    expect(first.released).toEqual([true]);
    relay.lastListenAttempt = 0; // the retry interval has passed
    await relay.maybeRelisten();
    expect(relay.listenClient).toBe(second);
  });
});

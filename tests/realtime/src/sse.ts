// A minimal SSE client over fetch streaming, for tests. Unlike EventSource it exposes the raw events (id, event,
// data, comments), lets a test set any header (Cookie, Last-Event-ID) and can stop reading on purpose (stalled
// reader, step 4). Parsing follows the WHATWG "event stream interpretation" rules.

export interface SseEvent {
  id?: string;
  event: string;
  data: string;
}

/** Incremental parser: feed text chunks, get complete events. Comment lines (": ...") go to onComment. */
export class SseParser {
  private buf = '';
  private data: string[] = [];
  private event = '';
  private id: string | undefined;
  /** The last event id seen (what EventSource would send as Last-Event-ID). */
  lastEventId: string | undefined;

  constructor(
    private readonly onEvent: (e: SseEvent) => void,
    private readonly onComment: (c: string) => void = () => {},
  ) {}

  push(chunk: string): void {
    this.buf += chunk;
    for (;;) {
      const m = /\r\n|\r|\n/.exec(this.buf);
      if (!m) return;
      // A lone \r at the end of the buffer may be the first half of \r\n: wait for more.
      if (m[0] === '\r' && m.index === this.buf.length - 1) return;
      const line = this.buf.slice(0, m.index);
      this.buf = this.buf.slice(m.index + m[0].length);
      this.line(line);
    }
  }

  private line(line: string): void {
    if (line === '') return this.dispatch();
    if (line.startsWith(':')) return this.onComment(line.slice(1).replace(/^ /, ''));
    const i = line.indexOf(':');
    const field = i === -1 ? line : line.slice(0, i);
    const value = i === -1 ? '' : line.slice(i + 1).replace(/^ /, '');
    if (field === 'data') this.data.push(value);
    else if (field === 'event') this.event = value;
    else if (field === 'id' && !value.includes('\0')) this.id = value;
    // "retry" and unknown fields are ignored by the tests.
  }

  private dispatch(): void {
    if (this.id !== undefined) this.lastEventId = this.id;
    if (this.data.length > 0) this.onEvent({ id: this.id, event: this.event || 'message', data: this.data.join('\n') });
    this.data = [];
    this.event = '';
    this.id = undefined;
  }
}

export interface SseConnection {
  status: number;
  headers: Headers;
  events: SseEvent[];
  comments: string[];
  /** Resolves with the next event matching the predicate (already received ones included). */
  next(pred?: (e: SseEvent) => boolean, timeoutMs?: number): Promise<SseEvent>;
  readonly lastEventId: string | undefined;
  /** Stop reading without closing: the server's write buffer fills (stalled reader). */
  pause(): void;
  resume(): void;
  close(): void;
  readonly closed: Promise<void>;
}

export async function sseConnect(url: string, headers: Record<string, string> = {}): Promise<SseConnection> {
  const ac = new AbortController();
  const res = await fetch(url, { headers: { accept: 'text/event-stream', ...headers }, signal: ac.signal });
  const events: SseEvent[] = [];
  const comments: string[] = [];
  const waiters: { pred: (e: SseEvent) => boolean; resolve: (e: SseEvent) => void }[] = [];
  const parser = new SseParser(
    (e) => {
      events.push(e);
      for (const w of [...waiters]) if (w.pred(e)) (waiters.splice(waiters.indexOf(w), 1), w.resolve(e));
    },
    (c) => comments.push(c),
  );
  let paused = false;
  let wake: (() => void) | null = null;
  const reader = res.body?.getReader();
  const decoder = new TextDecoder();
  const closed = (async () => {
    if (!reader || !res.ok) return;
    try {
      for (;;) {
        while (paused) await new Promise<void>((r) => (wake = r));
        const { done, value } = await reader.read();
        if (done) return;
        parser.push(decoder.decode(value, { stream: true }));
      }
    } catch {
      /* aborted or reset */
    }
  })();
  return {
    status: res.status,
    headers: res.headers,
    events,
    comments,
    get lastEventId() {
      return parser.lastEventId;
    },
    next(pred = () => true, timeoutMs = 10_000) {
      const hit = events.find(pred);
      if (hit) return Promise.resolve(hit);
      return new Promise((resolve, reject) => {
        const w = { pred, resolve };
        waiters.push(w);
        setTimeout(() => {
          const i = waiters.indexOf(w);
          if (i !== -1) (waiters.splice(i, 1), reject(new Error(`no matching SSE event within ${timeoutMs} ms`)));
        }, timeoutMs).unref();
      });
    },
    pause() {
      paused = true;
    },
    resume() {
      paused = false;
      wake?.();
      wake = null;
    },
    close() {
      ac.abort();
      paused = false;
      wake?.();
    },
    closed,
  };
}

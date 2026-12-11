import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { SseParser, sseConnect } from './sse.js';
import type { SseEvent } from './sse.js';

function parse(chunks: string[]) {
  const events: SseEvent[] = [];
  const comments: string[] = [];
  const p = new SseParser((e) => events.push(e), (c) => comments.push(c));
  for (const c of chunks) p.push(c);
  return { events, comments, last: p.lastEventId };
}

describe('SseParser', () => {
  it('parses events, ids, names, multi-line data and comments', () => {
    const r = parse(['id: 1\nevent: snapshot\ndata: {"a":1}\n\n: hb 123\ndata: x\ndata: y\n\n']);
    expect(r.events).toEqual([
      { id: '1', event: 'snapshot', data: '{"a":1}' },
      { id: undefined, event: 'message', data: 'x\ny' },
    ]);
    expect(r.comments).toEqual(['hb 123']);
    expect(r.last).toBe('1');
  });

  it('handles chunks split anywhere, including inside \\r\\n', () => {
    const text = 'id: a.b.1,2\r\nevent: update\r\ndata: {"seq":2}\r\n\r\n';
    for (let i = 1; i < text.length; i++) {
      const r = parse([text.slice(0, i), text.slice(i)]);
      expect(r.events, `split at ${i}`).toEqual([{ id: 'a.b.1,2', event: 'update', data: '{"seq":2}' }]);
    }
  });

  it('an event without data is not dispatched, but its id still counts', () => {
    const r = parse(['id: 7\n\n']);
    expect(r.events).toEqual([]);
    expect(r.last).toBe('7');
  });
});

describe('sseConnect', () => {
  it('reads events from a streaming response and sends custom headers', async () => {
    let seen: string | undefined;
    const server = createServer((req, res) => {
      seen = req.headers['last-event-id'] as string;
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write(': hello\n\n');
      res.write('id: 1\nevent: hello\ndata: {}\n\n');
      setTimeout(() => res.end('id: 2\nevent: update\ndata: {"v":1}\n\n'), 20);
    });
    await new Promise<void>((r) => server.listen(0, r));
    const port = (server.address() as AddressInfo).port;
    const c = await sseConnect(`http://127.0.0.1:${port}/`, { 'last-event-id': 'x.y.0' });
    expect(c.status).toBe(200);
    expect((await c.next((e) => e.event === 'update')).data).toBe('{"v":1}');
    await c.closed;
    expect(c.events.map((e) => e.event)).toEqual(['hello', 'update']);
    expect(c.comments).toEqual(['hello']);
    expect(c.lastEventId).toBe('2');
    expect(seen).toBe('x.y.0');
    server.close();
  });
});

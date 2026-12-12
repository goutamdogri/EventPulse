// An in-process TCP proxy in front of a gateway that can lose WebSocket frames (Stage 9, plan step 5.7). Client to
// server bytes pass unchanged. Server to client: the HTTP upgrade response passes unchanged, then the stream is cut
// into WebSocket frames (server frames are unmasked; the gateway sends whole messages without compression), and each
// text frame is offered to `drop`: true = the frame is not forwarded. This is what a lossy middlebox or a bug would
// do; TCP itself never loses data, so this is the only way to make a client see a gap on a live connection.
// `kill()` resets every connection (the network went away, no close frame).

import { createConnection, createServer } from 'node:net';
import type { AddressInfo, Server, Socket } from 'node:net';

export class DropProxy {
  private server: Server | null = null;
  private readonly sockets = new Set<Socket>();
  /** Called with every server text frame (JSON); return true to lose it. */
  drop: (text: string) => boolean = () => false;
  dropped = 0;

  constructor(private readonly target: { host: string; port: number }) {}

  async start(): Promise<number> {
    this.server = createServer((client) => this.pipe(client));
    await new Promise<void>((r) => this.server!.listen(0, '127.0.0.1', r));
    return (this.server.address() as AddressInfo).port;
  }

  kill(): void {
    for (const s of this.sockets) s.resetAndDestroy();
    this.sockets.clear();
  }

  async stop(): Promise<void> {
    this.kill();
    await new Promise<void>((r) => (this.server ? this.server.close(() => r()) : r()));
  }

  private pipe(client: Socket): void {
    const upstream = createConnection(this.target);
    this.sockets.add(client);
    this.sockets.add(upstream);
    const end = () => {
      client.destroy();
      upstream.destroy();
      this.sockets.delete(client);
      this.sockets.delete(upstream);
    };
    client.on('error', end).on('close', end);
    upstream.on('error', end).on('close', end);
    client.pipe(upstream);
    let buf = Buffer.alloc(0);
    let headersDone = false;
    upstream.on('data', (chunk: Buffer) => {
      buf = Buffer.concat([buf, chunk]);
      if (!headersDone) {
        const i = buf.indexOf('\r\n\r\n');
        if (i < 0) return;
        client.write(buf.subarray(0, i + 4));
        buf = buf.subarray(i + 4);
        headersDone = true;
      }
      for (;;) {
        if (buf.length < 2) return;
        const opcode = buf[0] & 0x0f;
        let len = buf[1] & 0x7f;
        let off = 2;
        if (len === 126) {
          if (buf.length < 4) return;
          len = buf.readUInt16BE(2);
          off = 4;
        } else if (len === 127) {
          if (buf.length < 10) return;
          len = Number(buf.readBigUInt64BE(2));
          off = 10;
        }
        if (buf.length < off + len) return;
        const frame = buf.subarray(0, off + len);
        buf = buf.subarray(off + len);
        if (opcode === 1 && this.drop(frame.subarray(off).toString())) {
          this.dropped++;
          continue;
        }
        client.write(frame);
      }
    });
  }
}

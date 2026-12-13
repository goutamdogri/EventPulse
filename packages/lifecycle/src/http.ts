// HTTP server settings and draining (Stage 7 step 1b, S7-F1).
//
// hardenHttpServer(server)
//   keepAliveTimeout 65 s, headersTimeout 66 s: a keep-alive connection must outlive the proxy's upstream idle timeout
//   (Envoy, step 5: 60 s), else the server closes a connection the proxy is about to reuse and a request fails with a
//   reset. headersTimeout must be above keepAliveTimeout (Node's rule). While draining, every response carries
//   `Connection: close`, so Node closes that connection right after the response and the client reconnects (to
//   another instance behind a load balancer).
//
// drainHttpServer(server, timeoutMs, { idleGraceMs })
//   1. stop accepting new connections. NOT http.Server.close(): since Node 19 that also closes every idle keep-alive
//      connection at once, and a request the client wrote on one of them in that instant is lost with ECONNRESET (the
//      lifecycle suite caught exactly that). Only the listening socket is closed here.
//   2. requests on existing connections are still served, each answered with Connection: close (see above)
//   3. connections that stay idle: closed once no request arrived for idleGraceMs (default 250): a client that keeps
//      sending meets Connection: close on its next request instead of a reset
//   4. at timeoutMs whatever is still open is closed (closeAllConnections). Resolves when every connection is gone.
//   What remains is the irreducible race of closing an idle connection while a client writes on it; behind a load
//   balancer the readiness flip (and the preStop delay on Kubernetes) means nobody is still sending by then.
import { Server as NetServer } from 'node:net';
import type { Server } from 'node:http';

const DRAINING = Symbol.for('eventpulse.lifecycle.httpDraining');
const LAST_REQUEST = Symbol.for('eventpulse.lifecycle.lastRequestAt');
type Drainable = Server & { [DRAINING]?: boolean; [LAST_REQUEST]?: number };

export interface HardenOptions {
  keepAliveTimeoutMs?: number;
  headersTimeoutMs?: number;
}

export function hardenHttpServer(server: Server, o: HardenOptions = {}): Server {
  const keepAlive = o.keepAliveTimeoutMs ?? 65_000;
  server.keepAliveTimeout = keepAlive;
  server.headersTimeout = Math.max(o.headersTimeoutMs ?? keepAlive + 1_000, keepAlive + 1);
  // First listener, so the header is set before any handler writes the response.
  server.prependListener('request', (_req, res) => {
    const s = server as Drainable;
    s[LAST_REQUEST] = Date.now();
    if (s[DRAINING] && !res.headersSent) res.setHeader('connection', 'close');
  });
  return server;
}

export function isDraining(server: Server): boolean {
  return (server as Drainable)[DRAINING] === true;
}

export interface DrainOptions {
  /** Close idle connections once no request arrived for this long (default 250: under traffic a keep-alive socket is reused within milliseconds). */
  idleGraceMs?: number;
}

export function drainHttpServer(server: Server, timeoutMs = 10_000, o: DrainOptions = {}): Promise<void> {
  const s = server as Drainable;
  s[DRAINING] = true;
  const idleGraceMs = o.idleGraceMs ?? 250;
  return new Promise((resolve) => {
    if (!server.listening) return resolve();
    const start = Date.now();
    const idleTimer = setInterval(() => {
      const quietFor = Date.now() - Math.max(start, s[LAST_REQUEST] ?? 0);
      if (quietFor >= idleGraceMs) server.closeIdleConnections();
    }, 100);
    const hardTimer = setTimeout(() => server.closeAllConnections(), timeoutMs);
    idleTimer.unref?.();
    hardTimer.unref?.();
    // the net.Server close: stops accepting; 'close' fires once every connection has ended
    NetServer.prototype.close.call(server, () => {
      clearInterval(idleTimer);
      clearTimeout(hardTimer);
      resolve();
    });
  });
}

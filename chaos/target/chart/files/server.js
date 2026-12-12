// chaos-target (Stage 7 step 10.5): what the injector self-tests observe.
//   GET /ping, /readyz, /livez   "ok"
//   GET /probe?url=&timeout=     fetch url from this pod: {ok, ms, status|error} (latency and reachability seen from here)
//   GET /du                      bytes of the files in /data (disk-fill)
//   GET /env?name=               an environment variable (values-override)
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://local');
  const json = (o) => { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(o)); };
  if (['/ping', '/readyz', '/livez'].includes(u.pathname)) return res.end('ok');
  if (u.pathname === '/probe') {
    const t = Date.now();
    try {
      const r = await fetch(u.searchParams.get('url'), { signal: AbortSignal.timeout(Number(u.searchParams.get('timeout') || 3000)) });
      await r.text();
      return json({ ok: true, ms: Date.now() - t, status: r.status });
    } catch (e) {
      return json({ ok: false, ms: Date.now() - t, error: String(e && e.message) });
    }
  }
  if (u.pathname === '/du') {
    let bytes = 0;
    for (const f of fs.readdirSync('/data')) bytes += fs.statSync(path.join('/data', f)).size;
    return json({ bytes });
  }
  if (u.pathname === '/env') return json({ value: process.env[u.searchParams.get('name')] ?? null });
  res.statusCode = 404;
  res.end();
});
server.keepAliveTimeout = 5000;
server.listen(8080);
process.on('SIGTERM', () => server.close(() => process.exit(0)));

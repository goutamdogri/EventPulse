# webhook-sim (S5-F8)

A webhook receiver for the notifier's tests and experiments R10 / R13. Plain `node:http`; its one dependency is
`@eventpulse/webhook-signing` (signature verification).

```bash
make webhook-sim                              # :8090, default mode ok
curl -XPOST localhost:8090/_control -d '{"mode":"fail-n:2","path":"/hook/a"}'
curl localhost:8090/_received?path=/hook/a    # deliveries + dedup stats
curl -XDELETE localhost:8090/_received        # clear
make webhook-sim ARGS="--secrets whsec_a,whsec_b"   # verify signatures (or WEBHOOK_SIM_SECRETS, or POST /_control {secrets, path?})
```

Modes (per path, per request with `X-Sim-Mode`, or the default):

| Mode | Behaviour |
| --- | --- |
| `ok` | 200 |
| `status:<code>` | that status, always |
| `slow:<ms>` | wait, then 200 |
| `hang` | never answers |
| `flaky:<p>` | 500 with probability p |
| `fail-n:<n>` | 500 for the first n deliveries of each key, then 200 |
| `redirect:<url>` | 302 to that URL |
| `big:<bytes>` | 200 with a body that large |
| `reset` | destroys the socket |
| `retry-after:<s>` | 429 + `Retry-After` once per key, then 200 |

**Dedup by `Idempotency-Key`:** `effective` counts the keys that got a 2xx; `duplicates` counts deliveries of a key
after its first 2xx, which a deduping receiver drops.

**Signatures (S5-F9):** with secrets for a path (or for all), every delivery's `X-EventPulse-Signature` is checked
with the receiver-side `verify()` over the raw body bytes (300 s tolerance). Each record shows `signature`
(`valid` / `invalid` / `missing`, or `unchecked` without secrets), `signatureValid`, `signatureError` and which secret
matched (`signatureSecretIndex`, useful during a rotation); the stats count `signatureValid` / `signatureInvalid`.

URLs from `sim.url()` use `127.0.0.1` (the SSRF guard refuses the name `localhost`); `startSim({ urlHost })` changes
it. The notifier reaches it only with the dev settings `WEBHOOK_ALLOW_HTTP=true`, `WEBHOOK_ALLOWED_PORTS=any` (or
the sim's port) and `WEBHOOK_ALLOW_CIDRS=127.0.0.0/8` ([webhook security](../../docs/webhook-security.md)).

Tests import it in process: `import { startSim } from '@eventpulse/webhook-sim'`.

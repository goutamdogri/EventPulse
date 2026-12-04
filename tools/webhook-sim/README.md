# webhook-sim (S5-F8)

A webhook receiver for the notifier's tests and experiment R10. Plain `node:http`, no dependencies.

```bash
make webhook-sim                              # :8090, default mode ok
curl -XPOST localhost:8090/_control -d '{"mode":"fail-n:2","path":"/hook/a"}'
curl localhost:8090/_received?path=/hook/a    # deliveries + dedup stats
curl -XDELETE localhost:8090/_received        # clear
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
after its first 2xx, which a deduping receiver drops. Signature verification arrives with step 10.

Tests import it in process: `import { startSim } from '@eventpulse/webhook-sim'`.

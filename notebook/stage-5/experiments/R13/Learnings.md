# R13 Learnings: SSRF and validating at connect time

A webhook feature lets a customer type in a URL and makes **our** server send an HTTP request to it. That is exactly
what Server-Side Request Forgery (SSRF) abuses. The request comes from inside our network, so it can reach things the
customer never could:
- the platform's own admin ports on 127.0.0.1;
- databases and services on private ranges;
- the cloud metadata service at 169.254.169.254, which hands out credentials.

A webhook URL is attacker-controlled input that decides where our server connects.

EventPulse's defense (step 10, `packages/ssrf-guard`; [failure policy](../../../../docs/failure-policy.md)):

- **At registration** (admin-api): parse the URL with the WHATWG parser, which normalizes every IPv4 spelling. Check
  scheme, port and userinfo. Resolve the name and refuse if any address is in the blocked table (loopback, private,
  link-local and metadata, CGNAT, multicast, IPv6 unique-local, and IPv4 addresses hidden inside IPv6).
- **At connect time** (notifier): the same check inside the socket's DNS lookup, on the address the socket will really
  use, and again for **every redirect hop**.
- **An audit row** (`webhook_security_audit`) and a metric for every block, so attempts are visible.

See also: [R10](../R10/Learnings.md) (what happens to dead-lettered webhooks) and [Explanation.md](Explanation.md) for
the hypothesis and predictions.

## Concepts

### Why validating once is not enough

Three things can change between "the URL looked fine" and "the socket connected":

- **DNS rebinding.** A name resolves to a public address when it is validated and to 127.0.0.1 when the webhook
  fires. The attacker controls the DNS server and its TTL, so this is easy.
- **Redirects.** A public receiver that answers `302 Location: http://127.0.0.1/…`. An HTTP client that follows
  redirects connects to the internal address without anyone validating it.
- **Time.** An endpoint is stored for months, and what its name points to can change at any time.

The only check that cannot be bypassed this way is the one made on **the address the socket actually connects to**,
at the moment it connects. Validation at registration is still useful: it gives the customer a clear error early.

### Address spellings

`2130706433`, `0x7f.1`, `0177.0.0.1`, `[::ffff:127.0.0.1]` and `[::1]` all reach the local host. A blocklist that
compares strings misses them. Parsing the URL the way the HTTP client will (WHATWG), then comparing parsed addresses
with CIDR ranges, catches them. IPv4 addresses inside IPv6 (mapped, NAT64, 6to4) must be unwrapped first.

### Fail closed, permanently

An SSRF block is a permanent failure. The action goes to the DLQ at once as `ssrf_blocked` and is not retried.
Retrying would only repeat the attack. The block also never opens the breaker, because the endpoint is not "down".

### Blocked vs attempted

Without protection, an internal address that does not answer (10.0.0.5 here) still receives our connection attempts.
That is a port scan from inside the network, with the timeout telling the attacker whether something is there. A
**block** happens before any packet is sent.

## Signals and what they mean

- **Registration answer** (400 `blocked_destination` + reason): blocked early, never stored.
- **Outcome per attempt** (`summary.tsv`):
  - `blocked_register`, `blocked_connect`, `blocked_redirect`: where the defense caught it;
  - `reached_internal`: the canary got the request, which is a successful SSRF;
  - `attempted_internal`: packets were sent to an internal address.
- **Canary hits**: requests that arrived at 127.0.0.1 or ::1. Must be 0 with full protection.
- **Audit rows**: one per block, with stage, normalized URL, resolved IPs and reason. This is the paper trail.
- **Notifier blocks by stage** (`ep_webhook_ssrf_blocked_total`): connect is rebinding, redirect is a redirect to an
  internal address.
- **DLQ `ssrf_blocked`**: blocked deliveries are dead-lettered once, not retried.

## Pitfalls

- **127.0.0.2 stands in for the internet.** A local experiment has no real public receiver, so one loopback address
  is allowed and everything else is the canary.
- **Fake DNS per process.** Rebinding is simulated by giving admin-api and the notifier different answers. A real
  attacker does it with a short TTL.
- **Do not run the unprotected variants on a cloud VM.** 169.254.169.254 is the real metadata service there.
- **Port checks are a separate defense.** They are opened (`any`) here so the sim's random port works; production
  allows 443 and 8443 only, which blocks even more of these attempts.

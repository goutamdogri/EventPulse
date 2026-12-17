# I7 Learnings: how a bad release gets stopped (or doesn't)

Most outages start with a change, and a bad deploy is the most common change. The way to make deploys safe is **layers**. Each layer catches a different kind of bad build, and none catches all of them:

1. **The rolling update + readiness probe.** A new pod must become Ready before an old one is removed. A build that can't start, or never becomes ready, never takes traffic.
2. **The rollout watcher and Helm's timeout.** Something has to notice a stuck rollout and give up on it.
3. **The smoke test.** A few real requests right after the rollout.
4. **The bake.** A few minutes of watching real metrics (errors, latency) against the version before.
5. **SLO burn-rate alerts.** They catch what the bake missed, but only once enough error budget has burned.
6. **Nothing.** Some bugs (a slow leak) pass every check and only show up much later.

I7 ships five deliberately bad ingest-api builds through EventPulse's real pipeline (`scripts/k8s/deploy.sh`) under load. For each one it records which layer stopped it, how long that took, and what users got in the meantime.

See also: [I1 Learnings](../I1/Learnings.md) (pods dying and coming back) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Rolling update, maxSurge and maxUnavailable.** A Deployment replaces pods a few at a time.
- `maxSurge: 1` means one extra pod may be created above the desired count.
- `maxUnavailable: 0` means no old pod is removed until a new one is Ready.

With ingest-api's settings (2 replicas, 1 / 0), a new pod that never becomes Ready stops the rollout at its first step. Both old pods keep serving, and users see nothing. This is the "stopped by readiness probes and rolling update settings" part of the hypothesis.

**Readiness vs liveness again.** The crashloop build exits, so the container restarts in back-off (CrashLoopBackOff) and is never Ready. The notready build runs fine, but `/readyz` reports a failing check (`bad_mode`). It is never Ready and never restarted (liveness only checks the process). Both block the rollout the same way. The difference is only in what the watcher sees: restarts vs "not ready after 60 s".

**Helm `--wait` and its timeout.** Helm waits until the rollout finishes or its timeout runs out (300 s here). A stuck rollout therefore takes the full timeout before Helm reports a failure and the pipeline rolls back, even if the watcher saw the problem in seconds. Users are safe during that time (the old pods serve), but the release is blocked.

**The bake: canary analysis by time instead of traffic share.** Real canary analysis sends a small share of traffic to the new version and compares the two side by side. EventPulse's bake does the simpler thing: after the full rollout, it watches the whole service for 180 s and compares it with a 60 s baseline taken before. So during the bake **all** users are on the new version, and whatever is wrong reaches 100 % of the traffic until the bake notices and rolls back.

**Two bad samples in a row.** The bake checks every 15 s and fails on two consecutive bad samples. One bad sample could be noise. The cost is that detection takes at least ~30 s after the 1 min metrics have moved enough.

**Burn-rate alerts don't catch short regressions.** The fast-burn alert needs 14.4x the budget burned over **1 h** and over 5 min. A slow build that makes 100 % of requests slower than 50 ms for 2-3 minutes is only ~4 % of an hour, so the latency page doesn't fire. That's fine as long as the bake catches it. It also shows that SLO alerts are for sustained problems, not for checking a deploy.

**Memory leaks and why a short bake misses them.**
- The leak build keeps a 2 KiB Buffer per request. At ~150 requests/s per pod that's ~18 MB a minute, so memory rises slowly and steadily.
- Error rate and latency stay normal until memory runs out, so a 3 min bake sees nothing wrong.
- Buffers live **outside** the V8 heap, so `--max-old-space-size` (75 % of the limit) doesn't stop them. The container grows until the kernel's cgroup OOM killer kills it at the 384 Mi limit.
- The container restarts, memory drops back, and the leak starts again: a sawtooth that repeats every ~13 min.

**Synchronized failure.** Both leak pods start at about the same time and leak at the same rate, so they hit the limit at about the same time. If both are OOM-killed within a few seconds of each other, no pod is Ready, and Envoy answers 503 for everyone until one restarts. Identical replicas fail together when the cause is deterministic. That's one reason why real systems add jitter, and why replicas don't protect against bugs.

**What would catch a leak.**
- A memory-trend alert (`predict_linear` of the working set reaching the limit).
- A restart / OOMKilled alert (`increase(kube_pod_container_status_restarts_total[15m]) > 0`).
- A much longer bake.

Stage 7 has none of these.

## Signals and what they mean

- **Pods by version (`ep_build_info`).** Shows whether the bad version ever served, and for how long. crashloop never shows up (it exits before serving `/metrics`). notready shows up but takes no traffic.
- **Ready, updated, total replicas.** total 3 (a surged pod) with available 2 for minutes means the rollout is stuck safely. updated 2 and available 2 means the rollout finished and the bad version serves everyone.
- **Restarts and OOMKilled.** Climbing restarts on new pods means crashloop. OOMKilled on both pods near the same time means the leak reached the limit.
- **Memory vs limit.** A straight line upward after the deploy is the leak. The slope gives the time to the limit.
- **p99 / latency-bad ratio.** slow: p99 = baseline + 80 ms, and the latency-bad ratio jumps to ~100 % once all pods are new.
- **5xx ratio.** errors: ~5 % once all pods are new (about 2.5 % halfway through the rollout).
- **Edge responses.** 503s from Envoy mean no ingest-api pod was ready: only the leak's synchronized OOM should do this.
- **SLO burn rates and alerts.** How close a page got. None is expected.
- **deploy.json.** The pipeline's own view: what it detected, when (from the upgrade's start), and how long the rollback took.

## Pitfalls

- **The bake sees the whole service, not just the new pods.** During a partial rollout the old pods dilute the signal. Errors at 5 % on one of two pods are 2.5 % overall.
- **The baseline must be clean.** The bake compares p99 with the 60 s baseline before the deploy. If the experiment's load (300 events/s) is still ramping, the baseline is off.
- **"Success" from the pipeline isn't proof.** The leak build passes every phase and gets `result: success`. The pipeline can only reject what it measures.
- **A stuck rollout ties up the release for 5 minutes.** If the next run starts before Helm and the rollback are done, it deploys on top of a half-finished release. That's why run.sh waits until ingest-api is back on the good version.
- **The leak needs time.** At ~18 MB/min per pod and about 230 MB of headroom, the first OOM comes ~13 min after the rollout. A 9 min run would never show it.
- **Two loads at once.** deploy.sh runs its own k6 (5 req/s) during the deploy. It's small next to 300 events/s, but its requests count in the same metrics.

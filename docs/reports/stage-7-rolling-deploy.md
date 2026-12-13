# Stage 7: rolling deployment under load (S7-F5)

Built in step 9 of the [Stage 7 plan](../plans/stage-7-server-build-plan.md). The settings and why each one is needed:
[docs/design/deployment.md](../design/deployment.md#why-zero-downtime-needs-several-cooperating-settings-step-9).

## Method

`make rollout-audit` (tools/rollout-audit) runs one rollout under constant load through Envoy:

1. A run-scoped tenant with limits far above the load, so a 429 never comes from its own limit.
2. k6 at `RATE`/s (default 200) for 60 s: phase "before". The consumer groups' lag at that point is the baseline.
3. The rollout (`restart`, `upgrade` to `VERSION`, `delete-pod` one pod at a time, or the `negative` control) while
   k6 continues: phase "during", until no pod of the component is still terminating.
4. 60 s more: phase "after".
5. The verdict (`tools/rollout-audit/src/verdict.ts`):
   - failed requests == 0: anything but 202, connection errors included; 429s are reported, not counted;
   - every acknowledged event in ClickHouse once drained;
   - stored beyond the 202s only up to the answers without a verdict;
   - duplicate rows not merged yet ≤ max(50, 2 % of the 202s);
   - every consumer group back to its baseline + 200;
   - no page fired in the window, the rollout completed, no container restarted.

`make rollout-audit-all` runs the whole of step 9.3. The detail of every run is in `docs/generated/rolling-deploy.json`
and `.run/rollout-audit/<run>/` (the k6 summaries and logs with the time of each failure, and the measurements).

The **negative control** (`ACTION=negative`): with no load, the component gets `preStop.sleepSeconds: 0` and
`SHUTDOWN_DEADLINE_MS=1`. A restart under load then kills pods with requests in flight while Envoy still sends them
traffic. The run must fail; the release is then rolled back (`helm rollback`). A negative control that passes means
the test cannot see a failure.

## Fixes made while working through 9.2

The settings 9.2 lists were already in place from steps 1b, 3b and 5. Step 9 makes them checked
(`make rollout-config-check`, rules R1 to R8, on all four environments) and adds the no-op expand migration
(`db/migrations/0022`). Fixes found by running the audit are recorded here, with the run that showed the problem:

| Run | Symptom | Cause | Fix |
| --- | --- | --- | --- |
| | *(no run yet: the rollouts under load are run on the cluster, plan step 9.3)* | | |

## Results

<!-- rollout-audit: generated, do not edit by hand -->
### Done when (step 9.4)

| Target | Now | Needed | |
| --- | --- | --- | --- |
| ingest-api (restart / upgrade) | 0 | 5 | not yet |
| consumers (restart / upgrade) | 0 | 3 | not yet |
| all (restart / upgrade) | 0 | 3 | not yet |
| negative control fails | 0 | 1 | not yet |
| graceful shutdown (delete-pod) ingest-api | 0 | 1 | not yet |
| graceful shutdown (delete-pod) consumers | 0 | 1 | not yet |

### Runs (newest first; 0 in docs/generated/rolling-deploy.json)

| Run | When (UTC) | Env | Component | Action | Rate/s | Requests | Failed | 429 | Lost | Dup. (bound) | Rollout s | p99 ms before / during / after | Rebalances | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
<!-- /rollout-audit -->

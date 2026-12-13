# Runbook: switch to (or change) tenant partitioning of aggregates.out

- **When:** deploying Stage 7 step 6c (the partition-parallel rule engine, [ADR 0032](../adr/0032-partition-parallel-rule-engine.md))
  over a system that ran the Stage 5 leader engine, or changing the partition count of `aggregates.out`.
- **Why it matters:** the engine assumes every record of a tenant is on that tenant's partition
  (`murmur2(tenant) mod P`). Records written before the switch (window-key partitioning), or before a partition
  count change, sit elsewhere: with more than one engine, the owner of a tenant would miss those partials.
- **Not a page.** A planned change; nothing here is urgent.

## Signals

- `ep_rule_engine_misplaced_records_total` (rule engine): records read off their tenant's partition. Must stay flat
  (0 rate) before more than one engine runs.
- `kafka_consumergroup_lag{consumergroup="rule-engine"}`: the engine's lag on `aggregates.out`.
- Autoscaling dashboard, row "Rule engine": partitions owned per instance, fenced writes, misplaced records.

## Procedure (drain, deploy, resume)

1. **Hold the engine at one replica.** Kubernetes: `kubectl -n ep-app annotate scaledobject rule-engine
   autoscaling.keda.sh/paused-replicas=1 --overwrite`. Compose: run one engine only.
2. **Stop the processor** (Kubernetes: `kubectl -n ep-app annotate scaledobject processor
   autoscaling.keda.sh/paused-replicas=0 --overwrite`; compose: `make down` or stop the process). Ingest keeps
   accepting; `events.raw` buffers.
3. **Let the engine catch up:** the `rule-engine` group's lag on `aggregates.out` reaches 0 and the evaluation
   watermark stops moving (`/debug/stats`: `eval_watermark_ms`, `open_windows` near 0 after the grace).
4. **Deploy** the new processor and engine images (`helmfile apply` / `make k8s-up`). The new processor writes with
   `AGG_PARTITIONING=tenant` (the default). For a partition count change: create the topic's new partitions now,
   while nothing writes to it, then restart the processor and the engine (both read the count at start).
5. **Resume the processor** (remove its paused annotation). It restores from its checkpoints and re-emits only what
   it had not published.
6. **Verify with one engine** for a few minutes: `ep_rule_engine_misplaced_records_total` does not increase.
   Records still off-partition (a late update of an old window can be re-emitted) are fine with one engine.
7. **Release the engine** (remove its paused annotation): KEDA scales it on lag from now on. Every instance shows
   partitions owned; `ep_rule_engine_fenced_writes_total` stays 0 outside rebalances.

## Rollback

Pause the engine at one replica (step 1): one instance owns every partition and evaluates every tenant, whatever the
partitioning. `AGG_PARTITIONING=key` on the processor restores the Stage 5 placement (then keep the engine at one
replica).

## Notes

- The drain costs freshness, not data: events wait in `events.raw` for the duration of the deploy.
- A salted (hot) tenant's partials all go to its one partition: aggregates are small (one record per window per
  source partition per version), see [autoscaling.md](../design/autoscaling.md).

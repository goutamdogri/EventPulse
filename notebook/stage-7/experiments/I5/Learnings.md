# I5 Learnings: what happens when a data store runs out of disk

Every stateful component in EventPulse writes to a disk: Kafka its log segments, ClickHouse its parts, Postgres its tables and WAL. A disk filling up is one of the most common real outages, and also one of the most predictable, because disks fill over hours or days, not seconds. That is why the hypothesis expects an alert "long before exhaustion". I5 asks two questions. What does each store do when its disk is full? And can the monitoring even see the disk filling?

1. Something takes space on the volume: data growth, a forgotten file, logs, a retention setting that's too long.
2. Free space shrinks. A disk-usage metric should show it, and a trend alert should predict when it reaches 0.
3. If nothing reacts, writes start failing with "no space left on device" (ENOSPC). Each store handles that differently:
   - a Kafka broker stops its log dir and gives up its partitions;
   - ClickHouse refuses inserts;
   - Postgres can't write WAL and refuses writes, or stops.
4. On a shared node disk, the kubelet may react first: below its eviction threshold it marks the node with DiskPressure and evicts pods.
5. When space comes back, writers retry and the stores recover, if nothing was corrupted on the way.

See also: [I1 Learnings](../I1/Learnings.md) (what happens when a component is gone) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Volumes, PVCs and storage classes.** A pod's data lives on a volume, which the pod asks for with a PersistentVolumeClaim (PVC). The storage class decides what the volume really is:
- in the cloud, an EBS disk of a fixed size, for example 5 Gi;
- in k3d, `local-path`, which is just a directory on the node.

The PVC says "5 Gi", but a local-path directory is not limited to 5 Gi. It can grow until the node's disk is full. So a "volume full" experiment can't really happen locally; the realistic local failure is the node's disk (here the laptop's disk) filling.

**Node disk = the laptop disk.** k3d nodes are docker containers. Their filesystem, and every local-path volume inside it, lives on the docker host's disk. All three nodes share that one disk, so a file written on any volume shows up as less free space on every node at once.

**Disk metrics at two levels.**
- **Per volume:** `kubelet_volume_stats_*{persistentvolumeclaim}`. kubelet reports these for volume plugins that support it (EBS, most CSI drivers). For local-path it may report nothing, and an alert built on it is then blind.
- **Per node:** `node_filesystem_avail_bytes` from node_exporter. It sees the whole disk, but not which volume or pod used the space.

**kubelet eviction and DiskPressure.** kubelet watches the node's disk. Below its hard eviction threshold (`nodefs.available<5%` in this cluster, set in `deploy/k3d/cluster.yaml` because the default 10-15 % tainted every node on a full laptop disk), it sets the node condition **DiskPressure**, taints the node so nothing new is scheduled, and **evicts** pods until enough space is free. Evicting a stateful pod on local-path is bad: the pod is pinned to its node by its volume, so it comes back on the same node and the same full disk.

**fallocate.** It reserves the blocks for a file without writing them, so 1 GiB is "used" in a fraction of a second, with almost no IO. The fallback, `dd`, really writes 1 GiB of zeros, which costs IO time on the disk the stores also write to.

**ENOSPC per store.**
- **Kafka:** a log dir that can't be written goes offline. The broker gives up leadership of its partitions and, with one log dir, shuts down. With 3 brokers and min ISR 2, writes continue on the other two.
- **ClickHouse:** an insert that can't write its part fails with an error. The sink retries and doesn't commit its Kafka offset, so its lag grows and nothing is lost.
- **Postgres:** WAL can't grow, so every write fails. If the disk is full at a checkpoint, the server can shut down.

**Disk-trend alerts.** A threshold alert ("free < 10 %") fires late. A trend alert uses `predict_linear(node_filesystem_avail_bytes[6h], 24*3600) < 0`, meaning "at this rate the disk is full within a day". It gives hours of warning for slow growth. Neither exists in EventPulse's Stage 7 rules.

## Signals and what they mean

- **Node filesystem free.** Its drop at the fill shows the node sees the space. A drop of about 1 GiB on every node at the same moment confirms the disk is shared.
- **Node filesystem free (%).** The distance to the 5 % eviction threshold. On a nearly full laptop disk, this matters more than anything inside the volume.
- **Volume used per PVC.** It rises by 1 GiB on the target's PVC if kubelet reports local-path volumes. If the panel is empty, a per-volume alert would never fire locally.
- **DiskPressure / evicted pods.** Should stay 0. Any 1 means the fill pushed the node below the threshold, which hurts every pod on the disk, not only the target.
- **Ingest responses, p99, lag.** These show whether the pipeline noticed. A short p99 bump at the fill means IO contention from writing the file; a lasting change means the store itself was affected.
- **Disk write throughput, IO time.** A spike at the fill is the write. IO time near 100 % means every IO-bound component waits.
- **Alerts.** None is expected. If one fires, check what it measured.

## Pitfalls

- **The PVC size is a label, not a limit, on local-path.** "Fill to 95 %" of a 5 Gi PVC means nothing there. `percent:` measures `df` on the directory, which is the laptop disk.
- **A laptop disk that is already nearly full.** If the host has less than 5 % free before the experiment, every node is already under DiskPressure, and pods may be evicted before the fill even starts. Check `df` first: the script refuses below the eviction threshold + fill + margin.
- **Image GC.** At 95 % used, kubelet deletes unused images (`image-gc-high-threshold=95`). Seeded images can disappear and later have to be pulled again.
- **The fill can outlive the run.** If the runner crashes, the file stays on the volume and takes host disk until someone deletes it (`make chaos-revert-all`; the debug container also deletes it at its own deadline).
- **Shared disk means a shared blast radius.** "Fill ClickHouse's disk" locally means "fill everyone's disk": the target choice changes which store writes the file, not who is affected.
- **No alert does not mean no problem.** Stage 7 has no disk alert. A green dashboard during the fill only says the fill was small, not that the system would have warned in time.

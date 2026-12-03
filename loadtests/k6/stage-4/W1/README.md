# W1 Postgres vs ClickHouse at scale

Why this experiment and what I expect: see [notebook/stage-4/experiments/W1/Explanation.md](../../../../notebook/stage-4/experiments/W1/Explanation.md)

W1 is not a load test: no k6, no HTTP server under test. It runs the same four dashboard questions against the two stores EventPulse has had for events, at growing table sizes, and records what each engine had to do to answer them. The folder lives next to the other experiments so everything for W1 is in one place.

| File | What it is |
| --- | --- |
| `run.sh` | the whole experiment, one command: load every size, measure, record |
| `cold.sh` | the cold-cache hook `tools/w1-bench` calls before every cold run |
| `sql/pg/q1..q4.sql`, `sql/ch/q1..q4.sql` | the query pairs, side by side (`sql/README.txt`) |
| `dashboard.spec.json` | the spec of the Grafana dashboard (regenerate with the experiment-helper's `gen_dashboard.py`) |
| `tools/w1-bench` (repo root) | the measuring tool: timed runs, plans, `query_log`, sizes |

## 1. Start the databases

Both engines run in Docker with the same budget, so the comparison is about the engines and not the containers:

| | ClickHouse (`ep-clickhouse`) | Postgres (`ep-pg-bench`, only for W1) |
| --- | --- | --- |
| Image | `clickhouse/clickhouse-server:25.8` | `postgres:15` (same as the pipeline's Postgres) |
| CPU | `cpus: 4` (CH_CPUS), not pinned | `cpus: 4` (CH_CPUS), not pinned |
| Memory | 6 GB (CH_MEM), page cache included | 6 GB (CH_MEM), page cache included |
| Swap | none (`memswap_limit` = `mem_limit`) | none (`memswap_limit` = `mem_limit`) |
| Table | `eventpulse_w1.events_raw`, created `AS eventpulse.events_raw` (same columns, codecs, sorting key, day partitions, bloom filter on `event_id`) | `w1.events`, the Stage 1-3 table of `db/migrations/0002` + `0005` (payload `jsonb`, PK `(tenant_id, event_id)`, index `(tenant_id, occurred_at)`) |
| Settings | the stack's own (`infra/compose/clickhouse/`) | set in `docker-compose.runtime.yml`, service `pg-bench`: `shared_buffers` 1.5 GB, `effective_cache_size` 4 GB, `work_mem` 64 MB, 4 parallel workers, `random_page_cost` 1.1, autovacuum off (`run.sh` vacuums after each load), `shm_size` 2 GB (parallel VACUUM / index builds need up to 1 GB of shared memory) |

`pg-bench` is in the compose profile `w1`, so `make up` and `make infra-up` never start it. `run.sh` starts it (or `make w1-up`).

Two 6 GB databases do not fit next to Kafka and the services on a 14 GB machine. Before a measured run, stop the pipeline. ClickHouse, Prometheus, node_exporter and Grafana stay up:

```bash
make down            # the Node services
make kafka-down      # the three brokers and the Schema Registry
make test-infra-down # Toxiproxy
```

`run.sh` refuses to start with less than `MIN_FREE_MEM_GB` (8) available. Check by hand: `grep MemAvailable /proc/meminfo`.

## 2. Run configuration

The variable is the **table size** (total rows), grown in place: 1M, then +9M, +90M and +200M. All rows fall in the same 30 days, so a bigger table means more rows per hour, the same as a busier system.

| Knob | Default | What it does |
| --- | --- | --- |
| `SIZES` | `1M 10M 100M 300M` | totals to measure, in order (K / M suffix) |
| `WARMUP` | 3 | untimed runs per query and engine before the timed ones (fill the caches) |
| `WARM` | 20 | timed warm runs per query and engine; the engines alternate, and which one goes first alternates too |
| `COLD` | 3 | timed cold runs per query and engine; each one comes after `cold.sh` (restart the engine, `sync`, drop the OS page cache) |
| `COLD_OS_CACHE` | 1 | 0 = cold runs only restart the engine (no sudo). Plumbing trials only |
| `SWAP_RESET` | 1 | before each size's measurements, `swapoff -a && swapon -a` moves what a load pushed into swap back to memory. Every measure window records the host's swap-ins / -outs in `runs.tsv` (status `SWAPPED` if any) |
| `SWAPPINESS` | 1 | `vm.swappiness` for the whole run (`sudo sysctl -w`), restored on exit. 1 = the kernel swaps only under real memory shortage, not idle memory early (default 60). Empty = leave it |
| `MAX_SECONDS` | 300 | one engine stops its warm runs of one query after this much time (at least 5 runs) |
| `TENANT` | `bench_0` | the generator's heaviest tenant |
| `MIN_FREE_MEM_GB` | 8 | preflight |
| `PG_BYTES_PER_ROW` / `CH_BYTES_PER_ROW` / `DISK_MARGIN_GB` | 220 / 60 / 15 | disk guard: a size is SKIPPED (runs.tsv) if it would not fit |
| `MERGE_WAIT_S` | 1800 | longest wait for ClickHouse's background merges after a load |
| `RESULTS_NAME` | `w1-<date>` | results folder |

Per size, `run.sh` does these steps:

1. **load**
   - ClickHouse runs `clickhouse/generator/generate.sql` for the new rows. These are the S4-F8 synthetic events: 1000 skewed tenants, 21 skewed types, `occurred_at` uniform over 2026-10-29 to 2026-11-28, about 85 % of events with a value.
   - The same new rows are copied into Postgres as TSV and `COPY`, one day at a time, ordered by `occurred_at`. Postgres' indexes are dropped before the copy and rebuilt after it, then `VACUUM (ANALYZE)` and `CHECKPOINT`. The load then checks that both indexes exist, that this VACUUM is recorded, and that at least 99 % of the heap pages are all-visible. Otherwise the size is FAILED and the run stops: a later size builds on this one.
   - ClickHouse waits until no merge runs for 30 s.
2. **sizes**: rows and disk use (`sizes.tsv`, `columns.tsv`). It fails if the row counts of the two engines differ.
3. **run**: for each query pair, warm-up runs, then the warm runs, then one `EXPLAIN` per engine. Postgres' is `ANALYZE, BUFFERS`; ClickHouse's is `indexes = 1`. Then the cold runs, plus one cold `EXPLAIN ANALYZE` for Postgres. The tool checks that both engines gave the same answer.

The queries, all for `TENANT`:

| | Question | Range |
| --- | --- | --- |
| Q1 | count per minute | the last hour (2026-11-27 23:00 to 2026-11-28 00:00) |
| Q2 | top 10 types | the last day |
| Q3 | count and average value per day | all 30 days |
| Q4 | one event by `(tenant_id, event_id)` | a different sampled id per run |

Rough time:

- **load + measure:** `make w1-dry` prints the estimate per size (about 1.5 to 2 h).
- **disk at 300M:** about 80 GB at the peak (Postgres about 220 B/row, ClickHouse about 60 B/row, estimates).

## 3. Instrumentation needed

No service code changes. The numbers come from the engines themselves, plus the host:

- **ClickHouse `system.query_log`** (on by default; `infra/compose/clickhouse/config.d/eventpulse.xml`). For every timed run, by `query_id`, it gives:
  - `query_duration_ms`, `read_rows`, `read_bytes`;
  - `memory_usage` (the peak);
  - `ProfileEvents['OSReadBytes']` (bytes the query really read through the OS).
- **ClickHouse `system.parts` / `system.columns`:** bytes on disk, compressed and uncompressed bytes per column, parts, and primary index bytes.
- **Postgres `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`:**
  - the plan;
  - rows looked at by the scans (kept + removed by a filter or a recheck);
  - blocks hit in `shared_buffers` and blocks read from the OS;
  - hash and sort memory.
- **Postgres `pg_relation_size`** for the heap, the TOAST table and each index.
- **Client time** measured by `tools/w1-bench`. It is the same for both engines: Node 24 on the host, through the Docker port to the container (Postgres `:5435`, ClickHouse HTTP `:8123`).
- **Prometheus, for the dashboard only:**
  - ClickHouse's own `/metrics` (job `clickhouse`): `ClickHouseProfileEvents_SelectQuery`, `_SelectedRows`, `_SelectedBytes`, `_ReadCompressedBytes`, `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed`;
  - node_exporter (job `node`): `node_disk_read_bytes_total`, `node_disk_reads_completed_total`, `node_disk_io_time_seconds_total`, `node_memory_Cached_bytes`, `node_memory_MemAvailable_bytes`, `node_cpu_seconds_total`, `node_pressure_io_waiting_seconds_total`, `node_pressure_memory_waiting_seconds_total`, `node_vmstat_pswpin` / `pswpout`, `node_filesystem_avail_bytes`.
  - pg-bench has no exporter: Postgres shows up only in the host panels.

New code for W1 (none of it is in a service):

- `tools/w1-bench`: the measuring tool;
- service `pg-bench` in `infra/compose/docker-compose.runtime.yml` (profile `w1`, volume `eventpulse-w1-pg-data`);
- the `chart` subcommand of the shared `loadtests/k6/analyze.py`;
- Makefile targets `w1-up`, `w1-dry`, `w1-run`, `w1-chart`, `w1-drop`.

## 4. Grafana panels

Dashboard: [`infra/observability/dashboards/stage-4/W1 - Postgres vs ClickHouse.json`](../../../../infra/observability/dashboards/stage-4/W1%20-%20Postgres%20vs%20ClickHouse.json). Device `nvme0n1`, 12 CPUs.

| # | Panel | Query (job filters omitted, [w] = `$__rate_interval`) | What it shows |
| --- | --- | --- | --- |
| 1.1 | ClickHouse SELECT queries / s | `rate(ClickHouseProfileEvents_SelectQuery[w])` | when ClickHouse's timed runs happen |
| 1.2 | ClickHouse rows selected / s | `rate(ClickHouseProfileEvents_SelectedRows[w])` | rows read after index pruning |
| 1.3 | bytes selected vs compressed bytes read | `rate(..._SelectedBytes[w])`, `rate(..._ReadCompressedBytes[w])` | the compression the queries enjoyed |
| 2.1 | Disk read throughput | `rate(node_disk_read_bytes_total{device="nvme0n1"}[w])` | bytes that came from the disk, not a cache |
| 2.2 | Disk reads / s and busy time | `rate(node_disk_reads_completed_total[w])`, `rate(node_disk_io_time_seconds_total[w])*1000` | random (many small reads) vs sequential; busy per mille |
| 2.3 | OS page cache size | `node_memory_Cached_bytes` | drops at every cold run, refills as tables are read |
| 3.1 | Host CPU by mode | `sum by (mode)(rate(node_cpu_seconds_total{mode!="idle"}[w])) / 12` | user vs iowait while queries run |
| 3.2 | ClickHouse memory | `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed` | ClickHouse's tracked memory vs its container |
| 3.3 | IO and memory pressure | `rate(node_pressure_io_waiting_seconds_total[w])`, `rate(node_pressure_memory_waiting_seconds_total[w])` | time spent waiting for IO / memory |
| 4.1 | Memory available | `node_memory_MemAvailable_bytes` | keep above 2 GB |
| 4.2 | Swap in / out | `rate(node_vmstat_pswpin[w])`, `rate(node_vmstat_pswpout[w])` | must be 0 |
| 4.3 | Free disk on / | `node_filesystem_avail_bytes{mountpoint="/"}` | keep above 15 GB |

Paste these into Grafana Explore to check that the data is there:

- `rate(ClickHouseProfileEvents_SelectQuery{job="clickhouse"}[1m])`
- `rate(node_disk_read_bytes_total{job="node",device="nvme0n1"}[1m])`

## 5. Run it

```bash
make w1-dry                    # (a) the plan, disk and time estimate; nothing runs
```

```bash
SIZES=1M WARM=5 COLD=1 COLD_OS_CACHE=0 MIN_FREE_MEM_GB=4 RESULTS_NAME=w1-trial loadtests/k6/stage-4/W1/run.sh   # (b) plumbing trial
```

```bash
make w1-run                    # (c) the full experiment (asks for the sudo password once, in this terminal)
```

(d) **One size or one query by hand**, with the data already loaded:

```bash
node --env-file=infra/compose/.env tools/w1-bench/src/cli.ts run --size 10M --out /tmp/w1-manual --queries q3 --cold 0
```

(e) **Start again from an empty table:** `make w1-drop` (asks first). Results folders are kept.

A trial leaves its rows loaded: the full run then skips the load of 1M and goes on from there.

Watch a run from another terminal:

```bash
docker stats ep-clickhouse ep-pg-bench
```

```bash
tail -f loadtests/k6/stage-4/W1/results/<name>/runs.jsonl
```

Results go to `loadtests/k6/stage-4/W1/results/<RESULTS_NAME>/`:

| File | Content |
| --- | --- |
| `summary.tsv` | one row per size × query × engine × mode (warm / cold): n, p50 / p95 / min / max client ms, server ms, rows and bytes read, bytes from the OS, memory, result rows, same answer, Postgres plan nodes |
| `runs.jsonl` | every timed run |
| `sizes.tsv`, `columns.tsv` | disk use per size (Postgres per relation, ClickHouse per table and per column) |
| `load.tsv` | seconds per load step (generate, copy, index, vacuum, merge wait) |
| `runs.tsv` | start / end epoch of each size's load and measure phase (to zoom Grafana), status |
| `env.txt` | commit, kernel, versions, container limits, engine settings |
| `plans/` | `<size>-<q>-pg-warm.json`, `-pg-cold.json`, `-ch.txt` |
| `answer-mismatch-*.txt` | only if the engines disagreed |

Charts (PNG, log scales, one subplot per query, one line per engine), written to `results/<name>/charts/`:

```bash
make w1-chart NAME=<RESULTS_NAME>
```

## 6. What this script changes on my machine

- **Starts the container `ep-pg-bench`** and creates the volume `eventpulse-w1-pg-data`. Both stay after the run (so the data can be reused). `make w1-drop` removes them.
- **Creates the ClickHouse database `eventpulse_w1`**, which grows to about 15 GB at 300M rows. `make w1-drop` drops it. The pipeline's `eventpulse` database is only read (`CREATE TABLE ... AS` copies its definition).
- **`sudo -v`** at the start (cold runs only). It asks for the password in the terminal, and a background loop keeps the ticket fresh until `run.sh` exits.
- **`cold.sh` before every cold run:**
  - `docker restart ep-pg-bench` or `docker restart ep-clickhouse`;
  - `sync`, then `sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches'`. This drops the clean page cache of the **whole host**, so other programs get slower for a moment. It loses no data.
  - Restarting ClickHouse also interrupts the pipeline's ClickHouse, which is why the pipeline is stopped first.
- **`sudo -n swapoff -a && sudo -n swapon -a`** before each size's measurements (`SWAP_RESET=1`). Swap stays on and has the same size afterwards; it is just emptied. It is skipped when the swapped memory would not fit back into RAM with 2 GiB to spare.
- **`sudo -n sysctl -q -w vm.swappiness=1`** at the start (`SWAPPINESS`), and back to the old value in the EXIT trap (Ctrl+C included). If the restore fails, the script prints the command to run by hand.
- **Nothing else to restore:** no ulimit or tc change. The containers' no-swap limit is part of `docker-compose.runtime.yml`.

## 7. Analyze in Grafana

Import the dashboard JSON (Dashboards → New → Import, pick the Prometheus datasource). Set the time range to one size's `measure` window from `runs.tsv` (epoch seconds × 1000 in the URL `from=` / `to=`). Then read the rows in this order:

1. **Row 4 first:** is the run valid? Swap 0 (also in `runs.tsv`: `swap_in_pages` / `swap_out_pages`), memory above 2 GB, enough disk.
2. **Row 1:** when ClickHouse was running its queries.
3. **Row 2:** whether the bytes came from disk or cache. Postgres' big queries show here.
4. **Row 3:** where the cost landed.

The headline numbers come from `summary.tsv`, not from Grafana.

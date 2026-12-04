#!/usr/bin/env python3
"""Stage 6 dashboards, one per step that adds metrics (step 1: pgbouncer).

Same rendering as stage-5/generate.py (Grafana 13, schemaVersion 39, datasource uid "prometheus"), reused from there so
both stages look alike; tags say stage-6. Imported by hand like the other stage JSONs:
    python3 infra/observability/dashboards/stage-6/generate.py
"""
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("stage5_generate", HERE.parent / "stage-5" / "generate.py")
_s5 = importlib.util.module_from_spec(_spec)
# stage-5/generate.py writes its own JSONs when executed; import only its helpers.
_src = (HERE.parent / "stage-5" / "generate.py").read_text()
_helpers = _src.split('\nING = ')[0]
exec(compile(_helpers, str(HERE.parent / "stage-5" / "generate.py"), "exec"), _s5.__dict__)
q, p99, p50 = _s5.q, _s5.p99, _s5.p50


def dashboard(uid, title, description, rows):
    d = _s5.dashboard(uid, title, description, rows)
    d["tags"] = ["eventpulse", "stage-6"]
    return d


PGB = '{job="pgbouncer"}'

PGBOUNCER = dashboard("ep-stage6-pgbouncer", "EventPulse Stage 6 - PgBouncer (S6-F3)",
    "Transaction pooling in front of every Postgres: client vs server connections, waiting clients, throughput per "
    "PgBouncer database, and each service's node-postgres pool. docs/postgres-notes.md, ADR 0021. S1 / S2.", [
    ("Clients vs server connections", [
        {"title": "Clients active / waiting per database", "desc": "cl_waiting > 0 = clients queued for a server connection (pool_size reached). They fail after query_wait_timeout (10 s).",
         "targets": [q(f"sum by (database) (pgbouncer_pools_client_active_connections{PGB})", "active {{database}}"), q(f"sum by (database) (pgbouncer_pools_client_waiting_connections{PGB})", "waiting {{database}}")]},
        {"title": "Server connections active / idle per database", "desc": "What Postgres actually sees: bounded by pool_size (+ reserve_pool_size).",
         "targets": [q(f"sum by (database) (pgbouncer_pools_server_active_connections{PGB})", "active {{database}}"), q(f"sum by (database) (pgbouncer_pools_server_idle_connections{PGB} + pgbouncer_pools_server_used_connections{PGB})", "idle {{database}}")]},
        {"title": "Longest client wait (s)", "unit": "s", "desc": "SHOW POOLS maxwait: how long the oldest waiting client has waited.",
         "targets": [q(f"max by (database) (pgbouncer_pools_client_maxwait_seconds{PGB})", "{{database}}")]},
        {"title": "Client connections vs server connections (all databases)", "desc": "The multiplexing ratio: many clients, few servers.",
         "targets": [q(f"sum(pgbouncer_used_clients{PGB})", "clients"), q(f"sum(pgbouncer_used_servers{PGB})", "servers")]},
    ]),
    ("Throughput and time", [
        {"title": "Transactions and queries per database (/s)", "unit": "ops",
         "targets": [q(f"sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m]))", "tx {{database}}"), q(f"sum by (database) (rate(pgbouncer_stats_totals_queries_pooled_total{PGB}[1m]))", "queries {{database}}")]},
        {"title": "Average client wait per transaction (ms)", "unit": "ms", "desc": "Time clients spent waiting for a server connection, per pooled transaction.",
         "targets": [q(f"1000 * sum by (database) (rate(pgbouncer_stats_totals_client_wait_seconds_total{PGB}[1m])) / clamp_min(sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m])), 1e-9)", "{{database}}")]},
        {"title": "Average transaction time on the server (ms)", "unit": "ms",
         "targets": [q(f"1000 * sum by (database) (rate(pgbouncer_stats_totals_server_in_transaction_seconds_total{PGB}[1m])) / clamp_min(sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m])), 1e-9)", "{{database}}")]},
        {"title": "Server parses vs client parses (/s)", "desc": "Protocol-level prepared statements (max_prepared_statements): server parses > client parses = statements re-prepared on new server connections.",
         "targets": [q(f"sum(rate(pgbouncer_stats_totals_client_parses_total{PGB}[1m]))", "client"), q(f"sum(rate(pgbouncer_stats_totals_server_parses_total{PGB}[1m]))", "server")]},
    ]),
    ("Service pools (packages/pg) and Postgres", [
        {"title": "node-postgres pool clients by state", "desc": "ep_pg_pool_clients: waiting > 0 = the service's own pool (max) is the bottleneck, before PgBouncer.",
         "targets": [q("sum by (job, pool, state) (ep_pg_pool_clients)", "{{pool}} {{state}}")]},
        {"title": "Postgres backends by state (core)", "desc": "pg_stat_activity through postgres-exporter: stays near the PgBouncer pool sizes however many service processes run.",
         "targets": [q('sum by (state) (pg_stat_activity_count{job="postgres", datname=~"eventpulse.*"})', "{{state}}")]},
    ]),
])

for name, d in [("pgbouncer", PGBOUNCER)]:
    (HERE / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
    print(f"wrote {name}.json: {sum(1 for p in d['panels'] if p['type'] != 'row')} panels")

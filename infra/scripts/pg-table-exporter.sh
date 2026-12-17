#!/usr/bin/env bash
# pg-table-exporter.sh - size, rows, dead rows and vacuum activity of chosen tables, for node_exporter's textfile
# collector
#
# Why (added for S4, partition pruning and retention): the question there is what DELETE vs DROP PARTITION does to a
# table: does the disk usage go down, how many dead rows are left, does (auto)vacuum run and how long. postgres-
# exporter's table collector is per relation (one series per partition, thousands with many partitions) and needs a
# scrape job for the experiment database. This samples only the tables I name, folds partitions into their parent,
# and works for S1's short-lived pg-s1 like pg-activity-exporter.sh.
#
# Output file: <textfile dir>/<OUT_NAME>, default ep_pg_tablestat.prom. Every series has db="<PGDATABASE>"; table is
# a top-level table (a partitioned parent with its partitions summed, or a plain table).
#   ep_pg_tablestat_bytes{table,kind}           kind=heap (pg_table_size: data + TOAST + free space map + visibility
#                                               map) or indexes (pg_indexes_size); summed over the partitions
#   ep_pg_tablestat_partitions{table}           leaf partitions (0 for a plain table)
#   ep_pg_tablestat_rows{table,kind}            kind=live | dead: n_live_tup / n_dead_tup (estimates kept by the stats
#                                               system, updated by DML, VACUUM and ANALYZE)
#   ep_pg_tablestat_vacuum_total{table,kind}    kind=auto | manual: autovacuum_count / vacuum_count (counter)
#   ep_pg_tablestat_vacuum_running{table,phase} 1 while a VACUUM runs on the table (pg_stat_progress_vacuum)
#   ep_pg_tablestat_vacuum_progress_ratio{table} heap_blks_scanned / heap_blks_total of that VACUUM
#   ep_pg_tablestat_wal_bytes_total             WAL position of the server in bytes (pg_current_wal_lsn - 0/0): its
#                                               rate is the WAL written per second
#   ep_pg_tablestat_database_bytes              pg_database_size(PGDATABASE)
#
# Usage:  PGHOST=... PGPORT=5432 PGUSER=... PGPASSWORD=... PGDATABASE=s1 TABLES='ev_%' infra/scripts/pg-table-exporter.sh &
# Env:    the usual libpq PG* variables, TABLES (a LIKE pattern on the table name in schema public, letters, digits,
#         _ and % only; default %), INTERVAL (default 2 s), TEXTFILE_DIR, OUT_NAME
#
# Cost: one connection per sample. pg_table_size opens every partition with ACCESS SHARE; lock_timeout 100 ms makes
# a sample that would wait behind a DROP / DETACH (ACCESS EXCLUSIVE) give up instead of queueing in front of other
# sessions: that sample is skipped and the file keeps the previous values. With thousands of partitions one sample
# stats thousands of files, so keep INTERVAL at 2 s or more.
set -u
INTERVAL="${INTERVAL:-2}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEXTFILE_DIR="${TEXTFILE_DIR:-$HERE/../compose/textfile}"
OUT="$TEXTFILE_DIR/${OUT_NAME:-ep_pg_tablestat.prom}"
TABLES="${TABLES:-%}"
: "${PGDATABASE:?set PGDATABASE (and PGHOST, PGPORT, PGUSER, PGPASSWORD)}"
[[ "$TABLES" =~ ^[A-Za-z0-9_%]+$ ]] || { echo "TABLES may only contain letters, digits, _ and %" >&2; exit 1; }
command -v psql >/dev/null || { echo "psql not found" >&2; exit 1; }
mkdir -p "$TEXTFILE_DIR"
trap 'rm -f "$OUT" "$OUT.tmp"; exit 0' INT TERM EXIT
echo "pg-table-exporter: ${PGHOST:-local}:${PGPORT:-5432}/$PGDATABASE tables LIKE '$TABLES' -> $OUT every ${INTERVAL}s" >&2

# pg_partition_tree() returns no rows for a plain table, so plain tables are added to the leaves by hand.
read -r -d '' SQL <<EOSQL
SET lock_timeout = '100ms';
WITH t AS (
  SELECT c.oid, c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relname LIKE '$TABLES'
), leaf AS (
  SELECT t.relname AS tbl, t.oid AS root, p.relid FROM t, pg_partition_tree(t.oid) p WHERE p.isleaf
  UNION ALL SELECT t.relname, t.oid, t.oid FROM t WHERE t.relkind = 'r'
), agg AS (
  SELECT l.tbl, sum(pg_table_size(l.relid)) AS heap, sum(pg_indexes_size(l.relid)) AS idx,
         count(*) FILTER (WHERE l.relid <> l.root) AS parts,
         coalesce(sum(s.n_live_tup), 0) AS live, coalesce(sum(s.n_dead_tup), 0) AS dead,
         coalesce(sum(s.autovacuum_count), 0) AS av, coalesce(sum(s.vacuum_count), 0) AS mv
  FROM leaf l LEFT JOIN pg_stat_user_tables s ON s.relid = l.relid GROUP BY l.tbl
), d AS (SELECT current_database() AS db)
SELECT format('ep_pg_tablestat_bytes{db="%s",table="%s",kind="heap"} %s', db, tbl, heap) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_bytes{db="%s",table="%s",kind="indexes"} %s', db, tbl, idx) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_partitions{db="%s",table="%s"} %s', db, tbl, parts) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_rows{db="%s",table="%s",kind="live"} %s', db, tbl, live) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_rows{db="%s",table="%s",kind="dead"} %s', db, tbl, dead) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_vacuum_total{db="%s",table="%s",kind="auto"} %s', db, tbl, av) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_vacuum_total{db="%s",table="%s",kind="manual"} %s', db, tbl, mv) FROM agg, d
UNION ALL SELECT format('ep_pg_tablestat_vacuum_running{db="%s",table="%s",phase="%s"} 1', db, l.tbl, v.phase)
  FROM pg_stat_progress_vacuum v JOIN leaf l ON l.relid = v.relid, d
UNION ALL SELECT format('ep_pg_tablestat_vacuum_progress_ratio{db="%s",table="%s"} %s', db, l.tbl,
                        round(v.heap_blks_scanned::numeric / greatest(v.heap_blks_total, 1), 4))
  FROM pg_stat_progress_vacuum v JOIN leaf l ON l.relid = v.relid, d
UNION ALL SELECT format('ep_pg_tablestat_wal_bytes_total{db="%s"} %s', db, pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')) FROM d
UNION ALL SELECT format('ep_pg_tablestat_database_bytes{db="%s"} %s', db, pg_database_size(db)) FROM d;
EOSQL

while :; do
  # On a failed sample (lock_timeout, server down) keep the last file for a lock timeout, remove it if the server
  # is gone: psql exit 2 = connection failure.
  lines=$(PGCONNECT_TIMEOUT=2 psql -XAtq -v ON_ERROR_STOP=1 -c "$SQL" 2>/dev/null); rc=$?
  if [ "$rc" = 0 ]; then
    printf '%s\n' "$lines" | sort -s -t'{' -k1,1 | awk '{ n = $0; sub(/\{.*/, "", n); sub(/ .*/, "", n)
        if (n != prev) { print "# TYPE " n " " (n ~ /_total$/ ? "counter" : "gauge"); prev = n }
        print }' > "$OUT.tmp" && mv "$OUT.tmp" "$OUT"
  elif [ "$rc" = 2 ]; then
    rm -f "$OUT"
  fi
  sleep "$INTERVAL"
done

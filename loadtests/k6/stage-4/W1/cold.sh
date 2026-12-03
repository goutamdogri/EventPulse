#!/usr/bin/env bash
# W1 cold-cache hook: called by tools/w1-bench before every cold run, with the engine as its only argument.
#
#   ./cold.sh pg   restart ep-pg-bench (empties shared_buffers, Postgres' own cache), then drop the OS page cache
#   ./cold.sh ch   restart ep-clickhouse (empties the mark cache, the uncompressed cache and the lazily loaded
#                  primary index), then drop the OS page cache
#
# "Cold" here means: as if the database had just started on a machine that never read this table. That is the
# usual definition in database benchmarks (restart the server + drop the OS caches). A real dashboard is rarely
# that cold; it shows what the disk costs when nothing helps.
#
# Needs sudo WITHOUT a prompt (sudo -n): run.sh asks for the password once at the start and keeps the ticket fresh.
# Writing 3 to /proc/sys/vm/drop_caches asks the kernel to drop clean page-cache pages, dentries and inodes. It only
# drops clean pages (nothing is lost), which is why `sync` runs first: it writes dirty pages so they become clean.
set -euo pipefail

engine=${1:?usage: cold.sh pg|ch}
case "$engine" in
  pg)
    docker restart ep-pg-bench >/dev/null
    # pg_isready only says the server accepts connections; that is what the tool needs
    for _ in $(seq 1 120); do
      docker exec ep-pg-bench sh -c 'pg_isready -q -U "$POSTGRES_USER" -d w1' && break
      sleep 0.5
    done
    ;;
  ch)
    docker restart ep-clickhouse >/dev/null
    for _ in $(seq 1 240); do
      docker exec ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT 1"' >/dev/null 2>&1 && break
      sleep 0.5
    done
    ;;
  *) echo "cold.sh: unknown engine $engine" >&2; exit 64 ;;
esac

# after the restart: the restart itself read files (catalog, part metadata) into the page cache.
# COLD_OS_CACHE=0 (plumbing trials only) skips this step and its sudo: the run is then only "restart-cold".
if [ "${COLD_OS_CACHE:-1}" = 1 ]; then
  sync
  sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches'
fi

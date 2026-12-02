W1 query pairs: the same question for each engine, in its own dialect, against its own real schema.
  pg/qN.sql  Postgres `events` (the Stage 1-3 table: payload jsonb, PK (tenant_id, event_id), index (tenant_id, occurred_at))
  ch/qN.sql  ClickHouse `events_raw` (the Stage 4 table, created AS eventpulse.events_raw in eventpulse_w1)
Postgres uses $1, $2, ... in the order of the "Params:" line; ClickHouse uses {name:Type}. The column aliases are the
same on both sides, so tools/w1-bench can check that both engines return the same answer.

-- S1 write workload: one ingest-like event per transaction (the INSERT that ingest-api does per accepted event).
-- pgbench runs this file in a loop on every client connection. A single statement is its own transaction, so every
-- loop is one commit, and every commit waits for its WAL record to be flushed to disk (synchronous_commit = on).
-- \set picks a tenant 1..50; the event id is random, so ON CONFLICT almost never fires (it is there because ingest
-- has it, not to dedupe).
\set t random(1, 50)
INSERT INTO s1_events (tenant_id, event_id, payload)
VALUES (:t, md5(random()::text || :client_id), '{"type":"click","props":{"page":"/home","ms":42}}')
ON CONFLICT DO NOTHING;

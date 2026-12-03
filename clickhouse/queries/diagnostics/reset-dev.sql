-- make ch-reset only (it asks first): removes the DEV database eventpulse and every table in it. make ch-migrate
-- recreates the schema; sink-clickhouse then re-reads events.raw from its committed offsets (reset the group to
-- earliest to reload the retained history).
DROP DATABASE IF EXISTS eventpulse SYNC;

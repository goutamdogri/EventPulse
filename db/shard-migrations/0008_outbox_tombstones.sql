-- Up Migration
-- Stage 9 (S9-F7): Kafka tombstones through the outbox. alerts.changed is compacted with key tenant|rule_id; a deleted
-- rule is a record with a NULL value under its key (admin-api's delete transaction, and the rule engine after the
-- rule's last transition), so compaction removes the rule from the topic. The relay already passes the payload as
-- the Kafka value, so a NULL payload is published as a tombstone. Every other outbox writer keeps sending a payload.
ALTER TABLE outbox ALTER COLUMN payload DROP NOT NULL;

-- Down Migration
DELETE FROM outbox WHERE payload IS NULL AND published_at IS NOT NULL;
ALTER TABLE outbox ALTER COLUMN payload SET NOT NULL;

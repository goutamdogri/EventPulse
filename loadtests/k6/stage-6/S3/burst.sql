-- S3 write burst: one transaction inserts 50 rows of about 1 KB into s3_burst (a primary key and a second index), so
-- the primary produces a lot of WAL per transaction (heap + 2 index entries + commit). pgbench runs it on every client
-- in a closed loop. The replica has to replay all of it with ONE process (the startup process), while the primary
-- writes it with many backends at once: that difference is what can make the replica fall behind.
INSERT INTO s3_burst (grp, payload)
SELECT (random() * 1000)::int, repeat(md5(random()::text), 32)
FROM generate_series(1, 50);

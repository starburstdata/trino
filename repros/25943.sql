-- #25943: INNER/RIGHT JOIN with IS NOT DISTINCT FROM returns no matches when that key is all-NULL on the build side
-- and the join has at least one other dynamic filter. Engine-level (memory connector reproduces too).
-- 1) Issue's Iceberg repro
CREATE SCHEMA IF NOT EXISTS iceberg.a3_s;
DROP TABLE IF EXISTS iceberg.a3_s.a3_df;
CREATE TABLE iceberg.a3_s.a3_df (occurred_at timestamp(6), account_id varchar, event_id varchar, label varchar)
WITH (partitioning = ARRAY['account_id', 'hour(occurred_at)'], sorted_by = ARRAY['occurred_at ASC NULLS FIRST', 'event_id ASC NULLS FIRST']);
INSERT INTO iceberg.a3_s.a3_df VALUES
  (TIMESTAMP '2026-11-30 10:00:00.000000', 'acc_1', '123456', null),
  (TIMESTAMP '2026-11-30 10:00:00.000000', 'acc_1', '123457', null);
-- expected 2 (NULL IS NOT DISTINCT FROM NULL is TRUE); observed 0
SELECT count(*) FROM iceberg.a3_s.a3_df a JOIN iceberg.a3_s.a3_df b
  ON a.account_id = b.account_id AND a.occurred_at = b.occurred_at AND a.event_id = b.event_id AND a.label IS NOT DISTINCT FROM b.label;
SET SESSION enable_dynamic_filtering = false;
-- observed 2
SELECT count(*) FROM iceberg.a3_s.a3_df a JOIN iceberg.a3_s.a3_df b
  ON a.account_id = b.account_id AND a.occurred_at = b.occurred_at AND a.event_id = b.event_id AND a.label IS NOT DISTINCT FROM b.label;
SET SESSION enable_dynamic_filtering = true;
-- 2) Minimal, memory connector. Expected 1, 1, 1; observed 1, 0, 0
CREATE TABLE memory.default.a3_plain (k1 int, k2 int, k3 int);
INSERT INTO memory.default.a3_plain VALUES (0, 0, NULL);
SELECT count(*) FROM memory.default.a3_plain t JOIN memory.default.a3_plain s ON s.k3 IS NOT DISTINCT FROM t.k3;
SELECT count(*) FROM memory.default.a3_plain t JOIN memory.default.a3_plain s ON s.k1 = t.k1 AND s.k3 IS NOT DISTINCT FROM t.k3;
SELECT count(*) FROM memory.default.a3_plain t JOIN memory.default.a3_plain s ON s.k1 IS NOT DISTINCT FROM t.k1 AND s.k2 IS NOT DISTINCT FROM t.k2 AND s.k3 IS NOT DISTINCT FROM t.k3;
-- 3) MERGE symptom: large target makes the planner flip to RightJoin with dynamic filters on the target scan.
--    Expected: 10000 rows, 1 row with k1 = 0, updated to v = 2. Observed: 10001 rows, 2 rows with k1 = 0 (duplicate inserted, original untouched).
CREATE TABLE iceberg.a3_s.a3_target AS SELECT x k1, CAST(NULL AS integer) k3, 1 v FROM UNNEST(sequence(0, 9999)) t(x);
CREATE TABLE iceberg.a3_s.a3_src (k1 int, k3 int, v int);
INSERT INTO iceberg.a3_s.a3_src VALUES (0, NULL, 2);
MERGE INTO iceberg.a3_s.a3_target t USING iceberg.a3_s.a3_src s
  ON t.k1 = s.k1 AND t.k3 IS NOT DISTINCT FROM s.k3
  WHEN MATCHED THEN UPDATE SET v = s.v
  WHEN NOT MATCHED THEN INSERT VALUES (s.k1, s.k3, s.v);
SELECT count(*) total_rows, count_if(k1 = 0) rows_with_k1_0, count_if(v = 2) v2_rows FROM iceberg.a3_s.a3_target;
-- cleanup
DROP TABLE iceberg.a3_s.a3_target;
DROP TABLE iceberg.a3_s.a3_src;
DROP TABLE memory.default.a3_plain;
DROP TABLE iceberg.a3_s.a3_df;
DROP SCHEMA iceberg.a3_s;

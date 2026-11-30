-- #32328 Hive V2 bucketing puts -0.0 and 0.0 in different buckets; Trino assumes equal keys share a bucket
CREATE SCHEMA hive.a5_s32328;
CREATE TABLE hive.a5_s32328.l WITH (format = 'ORC', bucketed_by = ARRAY['k'], bucket_count = 32, bucketing_version = 2) AS
SELECT * FROM (VALUES (1, DOUBLE '-0.0'), (2, DOUBLE '0.0')) t(id, k);
CREATE TABLE hive.a5_s32328.r WITH (format = 'ORC', bucketed_by = ARRAY['k'], bucket_count = 32, bucketing_version = 2) AS
SELECT * FROM (VALUES (11, DOUBLE '0.0'), (12, DOUBLE '-0.0')) t(id, k);
SELECT id, k, "$bucket" FROM hive.a5_s32328.l ORDER BY id;
-- (A) bucket pruning: SQL says -0.0 = 0.0, so each must return BOTH rows (ids 1 and 2)
SELECT id FROM hive.a5_s32328.l WHERE k = DOUBLE '0.0' ORDER BY id;
SELECT id FROM hive.a5_s32328.l WHERE k = DOUBLE '-0.0' ORDER BY id;
SELECT id FROM hive.a5_s32328.l WHERE k IN (DOUBLE '0.0', DOUBLE '7.0') ORDER BY id;
-- control: no pruning possible
SELECT id FROM hive.a5_s32328.l WHERE k + 0 = DOUBLE '0.0' ORDER BY id;
-- (B) the reported co-located join (needs >1 worker to show; single node returns 4 rows)
SET SESSION join_distribution_type = 'PARTITIONED';
SET SESSION enable_dynamic_filtering = false;
SET SESSION use_table_scan_node_partitioning = true;
SELECT l.id, r.id FROM hive.a5_s32328.l l JOIN hive.a5_s32328.r r ON l.k = r.k ORDER BY 1, 2;
SET SESSION use_table_scan_node_partitioning = false;
SELECT l.id, r.id FROM hive.a5_s32328.l l JOIN hive.a5_s32328.r r ON l.k = r.k ORDER BY 1, 2;
DROP TABLE hive.a5_s32328.l;
DROP TABLE hive.a5_s32328.r;
DROP SCHEMA hive.a5_s32328;

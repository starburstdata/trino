-- #20830: duplicate GROUP BY keys from STREAMING aggregation when spill_enabled=true
-- Setup: bucketed (colocated) but NOT sorted tables, rows inserted in scrambled key order
CREATE SCHEMA IF NOT EXISTS hive.a3_s;
DROP TABLE IF EXISTS hive.a3_s.a3_orders;
DROP TABLE IF EXISTS hive.a3_s.a3_lineitem;
CREATE TABLE hive.a3_s.a3_orders WITH (bucketed_by = ARRAY['orderkey'], bucket_count = 4) AS
  SELECT orderkey, CASE orderkey % 3 WHEN 0 THEN 'F' WHEN 1 THEN 'O' ELSE 'P' END orderstatus
  FROM UNNEST(sequence(1, 1000)) t(orderkey);
CREATE TABLE hive.a3_s.a3_lineitem WITH (bucketed_by = ARRAY['orderkey'], bucket_count = 4) AS
  SELECT (i * 7919) % 1000 + 1 orderkey, i linenumber
  FROM UNNEST(sequence(1, 5000)) t(i);
SET SESSION spill_enabled = true;
SET SESSION join_distribution_type = 'PARTITIONED';
EXPLAIN
SELECT max(L.linenumber) m, L.orderkey, O.orderstatus FROM hive.a3_s.a3_lineitem L, hive.a3_s.a3_orders O
WHERE L.orderkey = O.orderkey
  AND O.orderstatus = coalesce(
      (SELECT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus AND O1.orderkey = 1),
      (SELECT DISTINCT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus))
GROUP BY L.orderkey, O.orderstatus;
-- expected: output_rows = distinct_keys = 1000
SELECT count(*) output_rows, count(DISTINCT orderkey) distinct_keys FROM (
SELECT max(L.linenumber) m, L.orderkey, O.orderstatus FROM hive.a3_s.a3_lineitem L, hive.a3_s.a3_orders O
WHERE L.orderkey = O.orderkey
  AND O.orderstatus = coalesce(
      (SELECT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus AND O1.orderkey = 1),
      (SELECT DISTINCT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus))
GROUP BY L.orderkey, O.orderstatus);
SET SESSION spill_enabled = false;
SELECT count(*) output_rows, count(DISTINCT orderkey) distinct_keys FROM (
SELECT max(L.linenumber) m, L.orderkey, O.orderstatus FROM hive.a3_s.a3_lineitem L, hive.a3_s.a3_orders O
WHERE L.orderkey = O.orderkey
  AND O.orderstatus = coalesce(
      (SELECT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus AND O1.orderkey = 1),
      (SELECT DISTINCT orderstatus FROM hive.a3_s.a3_orders O1 WHERE O1.orderkey = O.orderkey AND O1.orderstatus = O.orderstatus))
GROUP BY L.orderkey, O.orderstatus);
-- cleanup
DROP TABLE hive.a3_s.a3_orders;
DROP TABLE hive.a3_s.a3_lineitem;
DROP SCHEMA hive.a3_s;

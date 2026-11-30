-- #26257: IS NOT DISTINCT FROM join on multiple keys with an all-NULL build key returns no rows
CREATE SCHEMA IF NOT EXISTS iceberg.a1_s WITH (location = 'local:///data/a1_s');
CREATE TABLE iceberg.a1_s.a1_stage1 (k1 int, k2 int, k3 int, a1 int, a2 int, a3 int);
CREATE TABLE iceberg.a1_s.a1_merge1 (k1 int, k2 int, k3 int, a1 int, a2 int, a3 int);
INSERT INTO iceberg.a1_s.a1_stage1 VALUES (0, 0, NULL, 9, 9, 9);
INSERT INTO iceberg.a1_s.a1_merge1 VALUES (0, 0, NULL, 9, 9, 9);

-- expected 1, issue reports 0
SELECT count(*) AS indf_3keys
FROM iceberg.a1_s.a1_stage1 t
JOIN iceberg.a1_s.a1_merge1 s
  ON s.k1 IS NOT DISTINCT FROM t.k1
 AND s.k2 IS NOT DISTINCT FROM t.k2
 AND s.k3 IS NOT DISTINCT FROM t.k3;

-- equivalent explicit form, expected 1
SELECT count(*) AS explicit_3keys
FROM iceberg.a1_s.a1_stage1 t
JOIN iceberg.a1_s.a1_merge1 s
  ON ((s.k1 = t.k1) OR (s.k1 IS NULL AND t.k1 IS NULL))
 AND ((s.k2 = t.k2) OR (s.k2 IS NULL AND t.k2 IS NULL))
 AND ((s.k3 = t.k3) OR (s.k3 IS NULL AND t.k3 IS NULL));

-- control: same query with dynamic filtering disabled, expected 1
SET SESSION enable_dynamic_filtering = false;
SELECT count(*) AS indf_3keys_no_df
FROM iceberg.a1_s.a1_stage1 t
JOIN iceberg.a1_s.a1_merge1 s
  ON s.k1 IS NOT DISTINCT FROM t.k1
 AND s.k2 IS NOT DISTINCT FROM t.k2
 AND s.k3 IS NOT DISTINCT FROM t.k3;
RESET SESSION enable_dynamic_filtering;

DROP TABLE iceberg.a1_s.a1_stage1;
DROP TABLE iceberg.a1_s.a1_merge1;
DROP SCHEMA iceberg.a1_s;

-- Variant: memory connector, one '=' key plus one IS NOT DISTINCT FROM key on an all-NULL column (expected 1)
CREATE SCHEMA IF NOT EXISTS memory.a1_s;
CREATE TABLE memory.a1_s.a1_l (k1 int, k3 int);
CREATE TABLE memory.a1_s.a1_r (k1 int, k3 int);
INSERT INTO memory.a1_s.a1_l VALUES (0, NULL);
INSERT INTO memory.a1_s.a1_r VALUES (0, NULL);
SELECT count(*) AS mixed_eq_indf FROM memory.a1_s.a1_l t JOIN memory.a1_s.a1_r s ON s.k1 = t.k1 AND s.k3 IS NOT DISTINCT FROM t.k3;
SELECT count(*) AS indf_only_k3 FROM memory.a1_s.a1_l t JOIN memory.a1_s.a1_r s ON s.k3 IS NOT DISTINCT FROM t.k3;
DROP TABLE memory.a1_s.a1_l;
DROP TABLE memory.a1_s.a1_r;
DROP SCHEMA memory.a1_s;

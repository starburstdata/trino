-- #8893: REAL predicates against file statistics where raw-int-bit order differs from float order.
-- floatToRawIntBits(-1E-10f) < floatToRawIntBits(-1E20f) although -1E-10 > -1E20.
CREATE SCHEMA IF NOT EXISTS hive.a4_s8893;
CREATE TABLE hive.a4_s8893.p (x real) WITH (format = 'PARQUET');
INSERT INTO hive.a4_s8893.p VALUES REAL '-1E20', REAL '-1E-10';
CREATE TABLE hive.a4_s8893.o (x real) WITH (format = 'ORC');
INSERT INTO hive.a4_s8893.o VALUES REAL '-1E20', REAL '-1E-10';
CREATE SCHEMA IF NOT EXISTS iceberg.a4_s8893;
CREATE TABLE iceberg.a4_s8893.p (x real) WITH (format = 'PARQUET');
INSERT INTO iceberg.a4_s8893.p VALUES REAL '-1E20', REAL '-1E-10';
CREATE TABLE iceberg.a4_s8893.o (x real) WITH (format = 'ORC');
INSERT INTO iceberg.a4_s8893.o VALUES REAL '-1E20', REAL '-1E-10';
CREATE SCHEMA IF NOT EXISTS delta.a4_s8893;
-- Delta INSERT is refused on the local filesystem; CTAS is allowed.
CREATE TABLE delta.a4_s8893.d AS SELECT * FROM (VALUES REAL '-1E20', REAL '-1E-10') v(x);
-- Each query expects exactly: gt=1 (-1E-10), lt=1 (-1E20), eq_small=1, between=1, in_list=2
SELECT 'hive_parquet' AS t,
  (SELECT count(*) FROM hive.a4_s8893.p WHERE x > REAL '-1E-5') AS gt,
  (SELECT count(*) FROM hive.a4_s8893.p WHERE x < REAL '-1E10') AS lt,
  (SELECT count(*) FROM hive.a4_s8893.p WHERE x = REAL '-1E-10') AS eq_small,
  (SELECT count(*) FROM hive.a4_s8893.p WHERE x BETWEEN REAL '-1E-9' AND REAL '-1E-11') AS btw,
  (SELECT count(*) FROM hive.a4_s8893.p WHERE x IN (REAL '-1E20', REAL '-1E-10')) AS in_list
UNION ALL SELECT 'hive_orc',
  (SELECT count(*) FROM hive.a4_s8893.o WHERE x > REAL '-1E-5'),
  (SELECT count(*) FROM hive.a4_s8893.o WHERE x < REAL '-1E10'),
  (SELECT count(*) FROM hive.a4_s8893.o WHERE x = REAL '-1E-10'),
  (SELECT count(*) FROM hive.a4_s8893.o WHERE x BETWEEN REAL '-1E-9' AND REAL '-1E-11'),
  (SELECT count(*) FROM hive.a4_s8893.o WHERE x IN (REAL '-1E20', REAL '-1E-10'))
UNION ALL SELECT 'iceberg_parquet',
  (SELECT count(*) FROM iceberg.a4_s8893.p WHERE x > REAL '-1E-5'),
  (SELECT count(*) FROM iceberg.a4_s8893.p WHERE x < REAL '-1E10'),
  (SELECT count(*) FROM iceberg.a4_s8893.p WHERE x = REAL '-1E-10'),
  (SELECT count(*) FROM iceberg.a4_s8893.p WHERE x BETWEEN REAL '-1E-9' AND REAL '-1E-11'),
  (SELECT count(*) FROM iceberg.a4_s8893.p WHERE x IN (REAL '-1E20', REAL '-1E-10'))
UNION ALL SELECT 'iceberg_orc',
  (SELECT count(*) FROM iceberg.a4_s8893.o WHERE x > REAL '-1E-5'),
  (SELECT count(*) FROM iceberg.a4_s8893.o WHERE x < REAL '-1E10'),
  (SELECT count(*) FROM iceberg.a4_s8893.o WHERE x = REAL '-1E-10'),
  (SELECT count(*) FROM iceberg.a4_s8893.o WHERE x BETWEEN REAL '-1E-9' AND REAL '-1E-11'),
  (SELECT count(*) FROM iceberg.a4_s8893.o WHERE x IN (REAL '-1E20', REAL '-1E-10'))
UNION ALL SELECT 'delta',
  (SELECT count(*) FROM delta.a4_s8893.d WHERE x > REAL '-1E-5'),
  (SELECT count(*) FROM delta.a4_s8893.d WHERE x < REAL '-1E10'),
  (SELECT count(*) FROM delta.a4_s8893.d WHERE x = REAL '-1E-10'),
  (SELECT count(*) FROM delta.a4_s8893.d WHERE x BETWEEN REAL '-1E-9' AND REAL '-1E-11'),
  (SELECT count(*) FROM delta.a4_s8893.d WHERE x IN (REAL '-1E20', REAL '-1E-10'))
UNION ALL SELECT 'memory_ctrl',
  (SELECT count(*) FROM (VALUES REAL '-1E20', REAL '-1E-10') v(x) WHERE x > REAL '-1E-5'),
  NULL, NULL, NULL, NULL;
-- Stats as reported by the connectors (min/max must be -1E20 / -1E-10)
SHOW STATS FOR iceberg.a4_s8893.p;
SHOW STATS FOR delta.a4_s8893.d;
SHOW STATS FOR hive.a4_s8893.o;
DROP TABLE hive.a4_s8893.p; DROP TABLE hive.a4_s8893.o; DROP SCHEMA hive.a4_s8893;
DROP TABLE iceberg.a4_s8893.p; DROP TABLE iceberg.a4_s8893.o; DROP SCHEMA iceberg.a4_s8893;
DROP TABLE delta.a4_s8893.d; DROP SCHEMA delta.a4_s8893;

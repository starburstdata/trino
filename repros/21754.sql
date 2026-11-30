-- #21754 Parquet float filters: rows lost when page indexes eliminate a row group (fixed in 436 by #20267)
-- Files: run 21754.sh (generates them with a5_21754_gen.py into /tmp/trino-repro/data/a5_p21754)
CREATE SCHEMA hive.a5_s21754;
CREATE TABLE hive.a5_s21754.f (xmin real, ymin real) WITH (format = 'PARQUET', external_location = 'local:///data/a5_p21754/flat');
CREATE TABLE hive.a5_s21754.i (xmin bigint, ymin bigint) WITH (format = 'PARQUET', external_location = 'local:///data/a5_p21754/ints');
CREATE TABLE hive.a5_s21754.t (id bigint, bbox ROW(xmin real, ymin real)) WITH (format = 'PARQUET', external_location = 'local:///data/a5_p21754/t');
-- expected 1048576, 1048576, 1000 (Trino 435 returns 0, 0, 0; correct with parquet_use_column_index = false)
SELECT count(*) FROM hive.a5_s21754.f WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM hive.a5_s21754.i WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM hive.a5_s21754.t WHERE bbox.xmin < 100 AND bbox.ymin < 100;
SET SESSION hive.parquet_use_column_index = false;
SELECT count(*) FROM hive.a5_s21754.f WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM hive.a5_s21754.i WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM hive.a5_s21754.t WHERE bbox.xmin < 100 AND bbox.ymin < 100;
DROP TABLE hive.a5_s21754.f;
DROP TABLE hive.a5_s21754.i;
DROP TABLE hive.a5_s21754.t;
DROP SCHEMA hive.a5_s21754;

-- Same files, run on a Trino 435 container (a5-trino435) with catalog a5hive (hive, file metastore)
CREATE SCHEMA a5hive.a5_s21754;
CREATE TABLE a5hive.a5_s21754.f (xmin real, ymin real) WITH (format = 'PARQUET', external_location = 'file:///data/a5_p21754/flat');
CREATE TABLE a5hive.a5_s21754.i (xmin bigint, ymin bigint) WITH (format = 'PARQUET', external_location = 'file:///data/a5_p21754/ints');
CREATE TABLE a5hive.a5_s21754.t (id bigint, bbox ROW(xmin real, ymin real)) WITH (format = 'PARQUET', external_location = 'file:///data/a5_p21754/t');
-- expected 1048576, 1048576, 1000
SELECT count(*) FROM a5hive.a5_s21754.f WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM a5hive.a5_s21754.i WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM a5hive.a5_s21754.t WHERE bbox.xmin < 100 AND bbox.ymin < 100;
SET SESSION a5hive.parquet_use_column_index = false;
SELECT count(*) FROM a5hive.a5_s21754.f WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM a5hive.a5_s21754.i WHERE xmin < 1000 AND ymin < 1000;
SELECT count(*) FROM a5hive.a5_s21754.t WHERE bbox.xmin < 100 AND bbox.ymin < 100;

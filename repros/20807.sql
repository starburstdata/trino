-- #20807: DROP COLUMN on Hive tables whose format maps columns by position silently shifts data.
-- Expected after dropping b from (a=1, b=2, c=3): a=1, c=3 (or the DROP should be rejected).
CREATE SCHEMA hive.a6_s20807;
CREATE TABLE hive.a6_s20807.t_orc (a int, b int, c int) WITH (format = 'ORC');
CREATE TABLE hive.a6_s20807.t_parquet (a int, b int, c int) WITH (format = 'PARQUET');
CREATE TABLE hive.a6_s20807.t_avro (a int, b int, c int) WITH (format = 'AVRO');
CREATE TABLE hive.a6_s20807.t_rcbinary (a int, b int, c int) WITH (format = 'RCBINARY');
CREATE TABLE hive.a6_s20807.t_rctext (a int, b int, c int) WITH (format = 'RCTEXT');
CREATE TABLE hive.a6_s20807.t_sequencefile (a int, b int, c int) WITH (format = 'SEQUENCEFILE');
CREATE TABLE hive.a6_s20807.t_textfile (a int, b int, c int) WITH (format = 'TEXTFILE');
CREATE TABLE hive.a6_s20807.t_json (a int, b int, c int) WITH (format = 'JSON');
CREATE TABLE hive.a6_s20807.t_openx (a int, b int, c int) WITH (format = 'OPENX_JSON');
CREATE TABLE hive.a6_s20807.t_csv (a varchar, b varchar, c varchar) WITH (format = 'CSV');
INSERT INTO hive.a6_s20807.t_orc VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_parquet VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_avro VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_rcbinary VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_rctext VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_sequencefile VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_textfile VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_json VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_openx VALUES (1, 2, 3);
INSERT INTO hive.a6_s20807.t_csv VALUES ('1', '2', '3');
ALTER TABLE hive.a6_s20807.t_orc DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_parquet DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_avro DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_rcbinary DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_rctext DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_sequencefile DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_textfile DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_json DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_openx DROP COLUMN b;
ALTER TABLE hive.a6_s20807.t_csv DROP COLUMN b;
SELECT 'orc' fmt, CAST(a AS varchar) a, CAST(c AS varchar) c FROM hive.a6_s20807.t_orc
UNION ALL SELECT 'parquet', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_parquet
UNION ALL SELECT 'avro', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_avro
UNION ALL SELECT 'rcbinary', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_rcbinary
UNION ALL SELECT 'rctext', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_rctext
UNION ALL SELECT 'sequencefile', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_sequencefile
UNION ALL SELECT 'textfile', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_textfile
UNION ALL SELECT 'json', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_json
UNION ALL SELECT 'openx_json', CAST(a AS varchar), CAST(c AS varchar) FROM hive.a6_s20807.t_openx
UNION ALL SELECT 'csv', a, c FROM hive.a6_s20807.t_csv
ORDER BY 1;
-- ORC with name-based mapping (non-default) is correct:
SET SESSION hive.orc_use_column_names = true;
SELECT 'orc(use_column_names)' fmt, a, c FROM hive.a6_s20807.t_orc;
RESET SESSION hive.orc_use_column_names;
DROP TABLE hive.a6_s20807.t_orc;
DROP TABLE hive.a6_s20807.t_parquet;
DROP TABLE hive.a6_s20807.t_avro;
DROP TABLE hive.a6_s20807.t_rcbinary;
DROP TABLE hive.a6_s20807.t_rctext;
DROP TABLE hive.a6_s20807.t_sequencefile;
DROP TABLE hive.a6_s20807.t_textfile;
DROP TABLE hive.a6_s20807.t_json;
DROP TABLE hive.a6_s20807.t_openx;
DROP TABLE hive.a6_s20807.t_csv;
-- Partitioned ORC: old partition keeps schema (a,b,c) in its metadata but is still read positionally
CREATE TABLE hive.a6_s20807.t_orc_part (a int, b int, c int, p int) WITH (format = 'ORC', partitioned_by = ARRAY['p']);
INSERT INTO hive.a6_s20807.t_orc_part VALUES (1, 2, 3, 0);
ALTER TABLE hive.a6_s20807.t_orc_part DROP COLUMN b;
INSERT INTO hive.a6_s20807.t_orc_part VALUES (10, 30, 1);
SELECT * FROM hive.a6_s20807.t_orc_part ORDER BY p;
DROP TABLE hive.a6_s20807.t_orc_part;
DROP SCHEMA hive.a6_s20807;
-- Reference (needs a6_hive_setup.sh start apache/hive:3.1.3, run manually):
--   Trino: CREATE TABLE a6_hmsh.s.t_orc (a int, b int, c int) WITH (format='ORC'); INSERT (1,2,3); ALTER TABLE ... DROP COLUMN b
--   Hive 3.1.3: select a, c from s.t_orc  -> 1, 3   (Trino: 1, 2)
--   Hive 3.1.3: alter table h_orc replace columns (a int, c int) -> "Replacing columns cannot drop columns ... SerDe may be incompatible"


-- #32158 Iceberg: ADD COLUMN on nested field silently ignores DEFAULT
CREATE SCHEMA IF NOT EXISTS iceberg.a5_s32158;
CREATE TABLE iceberg.a5_s32158.t (id INT, info ROW(name VARCHAR, age INT)) WITH (format_version = 3);
INSERT INTO iceberg.a5_s32158.t VALUES (1, ROW('Alice', 30));
ALTER TABLE iceberg.a5_s32158.t ADD COLUMN info.active BOOLEAN DEFAULT true;
ALTER TABLE iceberg.a5_s32158.t ADD COLUMN active_top BOOLEAN DEFAULT true;
-- expected per Iceberg v3 initial-default: 1 | true | true
SELECT id, info.active AS nested_active, active_top FROM iceberg.a5_s32158.t;
SHOW CREATE TABLE iceberg.a5_s32158.t;
-- new row written after ADD COLUMN without specifying the nested field: write-default should apply too
INSERT INTO iceberg.a5_s32158.t (id, info) VALUES (2, CAST(ROW('Bob', 40, NULL) AS ROW(name VARCHAR, age INT, active BOOLEAN)));
INSERT INTO iceberg.a5_s32158.t (id) VALUES (3);
SELECT id, info, active_top FROM iceberg.a5_s32158.t ORDER BY id;
DROP TABLE iceberg.a5_s32158.t;
DROP SCHEMA iceberg.a5_s32158;

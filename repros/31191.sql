-- #31191: cast properties derived from canCoerce for container types
-- 1. array(bigint) -> array(double): equality drops rows (2^53+1 casts to 2^53)
SELECT 'r1_array_bigint_double' AS t, count(*) AS cnt FROM (VALUES ARRAY[BIGINT '9007199254740993']) t(a)
WHERE CAST(a AS array(double)) = ARRAY[DOUBLE '9007199254740992'];
SELECT 'r1_control' AS t, count(*) AS cnt FROM (VALUES ARRAY[BIGINT '9007199254740993']) t(a)
WHERE transform(a, x -> CAST(x AS double)) = ARRAY[DOUBLE '9007199254740992'];
-- 1b. row(bigint) -> row(double)
SELECT 'r1b_row' AS t, count(*) AS cnt FROM (VALUES (1, CAST(ROW(BIGINT '9007199254740993') AS row(x bigint)))) t(id, r)
WHERE CAST(r AS row(x double)) = CAST(ROW(DOUBLE '9007199254740992') AS row(x double));
SELECT 'r1b_control' AS t, count(*) AS cnt FROM (VALUES (1, CAST(ROW(BIGINT '9007199254740993') AS row(x bigint)))) t(id, r)
WHERE CAST(r.x AS double) = DOUBLE '9007199254740992';
-- 2. array(char) -> array(varchar): ordering flips. 'a\0' as char(3) vs 'a'
SELECT 'r2_array_char_varchar' AS t, count(*) AS cnt FROM (VALUES ARRAY[CAST('a' || chr(0) AS char(3))]) t(a)
WHERE CAST(a AS array(varchar(3))) < ARRAY[CAST('a' AS varchar(3))];
SELECT 'r2_control' AS t, count(*) AS cnt FROM (VALUES ARRAY[CAST('a' || chr(0) AS char(3))]) t(a)
WHERE transform(a, x -> CAST(x AS varchar(3))) < ARRAY[CAST('a' AS varchar(3))];
-- 3. map(varchar, bigint) -> map(varchar, double)
SELECT 'r3_map' AS t, count(*) AS cnt FROM (VALUES MAP(ARRAY['k'], ARRAY[BIGINT '9007199254740993'])) t(m)
WHERE CAST(m AS map(varchar(1), double)) = MAP(ARRAY['k'], ARRAY[DOUBLE '9007199254740992']);
SELECT 'r3_control' AS t, count(*) AS cnt FROM (VALUES MAP(ARRAY['k'], ARRAY[BIGINT '9007199254740993'])) t(m)
WHERE transform_values(m, (k, v) -> CAST(v AS double)) = MAP(ARRAY['k'], ARRAY[DOUBLE '9007199254740992']);
-- 4. PlanNodeDecorrelator: isInjectiveCoercion(array(bigint), array(double)) is true, so a correlated
--    LIMIT 1 subquery is rewritten to an aggregation grouped by u.c and returns 2 rows for 1 outer row.
CREATE SCHEMA IF NOT EXISTS memory.a4_s31191;
CREATE TABLE memory.a4_s31191.u (id integer, c array(bigint));
INSERT INTO memory.a4_s31191.u VALUES (1, ARRAY[BIGINT '9007199254740992']), (2, ARRAY[BIGINT '9007199254740993']);
CREATE TABLE memory.a4_s31191.t AS SELECT ARRAY[DOUBLE '9007199254740992'] AS k;
-- 4a. projection: eq_rule must equal eq_ctrl (both casts produce [9.007199254740992E15])
SELECT id, CAST(c AS array(double)) AS casted,
  CAST(c AS array(double)) = ARRAY[DOUBLE '9007199254740992'] AS eq_rule,
  transform(c, x -> CAST(x AS double)) = ARRAY[DOUBLE '9007199254740992'] AS eq_ctrl
FROM memory.a4_s31191.u ORDER BY id;
-- 4b. expected 1 row; observed 2 rows
SELECT t.k, (SELECT u.c FROM memory.a4_s31191.u u WHERE CAST(u.c AS array(double)) = t.k LIMIT 1) AS sub
FROM memory.a4_s31191.t t;
DROP TABLE memory.a4_s31191.u;
DROP TABLE memory.a4_s31191.t;
DROP SCHEMA memory.a4_s31191;

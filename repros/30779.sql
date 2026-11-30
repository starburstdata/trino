-- #30779: UnwrapCastInComparison (and decorrelation) under LEGACY char/varchar coercion
-- Run on Trino 484. LEGACY is enabled with the hidden session property legacy_varchar_to_char_coercion
-- (same as config deprecated.legacy-varchar-to-char-coercion=true).
CREATE SCHEMA IF NOT EXISTS memory.a4_s30779;
CREATE TABLE memory.a4_s30779.va (id integer, a array(varchar(3)), v varchar(3), c char(3));
INSERT INTO memory.a4_s30779.va VALUES
  (1, ARRAY['a'],  'a',  CAST('a' AS char(3))),
  (2, ARRAY['a '], 'a ', CAST('a' AS char(3))),
  (3, ARRAY['b'],  'b',  CAST('b' AS char(3)));
CREATE TABLE memory.a4_s30779.ck (k char(3));
INSERT INTO memory.a4_s30779.ck VALUES CAST('a' AS char(3));
SET SESSION legacy_varchar_to_char_coercion = true;
-- Top-level char/varchar unwraps: correct under LEGACY (control = non-constant right side via cross join)
SELECT id,
  CAST(c AS varchar(3)) = 'a'   AS c2v_a,      -- LEGACY cast pads: 'a  ' = 'a' -> false
  CAST(c AS varchar(3)) = 'a  ' AS c2v_a_pad,  -- true for ids 1,2
  v = CAST('a' AS char(3))      AS v2c         -- LEGACY: CAST(v AS char(3)) = 'a' -> true for ids 1,2
FROM memory.a4_s30779.va ORDER BY id;
-- BUG 1: nested varchar->char unwrap. Constant right side lets UnwrapCastInComparison fire.
-- Expected (per CAST(a AS array(char(3))) shown in column a_as_char): true, true, false. Observed: false, false, false.
SELECT id, a = ARRAY[CAST('a' AS char(3))] AS arr_eq_rule, CAST(a AS array(char(3))) AS a_as_char
FROM memory.a4_s30779.va ORDER BY id;
SELECT id, va.a = ARRAY[ck.k] AS arr_eq_control FROM memory.a4_s30779.va va CROSS JOIN memory.a4_s30779.ck ck ORDER BY id;
EXPLAIN SELECT id FROM memory.a4_s30779.va WHERE a = ARRAY[CAST('a' AS char(3))];
-- BUG 2: decorrelation treats LEGACY CAST(varchar AS char) as injective (TypeCoercion.isInjectiveCoercion).
-- Expected: 1 row (scalar subquery with LIMIT 1 per outer row). Observed: 2 rows.
SELECT ck.k, (SELECT va.v FROM memory.a4_s30779.va va WHERE va.v = ck.k LIMIT 1) AS sub FROM memory.a4_s30779.ck ck;
RESET SESSION legacy_varchar_to_char_coercion;
-- Same LIMIT 1 query in default (SQL standard) mode: 1 row
SELECT ck.k, (SELECT va.v FROM memory.a4_s30779.va va WHERE va.v = ck.k LIMIT 1) AS sub FROM memory.a4_s30779.ck ck;
DROP TABLE memory.a4_s30779.va;
DROP TABLE memory.a4_s30779.ck;
DROP SCHEMA memory.a4_s30779;

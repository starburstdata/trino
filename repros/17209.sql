-- #17209 Correlated IN-subquery (TransformCorrelatedInPredicateToJoin) returns FALSE instead of NULL
-- for structural indeterminate values.
-- Reference: ARRAY[null] = ARRAY[null] is NULL; the single correlated row matches b = 2, so IN must be NULL.
SELECT a IN (SELECT ARRAY[null] WHERE b = 2) AS original FROM (SELECT ARRAY[null], 2) t(a, b);  -- observed false
-- ROW form. PostgreSQL 12: NULL. Observed false.
SELECT ROW(a, c) IN (SELECT 1, CAST(NULL AS integer) WHERE b = 2) AS row_form FROM (SELECT 1, 2, CAST(NULL AS integer)) t(a, b, c);

CREATE SCHEMA IF NOT EXISTS memory.a2_s17209;
CREATE TABLE memory.a2_s17209.a2_probe AS SELECT * FROM (VALUES (1, ARRAY[CAST(NULL AS integer)], ARRAY[1, 2], ROW(1, 2)), (2, ARRAY[5], ARRAY[3, 4], ROW(3, 4))) t(id, a_null, a12, r12);
CREATE TABLE memory.a2_s17209.a2_build AS SELECT * FROM (VALUES (ARRAY[CAST(NULL AS integer)], ARRAY[1, CAST(NULL AS integer)], 1, CAST(NULL AS integer))) t(b_null, b1n, x, y);
-- Only id=1 has a correlated build row, and each comparison with it is NULL.
-- Observed: id=1 false, false, false. Expected: id=1 NULL, NULL, NULL; id=2 false, false, false.
SELECT p.id,
       p.a_null IN (SELECT b.b_null FROM memory.a2_s17209.a2_build b WHERE b.x = p.id) AS identical_indeterminate,
       p.a12 IN (SELECT b.b1n FROM memory.a2_s17209.a2_build b WHERE b.x = p.id) AS array_null_elem,
       p.r12 IN (SELECT b.x, b.y FROM memory.a2_s17209.a2_build b WHERE b.x = p.id) AS row_null_field
FROM memory.a2_s17209.a2_probe p ORDER BY id;
-- Filtering impact: observed 2, expected 1.
SELECT count(*) AS where_not_in FROM memory.a2_s17209.a2_probe p WHERE p.a12 NOT IN (SELECT b.b1n FROM memory.a2_s17209.a2_build b WHERE b.x = p.id);

DROP TABLE memory.a2_s17209.a2_probe;
DROP TABLE memory.a2_s17209.a2_build;
DROP SCHEMA memory.a2_s17209;

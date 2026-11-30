-- #11193 IN with value list: indeterminate probe (ARRAY/ROW containing NULL) vs determinate constants.
-- Expected per SQL: x IN (a, b) == (x = a OR x = b), evaluated with three-valued logic.
-- Note: the optimizer (NormalizeOrExpressionRewriter) rewrites "x = a OR x = b" into "x IN (a, b)",
-- so the OR spelling is affected too. The individual equalities (e_*) are the reference.
-- Setup
CREATE SCHEMA IF NOT EXISTS memory.a2_s11193;
CREATE TABLE memory.a2_s11193.a2_x AS SELECT * FROM (VALUES 1, 100) t(x);

-- 1) Original report: >= 8 constants (SET_CONTAINS path). Observed: only NULL. Expected: NULL and false (false for orderkey > 7).
SELECT DISTINCT ARRAY[orderkey, NULL] IN (ARRAY[0,0],ARRAY[1,1],ARRAY[2,2],ARRAY[3,3],ARRAY[4,4],ARRAY[5,5],ARRAY[6,6],ARRAY[7,7]) AS observed FROM tpch.tiny.orders;

-- 2) Small list (HASH_SWITCH path).
--    Reference: x=1 -> e00 false, e11 NULL => NULL; x=100 -> false, false => false.
--    Observed: in_list NULL, NULL; or_form NULL, NULL (rewritten to IN); in_list_row NULL, NULL.
SELECT x,
       ARRAY[x, NULL] = ARRAY[0,0] AS e00,
       ARRAY[x, NULL] = ARRAY[1,1] AS e11,
       ARRAY[x, NULL] IN (ARRAY[0,0], ARRAY[1,1]) AS in_list,
       ARRAY[x, NULL] = ARRAY[0,0] OR ARRAY[x, NULL] = ARRAY[1,1] AS or_form,
       ROW(x, CAST(NULL AS integer)) IN (ROW(0,0), ROW(1,1)) AS in_list_row
FROM memory.a2_s11193.a2_x ORDER BY x;

-- 3) Filtering impact via NOT IN. Observed: 0, 0. Expected: 14999 each (only orderkey = 1 gives NULL).
--    PostgreSQL returns 14999 for the ROW form over generate_series(1, 15000).
SELECT count(*) AS not_in_array FROM tpch.tiny.orders WHERE NOT (ARRAY[orderkey, NULL] IN (ARRAY[0,0], ARRAY[1,1]));
SELECT count(*) AS not_in_row FROM tpch.tiny.orders WHERE ROW(orderkey, CAST(NULL AS bigint)) NOT IN (ROW(0,0), ROW(1,1));

-- 4) Opposite direction: with a non-constant item in the list, the hashed constants are never
--    compared with the indeterminate probe.
--    Reference: x=1 -> false, false => false; x=100 -> NULL, false => NULL.
--    Observed in_mixed: false, false.
SELECT x,
       ARRAY[x, NULL] = ARRAY[100,100] AS e100,
       ARRAY[x, NULL] = ARRAY[x+1,5] AS emix,
       ARRAY[x, NULL] IN (ARRAY[100,100], ARRAY[x+1,5]) AS in_mixed
FROM memory.a2_s11193.a2_x ORDER BY x;
-- Observed 2, expected 1 (x=100 must be filtered out because NOT NULL is NULL).
SELECT count(*) AS not_in_mixed FROM memory.a2_s11193.a2_x WHERE ARRAY[x, NULL] NOT IN (ARRAY[100,100], ARRAY[x+1,5]);

-- Cleanup
DROP TABLE memory.a2_s11193.a2_x;
DROP SCHEMA memory.a2_s11193;

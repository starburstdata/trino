-- #17213 umbrella: one query per listed sub-issue. Full repros in 11193.sql, 17208.sql, 17209.sql, 7798.sql, 7809.sql.
-- (1) #11193 value list, indeterminate probe vs constants. Observed NULL, expected false (ARRAY[100,NULL] = ARRAY[0,0] is false).
SELECT orderkey, ARRAY[orderkey, NULL] IN (ARRAY[0,0], ARRAY[1,1]) AS in_list, ARRAY[orderkey, NULL] = ARRAY[0,0] AS e00, ARRAY[orderkey, NULL] = ARRAY[1,1] AS e11 FROM tpch.tiny.orders WHERE orderkey = 2;
-- (3) #7798 SemiJoin, ROW. Observed false, expected NULL.
SELECT ROW(1, 2) IN (SELECT 1, null) AS q7798;
-- (4) #7809 SemiJoin, ARRAY. Observed false, expected NULL.
SELECT ARRAY[1, 2] IN (SELECT ARRAY[1, null]) AS q7809;
-- (5) #17208 SemiJoin, identical indeterminate values. Observed true, expected NULL.
SELECT ARRAY[null] IN (SELECT ARRAY[null]) AS q17208;
-- (6) #17209 correlated IN. Observed false, expected NULL.
SELECT a IN (SELECT ARRAY[null] WHERE b = 2) AS q17209 FROM (SELECT ARRAY[null], 2) t(a, b);
-- Claimed-correct path: filtering SemiJoin rewritten to inner join. Observed 0, expected 0.
SELECT count(*) AS filtering_ok FROM (VALUES ARRAY[CAST(NULL AS integer)]) t(a) WHERE a IN (SELECT ARRAY[CAST(NULL AS integer)]);
-- Last because the CLI stops at the first failure:
-- (2) #11194 (not labeled correctness) value list, hash collision -> query failure "result is null". Expected: query succeeds.
SELECT count(*) AS q11194 FROM tpch.tiny.orders WHERE ARRAY[NULL, orderkey] IN (ARRAY[0,0],ARRAY[0,1],ARRAY[0,2],ARRAY[0,3],ARRAY[0,4],ARRAY[0,5],ARRAY[0,6],ARRAY[0,7]);

-- #17208 Uncorrelated IN-subquery (SemiJoin) returns TRUE for identical indeterminate values.
-- Reference: ARRAY[null] = ARRAY[null] is NULL, so ARRAY[null] IN (SELECT ARRAY[null]) must be NULL.
SELECT ARRAY[null] = ARRAY[null] AS eq, ARRAY[null] IN (ARRAY[null]) AS in_list, ARRAY[null] IN (SELECT ARRAY[null]) AS in_subquery;  -- observed NULL, NULL, true
SELECT ROW(1, CAST(NULL AS integer)) = ROW(1, CAST(NULL AS integer)) AS row_eq,
       ROW(1, CAST(NULL AS integer)) IN (SELECT 1, CAST(NULL AS integer)) AS row_in_subquery;  -- observed NULL, true (PostgreSQL: NULL, NULL)
SELECT ARRAY[null] = ANY (SELECT ARRAY[null]) AS eq_any;  -- = ANY is planned as IN: observed true, expected NULL

-- Table-based (no constant folding), including the filtering impact.
CREATE SCHEMA IF NOT EXISTS memory.a2_s17208;
CREATE TABLE memory.a2_s17208.a2_probe AS SELECT * FROM (VALUES (1, ARRAY[CAST(NULL AS integer)]), (2, ARRAY[5])) t(id, a);
CREATE TABLE memory.a2_s17208.a2_build AS SELECT * FROM (VALUES ARRAY[CAST(NULL AS integer)]) t(b);
-- Reference eq: NULL, NULL. Observed in_subquery: true, false. Expected: NULL, NULL.
SELECT id, a = b AS eq, a IN (SELECT b FROM memory.a2_s17208.a2_build) AS in_subquery
FROM memory.a2_s17208.a2_probe CROSS JOIN memory.a2_s17208.a2_build ORDER BY id;
-- WHERE IN is rewritten to an inner join and is correct: observed 0, expected 0.
SELECT count(*) AS where_in FROM memory.a2_s17208.a2_probe WHERE a IN (SELECT b FROM memory.a2_s17208.a2_build);
-- WHERE NOT IN goes through SemiJoin: observed 1 (id=2), expected 0.
SELECT count(*) AS where_not_in FROM memory.a2_s17208.a2_probe WHERE a NOT IN (SELECT b FROM memory.a2_s17208.a2_build);

-- Cleanup
DROP TABLE memory.a2_s17208.a2_probe;
DROP TABLE memory.a2_s17208.a2_build;
DROP SCHEMA memory.a2_s17208;

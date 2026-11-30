-- #7809 Uncorrelated IN-subquery (SemiJoin) returns FALSE instead of NULL for ARRAY with null elements.
-- Reference: ARRAY[1, 2] = ARRAY[1, null] is NULL.
SELECT ARRAY[1, 2] = ARRAY[1, null] AS eq, ARRAY[1, 2] IN (ARRAY[1, null]) AS in_list, ARRAY[1, 2] IN (SELECT ARRAY[1, null]) AS in_subquery;  -- observed NULL, NULL, false

CREATE SCHEMA IF NOT EXISTS memory.a2_s7809;
CREATE TABLE memory.a2_s7809.a2_probe AS SELECT * FROM (VALUES (1, ARRAY[1, 2]), (2, ARRAY[3, 4])) t(id, a);
CREATE TABLE memory.a2_s7809.a2_build AS SELECT * FROM (VALUES ARRAY[1, CAST(NULL AS integer)]) t(b);
-- Reference eq: NULL, false. Observed in_subquery: false, false. Expected: NULL, false.
SELECT id, a = b AS eq, a IN (SELECT b FROM memory.a2_s7809.a2_build) AS in_subquery
FROM memory.a2_s7809.a2_probe CROSS JOIN memory.a2_s7809.a2_build ORDER BY id;
-- Filtering impact: observed 2, expected 1 (id=1 is NOT NULL = NULL and must be filtered out).
SELECT count(*) AS where_not_in FROM memory.a2_s7809.a2_probe WHERE a NOT IN (SELECT b FROM memory.a2_s7809.a2_build);

DROP TABLE memory.a2_s7809.a2_probe;
DROP TABLE memory.a2_s7809.a2_build;
DROP SCHEMA memory.a2_s7809;

-- #7798 Uncorrelated IN-subquery (SemiJoin) returns FALSE instead of NULL for ROW with null fields.
-- Reference: ROW(1, 2) = ROW(1, null) is NULL. PostgreSQL 12: ROW(1,2) IN (SELECT 1, NULL::int) -> NULL.
SELECT ROW(1, 2) = ROW(1, null) AS eq, ROW(1, 2) IN ((1, null)) AS in_list,
       ROW(1, 2) IN (SELECT 1, null) AS in_subquery, ROW(ROW(1, 2)) IN (SELECT ROW(1, null)) AS in_subquery_nested;  -- observed NULL, NULL, false, false

CREATE SCHEMA IF NOT EXISTS memory.a2_s7798;
CREATE TABLE memory.a2_s7798.a2_probe AS SELECT * FROM (VALUES (1, ROW(1, 2)), (2, ROW(3, 4))) t(id, r);
CREATE TABLE memory.a2_s7798.a2_build AS SELECT * FROM (VALUES (1, CAST(NULL AS integer))) t(x, y);
-- Reference eq: NULL, false. Observed in_subquery: false, false. Expected: NULL, false.
SELECT id, r = ROW(x, y) AS eq, r IN (SELECT x, y FROM memory.a2_s7798.a2_build) AS in_subquery
FROM memory.a2_s7798.a2_probe CROSS JOIN memory.a2_s7798.a2_build ORDER BY id;
-- Filtering impact: observed 2, expected 1.
SELECT count(*) AS where_not_in FROM memory.a2_s7798.a2_probe WHERE r NOT IN (SELECT x, y FROM memory.a2_s7798.a2_build);

DROP TABLE memory.a2_s7798.a2_probe;
DROP TABLE memory.a2_s7798.a2_build;
DROP SCHEMA memory.a2_s7798;

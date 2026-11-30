-- #32480: = ALL / <> ANY with ROW or ARRAY value containing NULL return definite result
-- ROW value
WITH
    t(x) AS (SELECT ROW(1, CAST(NULL AS integer)) UNION ALL SELECT ROW(1, 2) UNION ALL SELECT ROW(2, 2)),
    u(a, b) AS (VALUES (1, 2), (1, 3))
SELECT x,
       x = ALL (SELECT a, b FROM u) AS eq_all,
       x <> ANY (SELECT a, b FROM u) AS ne_any,
       (x = ROW(1, 2) AND x = ROW(1, 3)) AS eq_all_expanded,
       (x <> ROW(1, 2) OR x <> ROW(1, 3)) AS ne_any_expanded
FROM t
ORDER BY x;

-- ARRAY value
WITH
    t(x) AS (SELECT ARRAY[CAST(NULL AS integer)] UNION ALL SELECT ARRAY[1] UNION ALL SELECT ARRAY[2]),
    u(y) AS (SELECT ARRAY[2] UNION ALL SELECT ARRAY[3])
SELECT x,
       x = ALL (SELECT y FROM u) AS eq_all,
       x <> ANY (SELECT y FROM u) AS ne_any,
       (x = ARRAY[2] AND x = ARRAY[3]) AS eq_all_expanded,
       (x <> ARRAY[2] OR x <> ARRAY[3]) AS ne_any_expanded
FROM t
ORDER BY cardinality(x), x[1] NULLS FIRST;

-- Filter keeps (1, NULL)
WITH
    t(x) AS (SELECT ROW(1, CAST(NULL AS integer)) UNION ALL SELECT ROW(1, 2) UNION ALL SELECT ROW(2, 2)),
    u(a, b) AS (VALUES (1, 2), (1, 3))
SELECT x
FROM t
WHERE x <> ANY (SELECT a, b FROM u)
ORDER BY x;

-- Single distinct subquery value: already NULL (control)
SELECT ROW(1, CAST(NULL AS integer)) = ALL (SELECT 1, 2) AS single_distinct;
-- Three values: the middle one decides; ROW(2, NULL) vs (1,1),(2,3),(3,1): (2,NULL)=(1,1) is false -> expected false
SELECT ROW(2, CAST(NULL AS integer)) = ALL (SELECT * FROM (VALUES (1, 5), (2, 3))) AS lo_hi_only;

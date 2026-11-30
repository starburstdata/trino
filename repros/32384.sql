-- #32384: NULL = ALL (subquery with >= 2 distinct values) returns false; <> ANY returns true
SELECT x,
       x = ALL (SELECT y FROM (VALUES 2, 3) u(y)) AS eq_all,
       x <> ANY (SELECT y FROM (VALUES 2, 3) u(y)) AS ne_any,
       x <> SOME (SELECT y FROM (VALUES 2, 3) u(y)) AS ne_some,
       (x = 2 AND x = 3) AS eq_all_expanded,
       (x <> 2 OR x <> 3) AS ne_any_expanded,
       x = ALL (SELECT y FROM (VALUES 2, 2) u(y)) AS eq_all_single_distinct
FROM (VALUES CAST(NULL AS integer), 1, 2) t(x)
ORDER BY x NULLS FIRST;

SELECT x
FROM (VALUES CAST(NULL AS integer), 1, 2) t(x)
WHERE x <> ANY (SELECT y FROM (VALUES 2, 3) u(y))
ORDER BY x NULLS FIRST;

SELECT x
FROM (VALUES CAST(NULL AS integer), 1, 2) t(x)
WHERE NOT (x = ALL (SELECT y FROM (VALUES 2, 3) u(y)))
ORDER BY x NULLS FIRST;

-- uncorrelated scalar operand
SELECT CAST(NULL AS integer) = ALL (SELECT y FROM (VALUES 2, 3) u(y)) AS null_eq_all;

-- PostgreSQL reference for #32384 / #32480 / #24760 / #19444
\pset null NULL
SELECT x,
       x = ALL (SELECT y FROM (VALUES (2), (3)) u(y)) AS eq_all,
       x <> ANY (SELECT y FROM (VALUES (2), (3)) u(y)) AS ne_any
FROM (VALUES (CAST(NULL AS integer)), (1), (2)) t(x) ORDER BY x NULLS FIRST;
SELECT x FROM (VALUES (CAST(NULL AS integer)), (1), (2)) t(x) WHERE x <> ANY (SELECT y FROM (VALUES (2), (3)) u(y)) ORDER BY x NULLS FIRST;
-- row-valued quantified comparison (#32480)
SELECT (1, NULL::int) = ALL (SELECT a, b FROM (VALUES (1, 2), (1, 3)) u(a, b)) AS row_eq_all,
       (1, NULL::int) <> ANY (SELECT a, b FROM (VALUES (1, 2), (1, 3)) u(a, b)) AS row_ne_any,
       (1, NULL::int) = ALL (SELECT a, b FROM (VALUES (1, 2)) u(a, b)) AS row_eq_all_single;
-- row IN subquery (#24760 analogue; PG arrays treat NULL elements as equal, so use rows)
SELECT (1, NULL::int) IN (SELECT 1, NULL::int) AS row_in_subq,
       (1, NULL::int) IN ((1, NULL::int)) AS row_in_list,
       (1, NULL::int) = (1, NULL::int) AS row_eq,
       ARRAY[NULL::int] = ARRAY[NULL::int] AS arr_eq,
       ARRAY[NULL::int] IN (SELECT ARRAY[NULL::int]) AS arr_in_subq;
-- IS NULL on a row (#19444)
SELECT (NULL::int, NULL::int) IS NULL AS row_all_null_is_null,
       (1, NULL::int) IS NULL AS row_some_null_is_null,
       (1, NULL::int) IS NOT NULL AS row_some_null_is_not_null,
       (NULL::int, NULL::int) IS NOT NULL AS row_all_null_is_not_null;
-- IS NOT DISTINCT FROM join (#26257)
SELECT count(*) AS indf_3keys
FROM (VALUES (0, 0, NULL::int)) t(k1, k2, k3)
JOIN (VALUES (0, 0, NULL::int)) s(k1, k2, k3)
  ON s.k1 IS NOT DISTINCT FROM t.k1 AND s.k2 IS NOT DISTINCT FROM t.k2 AND s.k3 IS NOT DISTINCT FROM t.k3;

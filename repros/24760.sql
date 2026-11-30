-- #24760: ARRAY[NULL] IN (subquery) returns true; IN (list) and = return NULL
SELECT ARRAY[NULL] = ARRAY[NULL] AS eq,
       ARRAY[NULL] IN (ARRAY[NULL]) AS in_list,
       ARRAY[NULL] IN (SELECT ARRAY[NULL]) AS in_subquery,
       ARRAY[NULL] = ANY (SELECT ARRAY[NULL]) AS eq_any_subquery,
       ARRAY[NULL] <> ALL (SELECT ARRAY[NULL]) AS ne_all_subquery,
       ARRAY[NULL] NOT IN (SELECT ARRAY[NULL]) AS not_in_subquery;

-- ROW analogue (ROW IN is also covered by #7798)
SELECT ROW(1, NULL) = ROW(1, NULL) AS row_eq,
       ROW(1, NULL) IN (ROW(1, NULL)) AS row_in_list,
       ROW(1, CAST(NULL AS integer)) IN (SELECT 1, CAST(NULL AS integer)) AS row_in_subquery;

-- In a WHERE clause the row is kept, although the predicate is unknown
SELECT x FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x)
WHERE x IN (SELECT y FROM (VALUES ARRAY[CAST(NULL AS integer)]) u(y));

-- And NOT IN drops it in both forms; NOT IN (subquery) gives false instead of NULL
SELECT x, x NOT IN (SELECT y FROM (VALUES ARRAY[CAST(NULL AS integer)]) u(y)) AS not_in_subq
FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x) ORDER BY cardinality(x), x[1] NULLS FIRST;

-- With a table-backed subquery (join-based IN planning), same result expected
SELECT x FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x)
WHERE x IN (SELECT ARRAY[CAST(n AS integer)] FROM (VALUES CAST(NULL AS bigint)) u(n));

-- NOT IN (subquery) keeps [1] in WHERE, although [1] = [NULL] is unknown; NOT IN (list) drops it
SELECT 'subquery' AS form, x FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x)
WHERE x NOT IN (SELECT y FROM (VALUES ARRAY[CAST(NULL AS integer)]) u(y))
UNION ALL
SELECT 'list' AS form, x FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x)
WHERE x NOT IN (ARRAY[CAST(NULL AS integer)]);

-- Projection with a table-backed subquery
SELECT x, x IN (SELECT ARRAY[CAST(n AS integer)] FROM (VALUES CAST(NULL AS bigint)) u(n)) AS in_subq
FROM (VALUES ARRAY[CAST(NULL AS integer)], ARRAY[1]) t(x) ORDER BY cardinality(x), x[1] NULLS FIRST;

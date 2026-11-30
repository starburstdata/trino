-- #19444: (NULL, NULL) IS NULL returns false; SQL:2016+ 8.8 says true for a row value whose fields are all null
SELECT (NULL, NULL) IS NULL AS all_null_is_null,
       ROW(CAST(NULL AS integer), CAST(NULL AS integer)) IS NULL AS typed_all_null_is_null,
       (1, NULL) IS NULL AS some_null_is_null,
       (1, NULL) IS NOT NULL AS some_null_is_not_null,
       (NULL, NULL) IS NOT NULL AS all_null_is_not_null,
       CAST(NULL AS row(a integer, b integer)) IS NULL AS null_row_is_null;

-- Row-typed column, evaluated at runtime (not constant folded)
SELECT r, r IS NULL AS is_null, r IS NOT NULL AS is_not_null
FROM (VALUES ROW(CAST(ROW(NULL, NULL) AS row(a integer, b integer))),
             ROW(CAST(ROW(1, NULL) AS row(a integer, b integer))),
             ROW(CAST(NULL AS row(a integer, b integer)))) t(r);

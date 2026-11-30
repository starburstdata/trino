-- PostgreSQL reference for the ROW variants (PostgreSQL arrays compare NULL elements as equal, so they are not a reference for ARRAY).
-- Run: docker exec -i a2-pg psql -U postgres -At < a2_pg_reference.sql
\pset null NULL
SELECT 'row_eq', ROW(1,2) = ROW(1,NULL);
SELECT '7798_sub', ROW(1,2) IN (SELECT 1, NULL::int);
SELECT '7798_list', ROW(1,2) IN (ROW(1,NULL::int));
SELECT '17208_row_sub', ROW(1,NULL::int) IN (SELECT 1, NULL::int);
SELECT '17209_row_corr', ROW(a, c) IN (SELECT 1, NULL::int WHERE b = 2) FROM (SELECT 1 a, 2 b, NULL::int c) t;
SELECT '11193_row_list', ROW(100, NULL::int) IN (ROW(0,0), ROW(1,1));
CREATE TABLE a2_t AS SELECT g AS k FROM generate_series(1, 15000) g;
SELECT '11193_not_in_cnt', count(*) FROM a2_t WHERE ROW(k, NULL::int) NOT IN (ROW(0,0), ROW(1,1));
DROP TABLE a2_t;

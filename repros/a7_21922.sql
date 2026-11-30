CREATE SCHEMA a7_pg.a7_s;
CREATE TABLE a7_pg.a7_s.a7_nan (c_int integer, c_real real, c_double double);
INSERT INTO a7_pg.a7_s.a7_nan VALUES (1, nan(), nan()), (2, REAL '1.5', 1.5), (3, -infinity(), -infinity()), (4, infinity(), infinity());
-- TupleDomain pushdown
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double >= infinity();
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double <> 1.5;
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double = nan();
-- ConnectorExpression pushdown (column vs column)
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > c_int;
SELECT 'pushdown' m, count(*) c FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
EXPLAIN SELECT c_int FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
EXPLAIN SELECT c_int FROM a7_pg.a7_s.a7_nan WHERE c_double > c_int;
SET SESSION allow_pushdown_into_connectors = false;
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double >= infinity();
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double <> 1.5;
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double = nan();
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > c_int;
SELECT 'no pushdown' m, count(*) c FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
RESET SESSION allow_pushdown_into_connectors;
DROP TABLE a7_pg.a7_s.a7_nan;
DROP SCHEMA a7_pg.a7_s;

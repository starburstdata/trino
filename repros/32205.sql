-- #32205: FETCH FIRST ... WITH TIES drops ORDER BY when the limit covers all rows
SELECT x, y FROM (VALUES (1, 100), (2, 10)) t(x, y) ORDER BY y FETCH FIRST 2 ROWS WITH TIES;
SELECT x, y FROM (VALUES (1, 100), (2, 10)) t(x, y) ORDER BY y LIMIT 2;
SELECT x, y FROM (SELECT x, y FROM (VALUES (1, 100), (2, 10), (3, 20)) t(x, y) ORDER BY x LIMIT 2) s ORDER BY y FETCH FIRST 2 ROWS WITH TIES;
EXPLAIN SELECT x, y FROM (VALUES (1, 100), (2, 10)) t(x, y) ORDER BY y FETCH FIRST 2 ROWS WITH TIES;
-- realistic variant over a table: subquery bounded by LIMIT, outer ORDER BY ... WITH TIES
SELECT name FROM (SELECT name FROM tpch.tiny.nation WHERE nationkey IN (1, 5, 3, 0) LIMIT 4) ORDER BY name DESC FETCH FIRST 4 ROWS WITH TIES;
SELECT name FROM (SELECT name FROM tpch.tiny.nation WHERE nationkey IN (1, 5, 3, 0) LIMIT 4) ORDER BY name DESC LIMIT 4;
-- row selection (not just order) with an outer LIMIT; expected: a subset of {1,2} / {2,3} / exactly {1,2} / exactly {4,5}
SELECT x FROM (SELECT x FROM (VALUES 5, 4, 3, 2, 1) t(x) ORDER BY x FETCH FIRST 2 ROWS WITH TIES) LIMIT 1;
SELECT x FROM (SELECT x FROM (VALUES 5, 4, 3, 2, 1) t(x) ORDER BY x FETCH FIRST 2 ROWS WITH TIES) LIMIT 3;
SELECT x FROM (SELECT x, y FROM (VALUES (1, 100), (2, 10), (3, 20), (4, 30), (5, 40)) t(x, y) ORDER BY y FETCH FIRST 2 ROWS WITH TIES) LIMIT 1;
SELECT x FROM (SELECT x, y FROM (VALUES (1, 100), (2, 90), (3, 80), (4, 10), (5, 20)) t(x, y) ORDER BY y FETCH FIRST 2 ROWS WITH TIES) LIMIT 3;

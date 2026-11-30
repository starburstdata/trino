-- #22691: GROUP BY with non-deterministic expressions is accepted
-- Q1: select-list random() calls are bound to the single GROUP BY random() key
SELECT random() r1, random() r2 FROM (VALUES 1,2,3) t GROUP BY random();
-- Q2: non-deterministic expression not in GROUP BY and not aggregated
SELECT a, random() r FROM (VALUES 1,2,3) t(a) GROUP BY a;
-- Q3: GROUP BY ordinal over random(); second random() is a separate call
SELECT random() r1, random() r2 FROM (VALUES 1,2,3) t GROUP BY 1;
-- Same as Q2 but with a row-multiplying input: random() is still evaluated once per group or per row?
SELECT a, count(*) c, random() r FROM (VALUES 1,1,2) t(a) GROUP BY a;
EXPLAIN SELECT random() r1, random() r2 FROM (VALUES 1,2,3) t GROUP BY random();
-- Observable inconsistency for Q1 shape: the select-list expression is re-evaluated after aggregation instead of
-- being the grouping key, so a GROUP BY result can contain the same "key" twice (expected: 2 rows, k = 0.0 and 1.0).
-- Run several times; ~50% of runs return two rows with the same k.
SELECT floor(random()*2) k, count(*) c FROM UNNEST(sequence(1,1000)) t(x) GROUP BY floor(random()*2) ORDER BY 1;
-- Q3 shape (GROUP BY ordinal) binds the select item to the key: always 2 distinct k values
SELECT floor(random()*2) k, count(*) c FROM UNNEST(sequence(1,1000)) t(x) GROUP BY 1 ORDER BY 1;

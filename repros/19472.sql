-- #19472: two textually identical non-deterministic lambda calls must not be merged into one
EXPLAIN SELECT filter(array[1,2,3], (x) -> x = rand(3)) a, filter(array[1,2,3], (x) -> x = rand(3)) b;
-- With 1000 rows: count rows where the two independent calls produced different arrays (expected: many, ~ 1-P(equal))
SELECT count_if(a <> b) differing, count(*) total FROM (
  SELECT filter(array[1,2,3], (x) -> x = rand(3) + 1 + s * 0) a, filter(array[1,2,3], (x) -> x = rand(3) + 1 + s * 0) b
  FROM UNNEST(sequence(1, 1000)) t(s));
SELECT count_if(a <> b) differing, count(*) total FROM (
  SELECT transform(array[1], (x) -> random()) a, transform(array[1], (x) -> random()) b
  FROM UNNEST(sequence(1, 1000)) t(s));

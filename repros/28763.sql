-- #28763: overload selection during coercion. Example from the issue: approx_distinct(boolean, <coerced to double>)
SELECT approx_distinct(x, 0.1) FROM (VALUES true, false, true) t(x);
SELECT approx_distinct(x, REAL '0.1') FROM (VALUES true, false, true) t(x);
SELECT approx_distinct(x, DECIMAL '0.1') FROM (VALUES true, false, true) t(x);
SELECT approx_distinct(x, 1) FROM (VALUES true, false, true) t(x);
-- item 2 of the issue (new candidate more specific than several retained ones), both declaration orders; expected 'ss' both times
WITH FUNCTION f(a smallint, b bigint) RETURNS varchar RETURN 'sb',
     FUNCTION f(a bigint, b smallint) RETURNS varchar RETURN 'bs',
     FUNCTION f(a smallint, b smallint) RETURNS varchar RETURN 'ss'
SELECT f(TINYINT '1', TINYINT '1');
WITH FUNCTION f(a smallint, b smallint) RETURNS varchar RETURN 'ss',
     FUNCTION f(a smallint, b bigint) RETURNS varchar RETURN 'sb',
     FUNCTION f(a bigint, b smallint) RETURNS varchar RETURN 'bs'
SELECT f(TINYINT '1', TINYINT '1');

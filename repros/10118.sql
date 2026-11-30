-- #10118: concatenating varchar with char
SELECT v3 || c3 AS r, typeof(v3 || c3) AS t, format('[%s]', v3 || c3) AS f
FROM (VALUES (CAST('a' AS varchar(3)), CAST('c' AS char(3)))) t(v3, c3);
SELECT c3 || v2 AS r, typeof(c3 || v2) AS t, format('[%s]', c3 || v2) AS f
FROM (VALUES (CAST('a' AS char(3)), CAST('c' AS varchar(2)))) t(c3, v2);
SELECT c3 || c2 AS r, typeof(c3 || c2) AS t, format('[%s]', c3 || c2) AS f
FROM (VALUES (CAST('a' AS char(3)), CAST('c' AS char(2)))) t(c3, c2);
SELECT concat(CAST('a' AS varchar(3)), CAST('c' AS char(3))) AS r, typeof(concat(CAST('a' AS varchar(3)), CAST('c' AS char(3)))) AS t;

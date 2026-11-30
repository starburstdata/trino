-- #9030: comparing char with varchar longer than 65536 (max char length)
-- v = 'x' repeated 65536 times followed by 'y' (length 65537); c = char(10) 'x'
-- Expected: v <> c, so equality returns false, and v > c is true.
SELECT typeof(c) AS ct, length(v) AS vlen, v = c AS eq, v > c AS gt, c = v AS eq2
FROM (VALUES (rpad('', 65536, 'x') || 'y', CAST('x' AS char(10)))) t(v, c);
-- Make the char value exactly equal to the 65536-char prefix: char(65536) of 65536 'x'
SELECT length(v) AS vlen, v = c AS eq, v IN (c) AS in_list
FROM (VALUES (rpad('', 65536, 'x') || 'y', CAST(rpad('', 65536, 'x') AS char(65536)))) t(v, c);
SELECT count(*) AS join_matches
FROM (VALUES rpad('', 65536, 'x') || 'y') a(v)
JOIN (VALUES CAST(rpad('', 65536, 'x') AS char(65536))) b(c) ON a.v = b.c;
-- Legacy coercion mode (deprecated.legacy-varchar-to-char-coercion / hidden session property)
SET SESSION legacy_varchar_to_char_coercion = true;
SELECT length(v) AS vlen, v = c AS eq, v IN (c) AS in_list
FROM (VALUES (rpad('', 65536, 'x') || 'y', CAST(rpad('', 65536, 'x') AS char(65536)))) t(v, c);
SELECT count(*) AS join_matches
FROM (VALUES rpad('', 65536, 'x') || 'y') a(v)
JOIN (VALUES CAST(rpad('', 65536, 'x') AS char(65536))) b(c) ON a.v = b.c;

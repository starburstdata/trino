-- #22278: OpenX JSON (and Regex) native readers return NULL for unparseable non-null values.
-- Data planted on host by 22278.sh: {"alphabet":"abc"} and {"alphabet":"12"} (and lines 'abc','12' for regex)
CREATE SCHEMA IF NOT EXISTS hive.a6_s22278;
CREATE TABLE hive.a6_s22278.json_hive (alphabet integer)
  WITH (format = 'JSON', external_location = 'local:///data/a6_json_hive/');
CREATE TABLE hive.a6_s22278.json_openx (alphabet integer)
  WITH (format = 'OPENX_JSON', external_location = 'local:///data/a6_json_openx/');
CREATE TABLE hive.a6_s22278.regex_t (alphabet integer)
  WITH (format = 'REGEX', regex = '(.*)', external_location = 'local:///data/a6_regex/');
-- OpenX: silent NULL for "abc" (old Hive-SerDe-based Trino and rcongiu SerDe fail with NumberFormatException)
SELECT 'openx' f, alphabet FROM hive.a6_s22278.json_openx
UNION ALL SELECT 'regex', alphabet FROM hive.a6_s22278.regex_t;
SELECT count(*) FILTER (WHERE alphabet IS NULL) openx_nulls, count(*) FILTER (WHERE alphabet IS NOT NULL) openx_not_nulls FROM hive.a6_s22278.json_openx;

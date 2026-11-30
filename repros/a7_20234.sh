#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#20234 (Oracle varchar range pushdown vs. non-UTF-8 binary order) on Trino 484.
# A ZHS16GBK database cannot be created in the gvenzl/oracle-free image (CDB is AL32UTF8), so this shows:
#  (a) the same bug on NVARCHAR2 columns, whose national charset AL16UTF16 also orders differently than Trino;
#  (b) the exact GBK byte order of the reporter's values, and what a GBK database evaluates for the compacted range.
# Also contains the Oracle part of #10208 (negative dates).
set -uo pipefail
docker run -d --name a7-oracle --network trino-repro-net --memory 2560m -e ORACLE_PASSWORD=a7pass -e APP_USER=a7 -e APP_USER_PASSWORD=a7pass gvenzl/oracle-free:23-slim
until docker logs a7-oracle 2>&1 | grep -q "DATABASE IS READY TO USE"; do sleep 5; done
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_ora USING oracle WITH (\"connection-url\" = 'jdbc:oracle:thin:@a7-oracle:1521/FREEPDB1', \"connection-user\" = 'a7', \"connection-password\" = 'a7pass')"
docker exec -i a7-oracle sqlplus -s a7/a7pass@localhost/FREEPDB1 <<'SQL'
CREATE TABLE a7_city (id NUMBER(5), city_name VARCHAR2(100), n_city NVARCHAR2(100));
INSERT INTO a7_city VALUES (1, UNISTR('\5D07\5DDE\5E02'), UNISTR('\5D07\5DDE\5E02'));
INSERT INTO a7_city VALUES (2, UNISTR('\4E07\6E90\5E02'), UNISTR('\4E07\6E90\5E02'));
INSERT INTO a7_city VALUES (3, UNISTR('\9E64\5C71\5E02'), UNISTR('\9E64\5C71\5E02'));
INSERT INTO a7_city VALUES (4, UNISTR('\FF3A'), UNISTR('\FF3A'));
INSERT INTO a7_city VALUES (5, UNISTR('\D83D\DE00'), UNISTR('\D83D\DE00'));
COMMIT;
SET HEADING ON
-- (b) GBK byte order: 崇州市 B3E7.. < 鹤山市 BAD7.. < 万源市 CDF2..; Unicode order: 万 U+4E07 < 崇 U+5D07 < 鹤 U+9E64
SELECT id, city_name, RAWTOHEX(UTL_RAW.CAST_TO_RAW(CONVERT(city_name, 'ZHS16GBK'))) gbk_bytes FROM a7_city WHERE id <= 3 ORDER BY id;
-- what a ZHS16GBK database evaluates for the range ["万源市", "鹤山市"] that Trino derives from the IN list: no rows
SELECT id FROM a7_city WHERE id <= 3
  AND UTL_RAW.CAST_TO_RAW(CONVERT(city_name,'ZHS16GBK')) >= UTL_RAW.CAST_TO_RAW(CONVERT(UNISTR('\4E07\6E90\5E02'),'ZHS16GBK'))
  AND UTL_RAW.CAST_TO_RAW(CONVERT(city_name,'ZHS16GBK')) <= UTL_RAW.CAST_TO_RAW(CONVERT(UNISTR('\9E64\5C71\5E02'),'ZHS16GBK'));
SQL
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -2 | tr '\n' ' '; echo; }
NOPD=(--session allow_pushdown_into_connectors=false)
LOW=(--session a7_ora.domain_compaction_threshold=1)
for q in \
  "SELECT 'NVARCHAR2 > Ｚ', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_city WHERE n_city > 'Ｚ'" \
  "SELECT 'NVARCHAR2 < 😀', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_city WHERE n_city < '😀'" \
  "SELECT 'NVARCHAR2 BETWEEN', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_city WHERE n_city BETWEEN 'Ｚ' AND '😀'" \
  "SELECT 'VARCHAR2 > Ｚ (AL32UTF8, control)', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_city WHERE city_name > 'Ｚ'"; do
  echo "pushdown:    $(run --execute "$q")"
  echo "no pushdown: $(run "${NOPD[@]}" --execute "$q")"
done
q="SELECT 'NVARCHAR2 IN, compacted to range', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_city WHERE n_city IN ('Ｚ', '😀')"
echo "pushdown:    $(run "${LOW[@]}" --execute "$q")"
echo "no pushdown: $(run "${NOPD[@]}" --execute "$q")"
docker exec "$TRINO_CONTAINER" trino --execute "EXPLAIN SELECT id FROM a7_ora.a7.a7_city WHERE n_city > 'Ｚ'" | grep -o 'TableScan\[[^]]*\]' | head -1

# #10208 (Oracle): negative dates round-trip and filter correctly; year 0 fails loudly
docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_ora.a7.a7_date AS SELECT * FROM (VALUES (1, date '2017-12-07'), (2, date '-2016-12-07'), (4, date '-0001-06-01')) t(id, c1)"
run --execute "SELECT array_agg(CAST(c1 AS varchar) ORDER BY id) FROM a7_ora.a7.a7_date"
run --execute "SELECT 'c1 = -2016-12-07', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_date WHERE c1 = TIMESTAMP '-2016-12-07 00:00:00'"
run --execute "SELECT 'c1 < 0001-01-01', array_agg(id ORDER BY id) FROM a7_ora.a7.a7_date WHERE c1 < TIMESTAMP '0001-01-01 00:00:00'"
run --execute "INSERT INTO a7_ora.a7.a7_date VALUES (3, TIMESTAMP '0000-06-01 00:00:00')"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_ora.a7.a7_date; DROP TABLE a7_ora.a7.a7_city"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_ora"
docker rm -f a7-oracle

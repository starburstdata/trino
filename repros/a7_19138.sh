#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#19138 (ClickHouse double predicate pushdown) on Trino 484 + ClickHouse 26.3.1.896.
set -uo pipefail
docker run -d --name a7-ch --network trino-repro-net --memory 2g --ulimit nofile=262144:262144 -e CLICKHOUSE_USER=a7 -e CLICKHOUSE_PASSWORD=a7pass -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:26.3.1.896
until docker exec a7-ch clickhouse-client -u a7 --password a7pass -q "select 1" >/dev/null 2>&1; do sleep 3; done
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_ch USING clickhouse WITH (\"connection-url\" = 'jdbc:clickhouse://a7-ch:8123/', \"connection-user\" = 'a7', \"connection-password\" = 'a7pass')"
docker exec a7-ch clickhouse-client -u a7 --password a7pass -mn -q "
CREATE DATABASE a7_db;
CREATE TABLE a7_db.a7_dbl (id Int32, d Float64) ENGINE=Log;
INSERT INTO a7_db.a7_dbl VALUES (1, CAST('2.225E-307' AS Float64));   -- text parser: 1 ULP below the correctly rounded value
INSERT INTO a7_db.a7_dbl VALUES (2, 2.225E-307);                      -- VALUES uses the same fast text parser
SELECT id, hex(reinterpretAsString(d)) AS le_bits FROM a7_db.a7_dbl ORDER BY id;
SELECT 'ClickHouse-native WHERE d = 2.225E-307', groupArray(id) FROM a7_db.a7_dbl WHERE d = 2.225E-307;   -- [] in ClickHouse itself
"
docker exec "$TRINO_CONTAINER" trino --execute "INSERT INTO a7_ch.a7_db.a7_dbl VALUES (4, 2.225E-307)"   # setDouble path: exact bits
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -4 | tr '\n' ' '; echo; }
NOPD=(--session allow_pushdown_into_connectors=false)
run --execute "SELECT id, to_hex(to_ieee754_64(d)) FROM a7_ch.a7_db.a7_dbl ORDER BY id"
for q in "SELECT 'd = 2.225E-307', array_agg(id ORDER BY id) FROM a7_ch.a7_db.a7_dbl WHERE d = 2.225E-307" \
         "SELECT 'd = 2.2249999999999998E-307', array_agg(id ORDER BY id) FROM a7_ch.a7_db.a7_dbl WHERE d = 2.2249999999999998E-307"; do
  echo "pushdown:    $(run --execute "$q")"
  echo "no pushdown: $(run "${NOPD[@]}" --execute "$q")"
done
docker exec "$TRINO_CONTAINER" trino --execute "EXPLAIN SELECT id FROM a7_ch.a7_db.a7_dbl WHERE d = 2.225E-307" | grep -o 'TableScan\[[^]]*\]' | head -1
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_ch.a7_db.a7_dbl; DROP SCHEMA a7_ch.a7_db"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_ch"
docker rm -f a7-ch

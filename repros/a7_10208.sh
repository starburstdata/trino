#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#10208 (negative dates in JDBC connectors) on Trino 484.
# Runs one database at a time: ClickHouse, SQL Server (amd64 emulation), Oracle Free.
# SingleStore (MemSQL) has no arm64 image and needs a license; assessed from code/tests only.
set -uo pipefail
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -2 | tr '\n' ' '; echo; }

echo "== ClickHouse"
docker run -d --name a7-ch --network trino-repro-net --memory 2g --ulimit nofile=262144:262144 -e CLICKHOUSE_USER=a7 -e CLICKHOUSE_PASSWORD=a7pass -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:26.3.1.896 >/dev/null
until docker exec a7-ch clickhouse-client -u a7 --password a7pass -q "select 1" >/dev/null 2>&1; do sleep 3; done
docker exec a7-ch clickhouse-client -u a7 --password a7pass -q "CREATE DATABASE a7_db"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_ch USING clickhouse WITH (\"connection-url\" = 'jdbc:clickhouse://a7-ch:8123/', \"connection-user\" = 'a7', \"connection-password\" = 'a7pass')"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_ch.a7_db.a7_date (c1 date) WITH (engine = 'Log'); INSERT INTO a7_ch.a7_db.a7_date VALUES (date '2017-12-07')"
run --execute "SELECT count(*) FROM a7_ch.a7_db.a7_date WHERE c1 = date '-2016-12-07'"
run --execute "INSERT INTO a7_ch.a7_db.a7_date VALUES (date '-2016-12-07')"
run --execute "SELECT array_agg(c1) FROM a7_ch.a7_db.a7_date"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_ch.a7_db.a7_date; DROP SCHEMA a7_ch.a7_db; DROP CATALOG a7_ch"
docker rm -f a7-ch >/dev/null

echo "== SQL Server"
docker run -d --name a7-mssql --network trino-repro-net --memory 2g -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD='A7_Passw0rd!' -e MSSQL_MEMORY_LIMIT_MB=1500 mcr.microsoft.com/mssql/server:2022-latest >/dev/null 2>&1
until docker logs a7-mssql 2>&1 | grep -q "Recovery is complete"; do sleep 4; done; sleep 5
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_mssql USING sqlserver WITH (\"connection-url\" = 'jdbc:sqlserver://a7-mssql:1433;databaseName=master;encrypt=false', \"connection-user\" = 'sa', \"connection-password\" = 'A7_Passw0rd!')"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_mssql.dbo.a7_date (c1 date); INSERT INTO a7_mssql.dbo.a7_date VALUES (date '2017-12-07')"
run --execute "SELECT count(*) FROM a7_mssql.dbo.a7_date WHERE c1 = date '-2016-12-07'"
run --execute "INSERT INTO a7_mssql.dbo.a7_date VALUES (date '-2016-12-07')"
run --execute "SELECT array_agg(c1) FROM a7_mssql.dbo.a7_date"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_mssql.dbo.a7_date; DROP CATALOG a7_mssql"
docker rm -f a7-mssql >/dev/null

echo "== Oracle"
docker run -d --name a7-oracle --network trino-repro-net --memory 2560m -e ORACLE_PASSWORD=a7pass -e APP_USER=a7 -e APP_USER_PASSWORD=a7pass gvenzl/oracle-free:23-slim >/dev/null
until docker logs a7-oracle 2>&1 | grep -q "DATABASE IS READY TO USE"; do sleep 5; done
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_ora USING oracle WITH (\"connection-url\" = 'jdbc:oracle:thin:@a7-oracle:1521/FREEPDB1', \"connection-user\" = 'a7', \"connection-password\" = 'a7pass')"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_ora.a7.a7_date AS SELECT * FROM (VALUES (1, date '2017-12-07'), (2, date '-2016-12-07'), (4, date '-0001-06-01')) t(id, c1)"
run --execute "SELECT array_agg(CAST(c1 AS varchar) ORDER BY id) FROM a7_ora.a7.a7_date"
run --execute "SELECT array_agg(id ORDER BY id) FROM a7_ora.a7.a7_date WHERE c1 = TIMESTAMP '-2016-12-07 00:00:00'"
run --execute "SELECT array_agg(id ORDER BY id) FROM a7_ora.a7.a7_date WHERE c1 = TIMESTAMP '2017-12-07 00:00:00'"
run --execute "SELECT array_agg(id ORDER BY id) FROM a7_ora.a7.a7_date WHERE c1 < TIMESTAMP '0001-01-01 00:00:00'"
run --execute "INSERT INTO a7_ora.a7.a7_date VALUES (3, TIMESTAMP '0000-06-01 00:00:00')"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_ora.a7.a7_date; DROP CATALOG a7_ora"
docker rm -f a7-oracle >/dev/null

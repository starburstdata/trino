#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# SQL Server part of trinodb/trino#18413 (LIKE pushdown on case-insensitive collation), plus
# SQL Server part of #10208 (negative dates). Runs under amd64 emulation on arm64.
set -uo pipefail
docker run -d --name a7-mssql --network trino-repro-net --memory 2g -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD='A7_Passw0rd!' -e MSSQL_MEMORY_LIMIT_MB=1500 mcr.microsoft.com/mssql/server:2022-latest
until docker logs a7-mssql 2>&1 | grep -q "Recovery is complete"; do sleep 4; done; sleep 5
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_mssql USING sqlserver WITH (\"connection-url\" = 'jdbc:sqlserver://a7-mssql:1433;databaseName=master;encrypt=false', \"connection-user\" = 'sa', \"connection-password\" = 'A7_Passw0rd!')"
docker exec a7-mssql /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'A7_Passw0rd!' -Q "
CREATE TABLE dbo.a7_ci (id int, v varchar(10));  -- server default collation SQL_Latin1_General_CP1_CI_AS
INSERT INTO dbo.a7_ci VALUES (1,'ABC'),(2,'Abc'),(3,'AbC'),(4,'abc'),(5,'xyz');
CREATE TABLE dbo.a7_cs (id int, v varchar(10) COLLATE Latin1_General_CS_AS);
INSERT INTO dbo.a7_cs VALUES (1,'ABC'),(4,'abc'),(6,'a'),(7,'x[a]'),(8,'xa');"
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -2 | tr '\n' ' '; echo; }
NOPD=(--session allow_pushdown_into_connectors=false)
for q in \
  "SELECT 'CI LIKE', array_agg(id ORDER BY id) FROM a7_mssql.dbo.a7_ci WHERE v LIKE '%abc%'" \
  "SELECT 'CI =', array_agg(id ORDER BY id) FROM a7_mssql.dbo.a7_ci WHERE v = 'abc'" \
  "SELECT 'CS LIKE [ (separate bug)', array_agg(id ORDER BY id) FROM a7_mssql.dbo.a7_cs WHERE v LIKE '_[a]'"; do
  echo "pushdown:    $(run --execute "$q")"
  echo "no pushdown: $(run "${NOPD[@]}" --execute "$q")"
done
# #10208: negative dates now fail loudly instead of returning wrong rows / storing wrong values
docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_mssql.dbo.a7_date (c1 date); INSERT INTO a7_mssql.dbo.a7_date VALUES (date '2017-12-07')"
run --execute "SELECT * FROM a7_mssql.dbo.a7_date WHERE c1 = date '-2016-12-07'"
run --execute "INSERT INTO a7_mssql.dbo.a7_date VALUES (date '-2016-12-07')"
run --execute "SELECT array_agg(c1) FROM a7_mssql.dbo.a7_date"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a7_mssql.dbo.a7_date; DROP TABLE a7_mssql.dbo.a7_ci; DROP TABLE a7_mssql.dbo.a7_cs"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_mssql"
docker rm -f a7-mssql

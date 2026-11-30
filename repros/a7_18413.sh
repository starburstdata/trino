#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#18413 (PostgreSQL LIKE/equality pushdown on case-insensitive collation) on Trino 484.
# Usage: a7_18413.sh [postgres image]   (default postgres:18; with postgres:12.22 LIKE fails with an error instead)
set -uo pipefail
IMG=${1:-postgres:18}
docker run -d --name a7-pg --network trino-repro-net --memory 1g -e POSTGRES_PASSWORD=x "$IMG"
until docker exec a7-pg pg_isready -U postgres -q; do sleep 2; done; sleep 3
docker exec a7-pg psql -U postgres -c "CREATE COLLATION a7_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);" \
  -c "CREATE SCHEMA a7_s; CREATE TABLE a7_s.a7_ci (id int, v varchar(10) COLLATE a7_ci);" \
  -c "INSERT INTO a7_s.a7_ci VALUES (1,'ABC'),(2,'Abc'),(3,'AbC'),(4,'abc'),(5,'xyz');"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_pg USING postgresql WITH (\"connection-url\" = 'jdbc:postgresql://a7-pg:5432/postgres', \"connection-user\" = 'postgres', \"connection-password\" = 'x')"
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -3; }
NOPD=(--session allow_pushdown_into_connectors=false)
for q in \
  "SELECT 'LIKE', array_agg(id ORDER BY id) FROM a7_pg.a7_s.a7_ci WHERE v LIKE '%abc%'" \
  "SELECT 'LIKE ESCAPE', array_agg(id ORDER BY id) FROM a7_pg.a7_s.a7_ci WHERE v LIKE '%abc%' ESCAPE '!'" \
  "SELECT '=', array_agg(id ORDER BY id) FROM a7_pg.a7_s.a7_ci WHERE v = 'abc'" \
  "SELECT 'IN', array_agg(id ORDER BY id) FROM a7_pg.a7_s.a7_ci WHERE v IN ('abc', 'zzz')"; do
  echo "pushdown:    $(run --execute "$q" | tr '\n' ' ')"
  echo "no pushdown: $(run "${NOPD[@]}" --execute "$q" | tr '\n' ' ')"
done
docker exec "$TRINO_CONTAINER" trino --execute "EXPLAIN SELECT id FROM a7_pg.a7_s.a7_ci WHERE v LIKE '%abc%'" | grep -o 'TableScan\[[^]]*constraints[^]]*\]' | head -1
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_pg"
docker rm -f a7-pg

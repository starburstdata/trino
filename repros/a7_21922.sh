#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#21922 (NaN in PostgreSQL real/double predicates) on Trino 484.
set -euo pipefail
docker run -d --name a7-pg --network trino-repro-net --memory 1g -e POSTGRES_PASSWORD=x postgres:12.22
until docker exec a7-pg pg_isready -U postgres -q; do sleep 2; done; sleep 3
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_pg USING postgresql WITH (\"connection-url\" = 'jdbc:postgresql://a7-pg:5432/postgres', \"connection-user\" = 'postgres', \"connection-password\" = 'x')"
docker exec -i "$TRINO_CONTAINER" trino --output-format=ALIGNED <<'SQL'
CREATE SCHEMA a7_pg.a7_s;
CREATE TABLE a7_pg.a7_s.a7_nan (c_int integer, c_real real, c_double double);
INSERT INTO a7_pg.a7_s.a7_nan VALUES (1, nan(), nan()), (2, REAL '1.5', 1.5), (3, -infinity(), -infinity()), (4, infinity(), infinity());
CREATE TABLE a7_pg.a7_s.a7_nan2 (id integer, d1 double, d2 double);
INSERT INTO a7_pg.a7_s.a7_nan2 VALUES (1, nan(), nan()), (2, nan(), 1.0), (3, 2.0, 1.0);
-- TupleDomain pushdown (EXPLAIN: "constraint on [c_real]")
EXPLAIN SELECT c_int FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
SELECT 'pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double >= infinity();
-- ConnectorExpression pushdown (column vs column)
SELECT 'pushdown' m, array_agg(id ORDER BY id) ids FROM a7_pg.a7_s.a7_nan2 WHERE d1 = d2;
SELECT 'pushdown' m, array_agg(id ORDER BY id) ids FROM a7_pg.a7_s.a7_nan2 WHERE d1 > d2;
SET SESSION allow_pushdown_into_connectors = false;
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_real > REAL 'Infinity';
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double > 1;
SELECT 'no pushdown' m, array_agg(c_int ORDER BY c_int) ids FROM a7_pg.a7_s.a7_nan WHERE c_double >= infinity();
SELECT 'no pushdown' m, array_agg(id ORDER BY id) ids FROM a7_pg.a7_s.a7_nan2 WHERE d1 = d2;
SELECT 'no pushdown' m, array_agg(id ORDER BY id) ids FROM a7_pg.a7_s.a7_nan2 WHERE d1 > d2;
RESET SESSION allow_pushdown_into_connectors;
DROP TABLE a7_pg.a7_s.a7_nan;
DROP TABLE a7_pg.a7_s.a7_nan2;
DROP SCHEMA a7_pg.a7_s;
SQL
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_pg"
docker rm -f a7-pg

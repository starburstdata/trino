#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #28370: ORDER BY ... OFFSET ... LIMIT returns unordered rows when TopN is pushed into a connector that guarantees it (PostgreSQL)
set -u
docker run -d --name a3-pg --network trino-repro-net -e POSTGRES_PASSWORD=a3pass -e POSTGRES_USER=a3 -e POSTGRES_DB=a3db --memory 512m postgres:12.22 >/dev/null
until docker exec a3-pg pg_isready -U a3 -d a3db >/dev/null 2>&1; do sleep 1; done; sleep 2
docker exec a3-pg psql -U a3 -d a3db -qc "CREATE TABLE big AS SELECT g AS id, 'name_' || lpad(g::text, 7, '0') AS name FROM generate_series(1, 300000) g ORDER BY random();"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a3_pg USING postgresql WITH (\"connection-url\" = 'jdbc:postgresql://a3-pg:5432/a3db', \"connection-user\" = 'a3', \"connection-password\" = 'a3pass')"
Q="SELECT name FROM a3_pg.public.big ORDER BY name OFFSET 10 LIMIT 200000"
docker exec "$TRINO_CONTAINER" trino --execute "EXPLAIN $Q" | grep -E "RowNumber|LocalExchange|TableScan|TopN"
check() { # $1 = runs, $2 = session prefix
  u=0; bad=0
  for i in $(seq 1 "$1"); do
    docker exec "$TRINO_CONTAINER" trino --output-format=TSV --execute "$2 $Q" 2>&1 | grep -v '^SET SESSION' > /tmp/a3_28370_out.txt
    sort -c /tmp/a3_28370_out.txt 2>/dev/null || u=$((u+1))
    [ "$(sort /tmp/a3_28370_out.txt | head -1)$(sort /tmp/a3_28370_out.txt | tail -1)$(wc -l < /tmp/a3_28370_out.txt | tr -d ' ')" = "name_0000011name_0200010200000" ] || bad=$((bad+1))
  done
  echo "unsorted=$u/$1 wrong_row_set=$bad/$1"
}
echo "TopN pushdown on:";  check 20 ""
echo "TopN pushdown off:"; check 20 "SET SESSION a3_pg.topn_pushdown_enabled=false;"
# cleanup
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a3_pg"
docker rm -f a3-pg >/dev/null; rm -f /tmp/a3_28370_out.txt

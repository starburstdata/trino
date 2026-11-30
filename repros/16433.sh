#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #16433: DELETE target table reported in QueryIOMetadata inputs (query info "inputs")
set -e
T() { docker exec "$TRINO_CONTAINER" trino --user a4 --output-format=TSV --execute "$1"; }
T "CREATE SCHEMA IF NOT EXISTS iceberg.a4_s16433"
T "CREATE TABLE iceberg.a4_s16433.x AS SELECT * FROM (VALUES 1, 2, 3) t(id)"
T "CREATE TABLE iceberg.a4_s16433.y AS SELECT * FROM (VALUES 2) t(id)"
T "DELETE FROM iceberg.a4_s16433.x WHERE id IN (SELECT id FROM iceberg.a4_s16433.y) /* a4_16433_del_subq */"
T "DELETE FROM iceberg.a4_s16433.x WHERE id = 3 /* a4_16433_del_simple */"
T "INSERT INTO iceberg.a4_s16433.x SELECT id FROM iceberg.a4_s16433.y /* a4_16433_insert */"
for tag in a4_16433_del_subq a4_16433_del_simple a4_16433_insert; do
  qid=$(T "SELECT query_id FROM system.runtime.queries WHERE query LIKE '%/* $tag */' AND query NOT LIKE '%system.runtime%' ORDER BY created DESC LIMIT 1")
  echo "== $tag ($qid)"
  curl -s -H 'X-Trino-User: a4' "$TRINO_HTTP/v1/query/$qid" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("inputs:", [(i["catalogName"], i["schema"], i["table"]) for i in d.get("inputs",[])]); o=d.get("output"); print("output:", o and (o["catalogName"], o["schema"], o["table"]))'
done
T "DROP TABLE iceberg.a4_s16433.x"
T "DROP TABLE iceberg.a4_s16433.y"
T "DROP SCHEMA iceberg.a4_s16433"

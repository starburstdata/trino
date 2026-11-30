#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #31399 Iceberg equality delete with non-key columns is pruned by scan predicates on those columns
# Trino does not write equality deletes, so a5_31399_add_eq_delete.py (pyiceberg 0.9.1 in a python container)
# commits one equality delete file with full column stats, as a Java writer would, against the same file:// paths.
set -u
T() { docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1; }
HERE=$(cd "$(dirname "$0")" && pwd)
DATA=/tmp/trino-repro/data/a5_ice
mkdir -p "$DATA"

docker run -d --name a5-pyice --memory 1g -v "$DATA":/data/a5_ice -v "$HERE":/scripts:ro python:3.12-slim sleep infinity >/dev/null
docker exec a5-pyice pip install -q "pyiceberg[pyarrow,sql-sqlite]==0.9.1" >/dev/null 2>&1

T "CREATE CATALOG a5_ice USING iceberg WITH (\"iceberg.catalog.type\" = 'TESTING_FILE_METASTORE', \"hive.metastore.catalog.dir\" = 'file:///data/a5_ice', \"fs.local.enabled\" = 'true', \"local.location\" = '/', \"iceberg.register-table-procedure.enabled\" = 'true')" >/dev/null
T "CREATE SCHEMA a5_ice.s31399" >/dev/null

# add_delete <table> <json spec>: commit an equality delete via pyiceberg, then re-point the Trino table at the new metadata
add_delete() {
  local dir loc meta out
  dir=$(ls -d "$DATA"/s31399/"$1"-*); loc="file:///data/a5_ice/s31399/$(basename "$dir")"
  meta=$(basename "$(ls -t "$dir"/metadata/*.metadata.json | head -1)")
  out=$(docker exec a5-pyice python -I /scripts/a5_31399_add_eq_delete.py "$loc/metadata/$meta" "$2" 2>/dev/null)
  T "CALL a5_ice.system.unregister_table('s31399', '$1')" >/dev/null
  T "CALL a5_ice.system.register_table(schema_name => 's31399', table_name => '$1', table_location => '$loc', metadata_file_name => '$(basename "$out")')" >/dev/null
}

COLS='(person_id bigint, effective_start_date timestamp(6), effective_end_date timestamp(6), name varchar) WITH (format_version = 2)'
ALL='"delete_columns":["person_id","effective_start_date","effective_end_date","name"],"equality_columns":["person_id","effective_start_date"]'

echo "== Case 1 (issue): delete file has full table schema, non-key columns NULL"
T "CREATE TABLE a5_ice.s31399.t1 $COLS" >/dev/null
T "INSERT INTO a5_ice.s31399.t1 VALUES (1, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', 'A')" >/dev/null
add_delete t1 "{$ALL,\"rows\":[{\"person_id\":1,\"effective_start_date\":\"2026-01-01T00:00:00\"}]}"
T "INSERT INTO a5_ice.s31399.t1 VALUES (1, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-06-01 00:00:00', 'A'), (1, TIMESTAMP '2026-06-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', 'B')" >/dev/null
T "SELECT content, record_count, equality_ids, null_value_counts FROM a5_ice.s31399.\"t1\$files\" ORDER BY content"
echo "-- no predicate (expected 2 rows: A closed 2026-06-01, B)"
T "SELECT * FROM a5_ice.s31399.t1 ORDER BY 2, 3"
echo "-- issue query (expected only B)"
T "SELECT * FROM a5_ice.s31399.t1 WHERE person_id = 1 AND TIMESTAMP '2026-09-25 00:00:00' BETWEEN effective_start_date AND effective_end_date"

echo "== Case 2: non-key columns carry the values of one deleted row; the key matches a second row too"
T "CREATE TABLE a5_ice.s31399.t2 $COLS" >/dev/null
T "INSERT INTO a5_ice.s31399.t2 VALUES (1, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', 'A'), (1, TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-03-01 00:00:00', 'A2')" >/dev/null
add_delete t2 "{$ALL,\"rows\":[{\"person_id\":1,\"effective_start_date\":\"2026-01-01T00:00:00\",\"effective_end_date\":\"9999-12-31T00:00:00\",\"name\":\"A\"}]}"
echo "-- no predicate (expected 0 rows: both rows match the delete key)"
T "SELECT * FROM a5_ice.s31399.t2"
echo "-- predicate on non-key column (expected 0 rows)"
T "SELECT * FROM a5_ice.s31399.t2 WHERE name = 'A2'"

T "DROP TABLE a5_ice.s31399.t1" >/dev/null
T "DROP TABLE a5_ice.s31399.t2" >/dev/null
T "DROP SCHEMA a5_ice.s31399" >/dev/null
T "DROP CATALOG a5_ice" >/dev/null
docker rm -f a5-pyice >/dev/null
rm -rf "$DATA"

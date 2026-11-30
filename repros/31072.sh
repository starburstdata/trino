#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #31072 Concurrent MERGE on identity-partitioned Iceberg table violates serializable isolation
set -u
T() { docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1; }

T "CREATE CATALOG a5_bh USING blackhole" >/dev/null
T "CREATE SCHEMA IF NOT EXISTS a5_bh.a5_s31072" >/dev/null
T "CREATE TABLE a5_bh.a5_s31072.slow (dummy INTEGER) WITH (split_count = 1, pages_per_split = 1, rows_per_page = 1, page_processing_delay = '10s')" >/dev/null
T "CREATE SCHEMA IF NOT EXISTS iceberg.a5_s31072" >/dev/null

run_case() {  # $1 = table name, $2 = partitioning clause
  local t="iceberg.a5_s31072.$1"
  T "CREATE TABLE $t (id BIGINT, v VARCHAR, dt VARCHAR) $2" >/dev/null
  T "INSERT INTO $t VALUES (1, 'seed', 'd0')" >/dev/null
  # S1: slow source, pins the snapshot first, commits last, inserts into dt=d1
  T "MERGE INTO $t t USING (SELECT CAST(6001 AS BIGINT) AS id, CAST('from-slow' AS VARCHAR) AS v, CAST('d1' AS VARCHAR) AS dt FROM a5_bh.a5_s31072.slow) AS s
     ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v, dt) VALUES (s.id, s.v, s.dt)" > /tmp/a5_31072_s1.out &
  local p1=$!
  sleep 4
  # S2: fast, same key, dt=d2
  T "MERGE INTO $t t USING (VALUES (CAST(6001 AS BIGINT), CAST('from-fast' AS VARCHAR), CAST('d2' AS VARCHAR))) AS s(id, v, dt)
     ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v, dt) VALUES (s.id, s.v, s.dt)" > /tmp/a5_31072_s2.out
  wait $p1
  echo "-- $1 ($2)"; echo "S2: $(tail -1 /tmp/a5_31072_s2.out)"; echo "S1: $(grep -m1 -E 'failed|MERGE' /tmp/a5_31072_s1.out)"
  T "SELECT id, v, dt FROM $t WHERE id = 6001 ORDER BY dt"
  T "SELECT operation, element_at(summary, 'added-files-size') IS NOT NULL AS added_files, element_at(summary, 'total-records') AS total_records FROM iceberg.a5_s31072.\"$1\$snapshots\" ORDER BY committed_at"
  T "DROP TABLE $t" >/dev/null
}

# Expected (serializable, the Iceberg default): exactly one row for id=6001, or S1 fails with a conflict
run_case part "WITH (partitioning = ARRAY['dt'])"
# Control: same statements on an unpartitioned table
run_case unpart ""

T "DROP SCHEMA iceberg.a5_s31072" >/dev/null
T "DROP TABLE a5_bh.a5_s31072.slow" >/dev/null
T "DROP SCHEMA a5_bh.a5_s31072" >/dev/null
T "DROP CATALOG a5_bh" >/dev/null
rm -f /tmp/a5_31072_s1.out /tmp/a5_31072_s2.out

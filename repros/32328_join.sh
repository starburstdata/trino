#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #32328 join part on a throwaway 2-node Trino 484 cluster (one container, see a5_32328_two_node.sh).
# Bucket-to-node assignment is seeded per coordinator JVM (HivePartitioningHandle.getCacheKeyHint uses goodFastHash),
# so restart until buckets 11 (0.0) and 12 (-0.0) land on different nodes.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
T2() { docker exec -i a5-trino2n trino --output-format=CSV "$@" 2>&1 | grep -v -e WARNING -e jline -e SET; }
wait_up() { for _ in $(seq 1 60); do sleep 3; [ "$(docker exec a5-trino2n trino --execute "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'" 2>/dev/null | tr -d '"')" = 2 ] && return; done; }
docker run -d --name a5-trino2n --memory 2600m -v "$HERE/a5_32328_two_node.sh":/a5_two_node.sh:ro --entrypoint /a5_two_node.sh "$TRINO_IMAGE" >/dev/null
wait_up
T2 --execute "CREATE SCHEMA hive.a5_s32328"
T2 --execute "CREATE TABLE hive.a5_s32328.l WITH (format = 'ORC', bucketed_by = ARRAY['k'], bucket_count = 32, bucketing_version = 2) AS SELECT * FROM (VALUES (1, DOUBLE '-0.0'), (2, DOUBLE '0.0')) t(id, k)"
T2 --execute "CREATE TABLE hive.a5_s32328.r WITH (format = 'ORC', bucketed_by = ARRAY['k'], bucket_count = 32, bucketing_version = 2) AS SELECT * FROM (VALUES (11, DOUBLE '0.0'), (12, DOUBLE '-0.0')) t(id, k)"
for attempt in 1 2 3 4 5 6; do
  # expected: "4" (bucketed) "4" (repartitioned)
  r=$(T2 < "$HERE/32328_join.sql" | tr '\n' ' ')
  echo "attempt $attempt: bucketed/repartitioned pair counts = $r"
  case "$r" in '"2"'*) break;; esac
  docker restart a5-trino2n >/dev/null; wait_up
done
docker rm -f a5-trino2n >/dev/null

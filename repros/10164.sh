#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#10164 (Pinot upsert table returns duplicates when the query is not pushed down to the broker).
# Pinot 1.4.0 (image used by the 484 connector tests); upsert QuickStart only to get embedded Kafka (localhost:19092).
# Table a9_upsert: 1000 primary keys, every key updated once per second, segment commit every 2000 rows.
set -u
F=$REPROS/10164_files
docker rm -f a9-pinot >/dev/null 2>&1
docker run -d --network trino-repro-net --name a9-pinot --memory 4g -e JAVA_OPTS="-Xms1g -Xmx2g -XX:+UseG1GC" apachepinot/pinot:1.4.0 QuickStart -type upsert >/dev/null
until docker logs a9-pinot 2>&1 | grep -q "You can always go to"; do sleep 10; done
for f in A9Producer.java a9_upsert_schema.json a9_upsert_table.json; do docker cp $F/$f a9-pinot:/tmp/$f >/dev/null; done
KAFKA_CP=/opt/pinot/plugins/pinot-stream-ingestion/pinot-kafka-2.0/pinot-kafka-2.0-1.4.0-shaded.jar
docker exec a9-pinot sh -c "cd /tmp && java -cp $KAFKA_CP A9Producer.java a9_upsert_topic 1000 1000 3 >/dev/null 2>&1"   # creates topic
docker exec a9-pinot sh -c 'curl -s -X POST -H "Content-Type: application/json" -d @/tmp/a9_upsert_schema.json localhost:9000/schemas; echo; curl -s -X POST -H "Content-Type: application/json" -d @/tmp/a9_upsert_table.json localhost:9000/tables; echo'
# All a9_upsert segments live on Server_..._7050 whose gRPC port is 7100 (QuickStart runs 4 servers on different ports)
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_pinot USING pinot WITH (\"pinot.controller-urls\" = 'a9-pinot:9000', \"pinot.grpc.port\" = '7100')"
docker exec -d a9-pinot sh -c "cd /tmp && java -cp $KAFKA_CP A9Producer.java a9_upsert_topic 1000 1000 90 >/tmp/a9_producer.log 2>&1"
sleep 30
broker_count() { docker exec a9-pinot sh -c "curl -s -H 'Content-Type: application/json' -d '{\"sql\":\"SELECT COUNT(*) FROM a9_upsert\"}' localhost:8000/query/sql" | python3 -c 'import sys,json; print(json.load(sys.stdin)["resultTable"]["rows"][0][0])'; }
t() { docker exec "$TRINO_CONTAINER" trino --output-format=CSV "$@" 2>&1 | tail -1 | tr '\n' ' '; }
run() {
  echo "--- $1"
  echo "pinot broker count(*) (upsert view):                        $(broker_count)"
  echo "trino, pushed down (reporter's query2):                     $(t --execute "SELECT count(*) FROM a9_pinot.default.a9_upsert WHERE ts > to_unixtime(current_timestamp - INTERVAL '1' DAY) * 1000")"
  echo "trino, not pushed down (reporter's query1) count(*):         $(t --execute "SELECT count(*) FROM a9_pinot.default.a9_upsert WHERE from_unixtime(ts / 1000) > current_timestamp - INTERVAL '1' DAY")"
  echo "trino, segment scan count(*), count(DISTINCT k):            $(t --session a9_pinot.aggregation_pushdown_enabled=false --execute "SELECT count(*), count(DISTINCT k) FROM a9_pinot.default.a9_upsert")"
  echo "trino, segment scan, all segments in one split:              $(t --session a9_pinot.aggregation_pushdown_enabled=false --session a9_pinot.segments_per_split=100000 --execute "SELECT count(*), count(DISTINCT k) FROM a9_pinot.default.a9_upsert")"
}
run "during ingestion (expected 1000 everywhere: one row per primary key)"
sleep 75
run "after ingestion stopped for > 10s (newSegmentTrackingTimeMs)"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a9_pinot"
docker rm -f a9-pinot >/dev/null

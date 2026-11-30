# Sourced by a8 MongoDB repro scripts. Starts a8-mongo (mongo:7), creates catalog a8_mongo, defines helpers.
set -u
T() { echo "trino> $1"; docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1 | grep -v WARN; }
M() { docker exec -i a8-mongo mongosh --quiet; }
mongo_up() {
  docker rm -f a8-mongo >/dev/null 2>&1
  docker run -d --quiet --name a8-mongo --network trino-repro-net --memory 1g mongo:7 --wiredTigerCacheSizeGB 0.25 >/dev/null
  for i in $(seq 1 60); do docker exec a8-mongo mongosh --quiet --eval 'db.runCommand({ping:1}).ok' 2>/dev/null | grep -q 1 && break; sleep 1; done
  docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_mongo" >/dev/null 2>&1
  docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a8_mongo USING mongodb WITH (\"mongodb.connection-url\" = 'mongodb://a8-mongo:27017/')" 2>&1 | grep -v WARN
}
mongo_down() {
  docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_mongo" 2>&1 | grep -v WARN
  docker rm -f a8-mongo >/dev/null
}

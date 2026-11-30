# Sourced by a8 Elasticsearch/OpenSearch repro scripts.
set -u
E() { docker exec "$STORE" curl -s -H 'Content-Type: application/json' "$@"; }
# run "<sql>" once with pushdown and once without, print one line each
cmp_pushdown() {
  printf 'Q: %s\n' "$1"
  for s in true false; do
    printf '  allow_pushdown_into_connectors=%s: ' "$s"
    printf 'SET SESSION allow_pushdown_into_connectors = %s;\n%s;\n' "$s" "$1" \
      | docker exec -i "$TRINO_CONTAINER" trino --output-format=CSV_UNQUOTED 2>&1 | grep -v -E 'WARN|SET SESSION' | tr '\n' ' '
    echo
  done
}
wait_store() { for i in $(seq 1 120); do E localhost:9200/_cluster/health 2>/dev/null | grep -q -E '"status":"(green|yellow)"' && return; sleep 2; done; echo "store not ready"; }
es_up() { # $1 = image
  STORE=a8-es; docker rm -f a8-es >/dev/null 2>&1
  docker run -d --quiet --name a8-es --network trino-repro-net --memory 1500m -e discovery.type=single-node -e xpack.security.enabled=false \
    -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" "$1" >/dev/null
  wait_store; echo "store: $1 $(E localhost:9200 | grep '"number"')"
  docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_es" >/dev/null 2>&1
  docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a8_es USING elasticsearch WITH (\"elasticsearch.host\" = 'a8-es', \"elasticsearch.port\" = '9200', \"elasticsearch.default-schema-name\" = 'default')" 2>&1 | grep -v WARN
}
es_down() { docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_es" 2>&1 | grep -v WARN; docker rm -f a8-es >/dev/null; }
os_up() { # $1 = image
  STORE=a8-os; docker rm -f a8-os >/dev/null 2>&1
  docker run -d --quiet --name a8-os --network trino-repro-net --memory 1500m -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true \
    -e DISABLE_INSTALL_DEMO_CONFIG=true -e "OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m" "$1" >/dev/null
  wait_store; echo "store: $1 $(E localhost:9200 | grep '"number"')"
  docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_os" >/dev/null 2>&1
  docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a8_os USING opensearch WITH (\"opensearch.host\" = 'a8-os', \"opensearch.port\" = '9200', \"opensearch.default-schema-name\" = 'default')" 2>&1 | grep -v WARN
}
os_down() { docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG IF EXISTS a8_os" 2>&1 | grep -v WARN; docker rm -f a8-os >/dev/null; }

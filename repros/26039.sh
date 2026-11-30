#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #26039 OpenSearch: predicate on a field inside a "nested"-type mapping is pushed down as a plain
# (non-nested) query once projection pushdown turns request.body.place_timestamp into its own column.
. "$(dirname "$0")/a8_es_common.sh"
docs=$'{"index":{}}\n{"id":1,"request":{"body":{"order_id":"o1","place_timestamp":"2025-06-19T00:00:00Z"}}}\n{"index":{}}\n{"id":2,"request":{"body":{"order_id":"o2","place_timestamp":"2025-06-01T00:00:00Z"}}}\n'
mk() { # $1 index, $2 type of request/body (nested|object), $3 extra place_timestamp mapping
  E -XPUT "localhost:9200/$1" -d "{\"mappings\":{\"properties\":{\"id\":{\"type\":\"integer\"},\"request\":{\"type\":\"$2\",\"properties\":{\"body\":{\"type\":\"$2\",\"properties\":{\"order_id\":{\"type\":\"keyword\"},\"place_timestamp\":{\"type\":\"date\"$3}}}}}}}}" >/dev/null
  E -XPOST "localhost:9200/$1/_bulk?refresh=true" --data-binary "$docs" >/dev/null
}
q() { # $1 index, $2 projection_pushdown_enabled, $3 predicate
  printf '  %-22s projection_pushdown=%-5s %-60s -> ' "$1" "$2" "$3"
  printf 'SET SESSION a8_os.projection_pushdown_enabled = %s;\nSELECT array_agg(request.body.order_id ORDER BY request.body.order_id) FROM a8_os.default.%s WHERE %s;\n' "$2" "$1" "$3" \
    | docker exec -i "$TRINO_CONTAINER" trino --output-format=CSV_UNQUOTED 2>&1 | grep -v -E 'WARN|SET SESSION' | tr '\n' ' ' | cut -c1-160
  echo
}
run() {
  mk a8_nested nested ''
  mk a8_object object ''
  mk a8_nested_noindex nested ',"index":false'   # reporter's mapping: nested + index:false
  for idx in a8_nested a8_object a8_nested_noindex; do
    for p in true false; do
      q $idx $p "request.body.place_timestamp >= TIMESTAMP '2025-06-18 21:00:00'"   # expected [o1]
      q $idx $p "request.body.order_id = 'o1'"                                       # expected [o1]
    done
  done
  printf "EXPLAIN SELECT request.body.order_id FROM a8_os.default.a8_nested WHERE request.body.place_timestamp >= TIMESTAMP '2025-06-18 21:00:00';\n" \
    | docker exec -i "$TRINO_CONTAINER" trino 2>&1 | grep -E 'TableScan|ScanFilter|::' | sed 's/^ */  plan: /'
  echo "  OpenSearch itself: plain range vs nested range on request.body.place_timestamp:"
  E 'localhost:9200/a8_nested/_count' -d '{"query":{"range":{"request.body.place_timestamp":{"gte":"2025-06-18T21:00:00Z"}}}}'; echo
  E 'localhost:9200/a8_nested/_count' -d '{"query":{"nested":{"path":"request.body","query":{"range":{"request.body.place_timestamp":{"gte":"2025-06-18T21:00:00Z"}}}}}}'; echo
}
os_up opensearchproject/opensearch:2.19.4; run; os_down
os_up opensearchproject/opensearch:1.3.20; run; os_down

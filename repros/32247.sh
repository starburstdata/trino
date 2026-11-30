#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #32247 LIKE ... ESCAPE '\' with an escaped backslash pushed down to Elasticsearch/OpenSearch.
# Values: a\b, a\%, ab. Runs ES 8.11.3, ES 7.17.27, OpenSearch 2.19.4 one after another.
. "$(dirname "$0")/a8_es_common.sh"
seed_and_query() { # $1 = catalog
  E -XPUT localhost:9200/a8_like -d '{"mappings":{"properties":{"k":{"type":"keyword"}}}}' >/dev/null
  E -XPOST 'localhost:9200/a8_like/_bulk?refresh=true' --data-binary $'{"index":{}}\n{"k":"a\\\\b"}\n{"index":{}}\n{"k":"a\\\\%"}\n{"index":{}}\n{"k":"ab"}\n' >/dev/null
  cmp_pushdown "SELECT array_agg(k ORDER BY k) FROM $1.default.a8_like WHERE k LIKE 'a\\\\%' ESCAPE '\\'"    # expected [a\%, a\b]
  cmp_pushdown "SELECT array_agg(k ORDER BY k) FROM $1.default.a8_like WHERE k LIKE 'a\\\\_' ESCAPE '\\'"    # expected [a\%, a\b]
  cmp_pushdown "SELECT array_agg(k ORDER BY k) FROM $1.default.a8_like WHERE k LIKE 'a\\\\b%' ESCAPE '\\'"   # expected [a\b]
  cmp_pushdown "SELECT array_agg(k ORDER BY k) FROM $1.default.a8_like WHERE k LIKE 'a\\%' ESCAPE '#'"       # control: other escape char
  cmp_pushdown "SELECT array_agg(k ORDER BY k) FROM $1.default.a8_like WHERE k LIKE 'a\\%'"                  # control: no ESCAPE
  printf 'EXPLAIN SELECT k FROM %s.default.a8_like WHERE k LIKE %s ESCAPE %s;\n' "$1" "'a\\\\%'" "'\\'" \
    | docker exec -i "$TRINO_CONTAINER" trino 2>&1 | grep -E 'TableScan' | sed 's/^ */  plan: /'
}
es_up docker.elastic.co/elasticsearch/elasticsearch:8.11.3; seed_and_query a8_es; es_down
es_up docker.elastic.co/elasticsearch/elasticsearch:7.17.27; seed_and_query a8_es; es_down
os_up opensearchproject/opensearch:2.19.4; seed_and_query a8_os; os_down

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #14533 "<>" / "!=" on Elasticsearch/OpenSearch keyword/text columns, including '' and missing/null values.
. "$(dirname "$0")/a8_es_common.sh"
run() { # $1 = catalog
  E -XPUT localhost:9200/a8_ne -d '{"mappings":{"properties":{"id":{"type":"integer"},"k":{"type":"keyword"},"t":{"type":"text"}}}}' >/dev/null
  # 1: issue's document, 2: empty strings, 3: fields missing, 4: explicit nulls, 5: other value
  E -XPOST 'localhost:9200/a8_ne/_bulk?refresh=true' --data-binary $'{"index":{}}\n{"id":1,"k":"cool","t":"some text"}\n{"index":{}}\n{"id":2,"k":"","t":""}\n{"index":{}}\n{"id":3}\n{"index":{}}\n{"id":4,"k":null,"t":null}\n{"index":{}}\n{"id":5,"k":"x","t":"x"}\n' >/dev/null
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE k <> ''"            # expected [1, 5]
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE t <> ''"            # expected [1, 5]
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE k != 'cool'"        # expected [2, 5]
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE t != 'some text'"   # expected [2, 5]
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE k NOT IN ('cool', 'x')"  # expected [2]
  cmp_pushdown "SELECT array_agg(id ORDER BY id) FROM $1.default.a8_ne WHERE id <> 1"            # expected [2, 3, 4, 5]
  printf "EXPLAIN SELECT id FROM $1.default.a8_ne WHERE k <> '';\n" | docker exec -i "$TRINO_CONTAINER" trino 2>&1 | grep -E 'TableScan|ScanFilter|::' | sed 's/^ */  plan: /'
}
es_up docker.elastic.co/elasticsearch/elasticsearch:7.17.27; run a8_es; es_down
es_up docker.elastic.co/elasticsearch/elasticsearch:8.11.3; run a8_es; es_down
os_up opensearchproject/opensearch:2.19.4; run a8_os; os_down

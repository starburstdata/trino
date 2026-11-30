#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#11001 (Cassandra partition key + non-key filter). Expected on 484: correct results (FIXED).
set -u
docker rm -f a9-cass >/dev/null 2>&1
docker run -d --network trino-repro-net --name a9-cass --memory 2g -e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=200M cassandra:4.1 >/dev/null
until docker exec a9-cass cqlsh -e "SELECT now() FROM system.local" >/dev/null 2>&1; do sleep 5; done
docker exec a9-cass cqlsh -e "
CREATE KEYSPACE a9_ks WITH REPLICATION = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE a9_ks.a9_bug (id varchar, trino_filter_col int, PRIMARY KEY (id));
INSERT INTO a9_ks.a9_bug (id, trino_filter_col) VALUES ('2', 0);"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_cass USING cassandra WITH (\"cassandra.contact-points\" = 'a9-cass', \"cassandra.load-policy.dc-aware.local-dc\" = 'datacenter1')"
q() { printf '%-95s -> ' "$1"; docker exec "$TRINO_CONTAINER" trino --output-format=CSV --execute "$1" 2>&1 | tr '\n' ' '; echo; }
# Original report: only ('2',0). Expected 0 and 0 (reporter saw 0 and 1 on 370).
q "SELECT count(*) FROM a9_cass.a9_ks.a9_bug WHERE id = '1'"
q "SELECT count(*) FROM a9_cass.a9_ks.a9_bug WHERE id = '1' AND trino_filter_col = 0"
# Follow-up comment: add ('1',0). Expected 1 and 1 (reporter saw 1 and 2 on 372).
docker exec a9-cass cqlsh -e "INSERT INTO a9_ks.a9_bug (id, trino_filter_col) VALUES ('1', 0);"
q "SELECT count(*) FROM a9_cass.a9_ks.a9_bug WHERE id = '1'"
q "SELECT count(*) FROM a9_cass.a9_ks.a9_bug WHERE id = '1' AND trino_filter_col = 0"
q "SELECT trino_filter_col FROM a9_cass.a9_ks.a9_bug WHERE id = '1' AND trino_filter_col = 0"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a9_cass"
docker rm -f a9-cass >/dev/null

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#10927 (Cassandra decimal partition key / indexed column equality returns no rows).
set -u
docker rm -f a9-cass >/dev/null 2>&1
docker run -d --network trino-repro-net --name a9-cass --memory 2g -e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=200M cassandra:4.1 >/dev/null
until docker exec a9-cass cqlsh -e "SELECT now() FROM system.local" >/dev/null 2>&1; do sleep 5; done
docker exec a9-cass cqlsh -e "
CREATE KEYSPACE a9_ks WITH REPLICATION = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE a9_ks.a9_dec (pk decimal PRIMARY KEY, v int);
INSERT INTO a9_ks.a9_dec (pk, v) VALUES (128, 1);
INSERT INTO a9_ks.a9_dec (pk, v) VALUES (128.5, 2);
INSERT INTO a9_ks.a9_dec (pk, v) VALUES (0.1, 3);
INSERT INTO a9_ks.a9_dec (pk, v) VALUES (7.50, 4);
CREATE TABLE a9_ks.a9_decidx (id int PRIMARY KEY, d decimal);
CREATE INDEX a9_decidx_d ON a9_ks.a9_decidx (d);
INSERT INTO a9_ks.a9_decidx (id, d) VALUES (1, 128);"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_cass USING cassandra WITH (\"cassandra.contact-points\" = 'a9-cass', \"cassandra.load-policy.dc-aware.local-dc\" = 'datacenter1')"
q() { printf '%-80s -> ' "$1"; docker exec "$TRINO_CONTAINER" trino --output-format=CSV --execute "$1" 2>&1 | tr '\n' ' '; echo; }
q "SELECT * FROM a9_cass.a9_ks.a9_dec WHERE pk = 128"          # expected 128.0,1 ; observed: no rows
q "SELECT * FROM a9_cass.a9_ks.a9_dec WHERE pk = 128.0"        # expected 128.0,1 ; observed: no rows
q "SELECT * FROM a9_cass.a9_ks.a9_dec WHERE pk = 7.5"          # expected 7.5,4   ; observed: no rows (stored scale 2)
q "SELECT * FROM a9_cass.a9_ks.a9_dec WHERE pk IN (128, 7.5, 0.1)"  # expected 3 rows ; observed: only 0.1
q "SELECT * FROM a9_cass.a9_ks.a9_dec WHERE pk + 0 = 128"      # control, no pushdown: 128.0,1
q "SELECT * FROM a9_cass.a9_ks.a9_decidx WHERE d = 128"        # indexed decimal: expected 1,128.0 ; observed: no rows
q "SELECT * FROM a9_cass.a9_ks.a9_decidx"                      # control: 1,128.0
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a9_cass"
docker rm -f a9-cass >/dev/null

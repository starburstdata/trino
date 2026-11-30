#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#9134 (Pinot: count(*) over aggregating subquery). Expected on 484: correct results (FIXED by #12653, Trino 414).
set -u
docker rm -f a9-pinot >/dev/null 2>&1
docker run -d --network trino-repro-net --name a9-pinot --memory 4g -e JAVA_OPTS="-Xms1g -Xmx2g -XX:+UseG1GC" apachepinot/pinot:1.4.0 QuickStart -type batch >/dev/null
until docker logs a9-pinot 2>&1 | grep -q "You can always go to"; do sleep 10; done
# gRPC port of the QuickStart server is 7100 (connector default is 8090)
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_pinot USING pinot WITH (\"pinot.controller-urls\" = 'a9-pinot:9000', \"pinot.grpc.port\" = '7100')"
B=a9_pinot.default.baseballstats
q() { printf '%-110s -> ' "$*"; docker exec "$TRINO_CONTAINER" trino --output-format=CSV "$@" 2>&1 | grep -v WARNING | tr '\n' ' '; echo; }
# expected 149 (distinct teamid); bug reported count of rows (97889)
q --execute "SELECT count(*) FROM (SELECT teamid, count(*) AS cnt FROM $B GROUP BY teamid) t"
q --execute "SELECT count(*) FROM (SELECT teamid, count(*) AS cnt FROM $B GROUP BY teamid ORDER BY teamid) t"
q --execute "WITH t AS (SELECT teamid, count(*) AS cnt FROM $B GROUP BY teamid ORDER BY teamid) SELECT count(*) FROM t"
q --execute "SELECT sum(cnt), count(*) FROM (SELECT teamid, count(*) AS cnt FROM $B GROUP BY teamid) t"                 # 97889,149
q --execute "SELECT count(*) FROM (SELECT teamid, league, count(*) AS cnt FROM $B GROUP BY teamid, league) t"           # 150
q --execute "SELECT count(*) FROM (SELECT teamid, count(*) c FROM $B GROUP BY teamid HAVING count(*) > 1000) t"         # 32
# ground truth without aggregation pushdown (segment scans): 149, 150, 32
q --session a9_pinot.aggregation_pushdown_enabled=false --execute "SELECT count(*) FROM (SELECT teamid, count(*) FROM $B GROUP BY teamid) UNION ALL SELECT count(*) FROM (SELECT teamid, league FROM $B GROUP BY teamid, league) UNION ALL SELECT count(*) FROM (SELECT teamid FROM $B GROUP BY teamid HAVING count(*) > 1000)"
docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a9_pinot"
docker rm -f a9-pinot >/dev/null

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#32256 (Ignite LIKE with backslash) on Trino 484.
# The shared trino-repro container lacks the --add-opens flags the Ignite JDBC driver needs
# ("HV000090: Unable to access isUrlValid"), so this starts a private Trino 484 (a7-trino) with them.
set -euo pipefail
ETC=/tmp/trino-repro/a7_trino_etc
rm -rf "$ETC"; mkdir -p "$ETC"
docker cp "$TRINO_CONTAINER":/etc/trino/. "$ETC"/
find "$ETC/catalog" -type f ! -name tpch.properties ! -name memory.properties -delete
sed -i.bak 's/\${ENV:CATALOG_MANAGEMENT}/dynamic/' "$ETC/config.properties"
printf -- '--add-opens=java.base/java.nio=ALL-UNNAMED\n--add-opens=java.base/java.util=ALL-UNNAMED\n' >> "$ETC/jvm.config"

docker run -d --name a7-ignite --network trino-repro-net --memory 2g -e JVM_OPTS="-Xms512m -Xmx1g" apacheignite/ignite:2.9.0
docker run -d --name a7-trino --network trino-repro-net --memory 2g -v "$ETC":/etc/trino "$TRINO_IMAGE"
until docker logs a7-ignite 2>&1 | grep -q "Ignite node started OK"; do sleep 3; done
until docker logs a7-trino 2>&1 | grep -q "SERVER STARTED"; do sleep 3; done

docker exec a7-trino trino --execute "CREATE CATALOG a7_ignite USING ignite WITH (\"connection-url\" = 'jdbc:ignite:thin://a7-ignite:10800/')"
docker exec -i a7-trino trino --output-format=ALIGNED <<'SQL'
CREATE TABLE a7_ignite.public.a7_like (id integer, v varchar(10)) WITH (primary_key = ARRAY['id']);
INSERT INTO a7_ignite.public.a7_like VALUES (1, 'a\b'), (2, 'ab'), (3, 'a%b'), (4, 'a_b'), (5, 'axb');
-- Pushed down (EXPLAIN shows constraints=[(`V`) LIKE (?)])
EXPLAIN SELECT id FROM a7_ignite.public.a7_like WHERE v LIKE '%a\%b%';
SELECT 'pushdown' AS mode, array_agg(id ORDER BY id) AS ids FROM a7_ignite.public.a7_like WHERE v LIKE '%a\%b%';
SELECT 'pushdown' AS mode, array_agg(id ORDER BY id) AS ids FROM a7_ignite.public.a7_like WHERE v LIKE '%\_%';
SET SESSION allow_pushdown_into_connectors = false;
SELECT 'no pushdown' AS mode, array_agg(id ORDER BY id) AS ids FROM a7_ignite.public.a7_like WHERE v LIKE '%a\%b%';
SELECT 'no pushdown' AS mode, array_agg(id ORDER BY id) AS ids FROM a7_ignite.public.a7_like WHERE v LIKE '%\_%';
RESET SESSION allow_pushdown_into_connectors;
-- DELETE removes the wrong row
DELETE FROM a7_ignite.public.a7_like WHERE v LIKE '%a\%b%';
SELECT 'after delete' AS mode, array_agg(id ORDER BY id) AS remaining_ids FROM a7_ignite.public.a7_like;
DROP TABLE a7_ignite.public.a7_like;
SQL
docker exec a7-trino trino --execute "DROP CATALOG a7_ignite"
docker rm -f a7-trino a7-ignite

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#10788: Statements of one Connection used concurrently / inside an explicit transaction (trino-jdbc 484).
set -u
D=/tmp/trino-repro/a9_jdbc; F=$REPROS/10788_files; mkdir -p $D
[ -f "$TRINO_JDBC_JAR" ] || { mkdir -p "$(dirname "$TRINO_JDBC_JAR")"; curl -sSf -o "$TRINO_JDBC_JAR" https://repo1.maven.org/maven2/io/trino/trino-jdbc/484/trino-jdbc-484.jar; }
# a9_hive: like the shared hive catalog (temporary staging disabled); a9_hive2: Hive defaults (staging enabled)
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_hive USING hive WITH (\"hive.metastore\" = 'file', \"hive.metastore.catalog.dir\" = 'local:///tmp/a9_hive', \"fs.local.enabled\" = 'true', \"local.location\" = '/', \"hive.temporary-staging-directory-enabled\" = 'false')"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a9_hive2 USING hive WITH (\"hive.metastore\" = 'file', \"hive.metastore.catalog.dir\" = 'local:///tmp/a9_hive2', \"fs.local.enabled\" = 'true', \"local.location\" = '/')"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE SCHEMA IF NOT EXISTS a9_hive.a9_s"
docker exec "$TRINO_CONTAINER" trino --execute "CREATE SCHEMA IF NOT EXISTS a9_hive2.a9_s"
echo "== scenarios A-E (a9_hive2)"; java -Dtrino.url="$TRINO_URL" -Dcatalog=a9_hive2 -cp "$TRINO_JDBC_JAR" $F/Repro10788.java 2>&1 | grep -v "^A autocommit thread: errors=0$" | cut -c1-250
echo "== control: sequential inserts in one transaction"; java -Dtrino.url="$TRINO_URL" -Dcatalog=a9_hive2 -cp "$TRINO_JDBC_JAR" $F/SeqTxn.java 2>&1 | grep -v "^\s*at " | cut -c1-250 | head -3
echo "== silent lost writes (a9_hive2)"; java -Dtrino.url="$TRINO_URL" -Dcatalog=a9_hive2 -cp "$TRINO_JDBC_JAR" $F/LostWrites10788.java 2>&1 | grep -v "^\s*at " | cut -c1-250
echo "Orphaned transactions are aborted by the server after transaction.idle-timeout (default 5m); drop catalogs after that:"
echo "  docker exec "$TRINO_CONTAINER" trino --execute 'DROP CATALOG a9_hive'; docker exec "$TRINO_CONTAINER" trino --execute 'DROP CATALOG a9_hive2'"

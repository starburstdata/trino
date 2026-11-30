#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#14116 (MySQL/MariaDB connectors depend on the server's NO_BACKSLASH_ESCAPES mode) on Trino 484.
# Phase 1: default sql_mode -> LIKE pushdown on a case-sensitive column treats '\' as LIKE escape (wrong rows).
# Phase 2: server started with NO_BACKSLASH_ESCAPES -> table comment with '\' is stored doubled; tables with '_' in the name are invisible.
set -uo pipefail
run() { docker exec "$TRINO_CONTAINER" trino --output-format=TSV "$@" 2>&1 | head -2 | tr '\n' ' '; echo; }
NOPD=(--session allow_pushdown_into_connectors=false)
phase() {
  docker run -d --name a7-mysql --network trino-repro-net --memory 1g -e MYSQL_ROOT_PASSWORD=x mysql:8.0.33 --innodb-buffer-pool-size=64M "$@"
  until docker logs a7-mysql 2>&1 | grep -q "ready for connections.*port: 3306"; do sleep 3; done
  docker exec a7-mysql mysql -uroot -px -N -e "SELECT @@sql_mode; CREATE DATABASE a7_db; CREATE TABLE a7_db.a7like (id int, v varchar(10) COLLATE utf8mb4_bin);" 2>/dev/null
  docker exec "$TRINO_CONTAINER" trino --execute "CREATE CATALOG a7_mysql USING mysql WITH (\"connection-url\" = 'jdbc:mysql://a7-mysql:3306', \"connection-user\" = 'root', \"connection-password\" = 'x')"
  docker exec "$TRINO_CONTAINER" trino --execute "INSERT INTO a7_mysql.a7_db.a7like VALUES (1, 'a\b'), (2, 'ab'), (3, 'a%b'), (4, 'a_b')"
  for q in "SELECT 'v LIKE ''%a\%b%''', array_agg(id ORDER BY id) FROM a7_mysql.a7_db.a7like WHERE v LIKE '%a\%b%'" \
           "SELECT 'v LIKE ''%\_%''', array_agg(id ORDER BY id) FROM a7_mysql.a7_db.a7like WHERE v LIKE '%\_%'"; do
    echo "pushdown:    $(run --execute "$q")"
    echo "no pushdown: $(run "${NOPD[@]}" --execute "$q")"
  done
  docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE a7_mysql.a7_db.a7_cmt (c1 int) COMMENT 'a\bc'"
  echo "stored comment (hex; expected 615C6263 = a\\bc): $(docker exec a7-mysql mysql -uroot -px -N -e "SELECT HEX(table_comment) FROM information_schema.tables WHERE table_schema='a7_db' AND table_name='a7_cmt'" 2>/dev/null)"
  run --execute "SELECT count(*) FROM a7_mysql.a7_db.a7_cmt"
  docker exec "$TRINO_CONTAINER" trino --execute "DROP CATALOG a7_mysql"
  docker rm -f a7-mysql
}
echo "== phase 1: default sql_mode"; phase
echo "== phase 2: NO_BACKSLASH_ESCAPES"; phase --sql-mode="STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,NO_BACKSLASH_ESCAPES"

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Repro for trinodb/trino#28146: ResultSet numeric getters silently wrap/saturate out-of-range values (trino-jdbc 484).
set -eu
D=/tmp/trino-repro/a9_jdbc; mkdir -p $D
[ -f "$TRINO_JDBC_JAR" ] || { mkdir -p "$(dirname "$TRINO_JDBC_JAR")"; curl -sSf -o "$TRINO_JDBC_JAR" https://repo1.maven.org/maven2/io/trino/trino-jdbc/484/trino-jdbc-484.jar; }
java -Dtrino.url="$TRINO_URL" -cp "$TRINO_JDBC_JAR" $REPROS/28146.java | sed 's/ | /\n    /g'

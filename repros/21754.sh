#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Generates the files, runs 21754.sql on trino-repro (484), and the same queries on a throwaway Trino 435 container.
set -u
HERE=$(cd "$(dirname "$0")" && pwd); DATA=/tmp/trino-repro/data/a5_p21754
mkdir -p "$DATA"/flat "$DATA"/ints "$DATA"/t
docker run --rm --name a5-pyarrow --memory 1g -v "$DATA":/out -v "$HERE":/scripts:ro python:3.12-slim \
  sh -c 'pip install -q pyarrow==19.0.1 >/dev/null 2>&1 && python -I /scripts/a5_21754_gen.py'
echo "== Trino 484"; docker exec -i "$TRINO_CONTAINER" trino --output-format=CSV < "$HERE/21754.sql" 2>&1 | grep -v -e WARNING -e jline
if [ "${RUN_435:-1}" = 1 ]; then
  CAT=$(mktemp -d); printf 'connector.name=hive\nhive.metastore=file\nhive.metastore.catalog.dir=file:///tmp/a5_ms\n' > "$CAT/a5hive.properties"
  docker run -d --name a5-trino435 --memory 1800m -v "$DATA":/data/a5_p21754:ro -v "$CAT/a5hive.properties":/etc/trino/catalog/a5hive.properties:ro trinodb/trino:435 >/dev/null
  for _ in $(seq 1 60); do sleep 3; docker exec a5-trino435 trino --execute "SELECT 1" >/dev/null 2>&1 && break; done
  echo "== Trino 435"; docker exec -i a5-trino435 trino --output-format=CSV < "$HERE/21754_435.sql" 2>&1 | grep -v -e WARNING -e jline
  docker rm -f a5-trino435 >/dev/null; rm -rf "$CAT"
fi
rm -rf "$DATA"

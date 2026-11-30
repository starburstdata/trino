#!/usr/bin/env bash
# Start a single-node Trino with the catalogs the repros expect.
# Usage: env/start-trino.sh [container-name] [image] [host-port]
set -eu
name=${1:-trino-repro}; image=${2:-trinodb/trino:484}; port=${3:-18080}
here=$(cd "$(dirname "$0")" && pwd)
# Each container gets its own copy of the catalogs, because CREATE CATALOG writes into this directory.
catalogs=/tmp/trino-repro/catalog-$name
mkdir -p /tmp/trino-repro/data "$catalogs"
chmod 777 /tmp/trino-repro/data
cp "$here"/catalog/*.properties "$catalogs"/
docker network inspect trino-repro-net >/dev/null 2>&1 || docker network create trino-repro-net >/dev/null
docker run -d --name "$name" --network trino-repro-net --memory "${TRINO_MEMORY:-5g}" -e CATALOG_MANAGEMENT=dynamic -p "$port":8080 \
  -v "$catalogs":/etc/trino/catalog -v /tmp/trino-repro/data:/data "$image" >/dev/null
until docker exec "$name" trino --execute "SELECT 1" >/dev/null 2>&1; do sleep 3; done
echo "$name ($image) ready on localhost:$port"

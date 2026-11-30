#!/usr/bin/env bash
# Run repros against one Trino and save each output to results/<label>/<file>.out.
# Usage: run.sh <label> <repro-file>...
# Target Trino comes from env/defaults.sh (TRINO_CONTAINER, TRINO_IMAGE, TRINO_URL, TRINO_HTTP, TRINO_JDBC_JAR).
. "$(cd "$(dirname "$0")" && pwd)/env/defaults.sh"
label=$1; shift
out=$(cd "$(dirname "$0")" && pwd)/results/$label
mkdir -p "$out"
for f in "$@"; do
  f=$(basename "$f")
  case $f in
    *.sql) timeout 1800 docker exec -i "$TRINO_CONTAINER" trino --output-format=ALIGNED --ignore-errors < "$REPROS/$f" ;;
    *.sh) timeout 1800 bash "$REPROS/$f" ;;
  esac > "$out/$f.out" 2>&1
  echo "exit=$?" >> "$out/$f.out"
  # Query ids differ on every run; mask them so outputs diff cleanly across versions.
  perl -pi -e 's/\b\d{8}_\d{6}_\d{5}_[a-z0-9]{5}\b/<query-id>/g' "$out/$f.out"
done

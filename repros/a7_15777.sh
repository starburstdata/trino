#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
S=(--session a7_pg.unsupported_type_handling=CONVERT_TO_VARCHAR --session a7_pg.array_mapping=AS_ARRAY)
docker exec "$TRINO_CONTAINER" trino --output-format=TSV "${S[@]}" --execute "DESC a7_pg.a7_s.a7_unsup; SELECT * FROM a7_pg.a7_s.a7_unsup ORDER BY 1" 2>&1 | head
ok=0; fail=0
for i in $(seq 1 ${1:-15}); do
  out=$(docker exec "$TRINO_CONTAINER" trino "${S[@]}" --execute "INSERT INTO a7_pg.a7_s.a7_unsup (key, unsupported_column) VALUES ('4', '{\"\\\\x62696e6172792076616c7565\"}')" 2>&1)
  if grep -q "not supported for INSERT" <<<"$out"; then fail=$((fail+1)); else ok=$((ok+1)); head -2 <<<"$out"; fi
done
echo "rejected=$fail unexpected=$ok"; head -1 <<<"$out"

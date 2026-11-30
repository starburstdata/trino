#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# Usage: bash $REPROS/22278.sh
D=/tmp/trino-repro/data
T="docker exec -i "$TRINO_CONTAINER" trino --output-format=ALIGNED"
mkdir -p $D/a6_json_hive $D/a6_json_openx $D/a6_regex
printf '{"alphabet":"abc"}\n{"alphabet":"12"}\n' > $D/a6_json_hive/data.json
cp $D/a6_json_hive/data.json $D/a6_json_openx/data.json
printf 'abc\n12\n' > $D/a6_regex/data.txt
chmod -R a+rwx $D/a6_json_hive $D/a6_json_openx $D/a6_regex
$T < $REPROS/22278.sql
# Hive JSON (org.apache.hive.hcatalog.data.JsonSerDe) native reader: fails loudly (same as Hive's Jackson getIntValue)
$T --debug --execute "SELECT * FROM hive.a6_s22278.json_hive" 2>&1 | grep -E "failed|Caused by" | head -3
$T --execute "DROP TABLE hive.a6_s22278.json_hive; DROP TABLE hive.a6_s22278.json_openx; DROP TABLE hive.a6_s22278.regex_t; DROP SCHEMA hive.a6_s22278"
rm -rf $D/a6_json_hive $D/a6_json_openx $D/a6_regex
# Other types: Hive JSON fails (Hive-compatible; decimal -> NULL like HiveDecimal.create), OpenX returns NULL for all.
D=/tmp/trino-repro/data/a6_json_edge; mkdir -p $D/d $D/ts $D/dec $D/ovf
echo '{"v":"abc"}' > $D/d/x.json; echo '{"v":"abc"}' > $D/ts/x.json; echo '{"v":"abc"}' > $D/dec/x.json; echo '{"v":99999999999}' > $D/ovf/x.json; chmod -R a+rwx $D
docker exec "$TRINO_CONTAINER" trino --execute "CREATE SCHEMA IF NOT EXISTS hive.a6_sjson" >/dev/null
for spec in "d:date" "ts:timestamp" "dec:decimal(10,2)" "ovf:integer"; do n=${spec%%:*}; ty=${spec#*:}
  for fmt in JSON OPENX_JSON; do
    docker exec "$TRINO_CONTAINER" trino --execute "CREATE TABLE hive.a6_sjson.t_${n}_$fmt (v $ty) WITH (format='$fmt', external_location='local:///data/a6_json_edge/$n/')" >/dev/null 2>&1
    echo "$fmt $ty -> $(docker exec "$TRINO_CONTAINER" trino --execute "SELECT coalesce(CAST(v AS varchar), '<NULL>') FROM hive.a6_sjson.t_${n}_$fmt" 2>&1 | head -1 | cut -c1-90)"
    docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE hive.a6_sjson.t_${n}_$fmt" >/dev/null 2>&1
  done
done
docker exec "$TRINO_CONTAINER" trino --execute "DROP SCHEMA hive.a6_sjson" >/dev/null; rm -rf $D

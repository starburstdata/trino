#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #18099: Hive view containing substr(x, 0, n). Hive treats pos 0 as 1 -> '12'.
# Hive views are planted directly into a private file metastore (same JSON a Hive-created VIRTUAL_VIEW maps to).
D=/tmp/trino-repro/data/a6_fsms
T="docker exec -i "$TRINO_CONTAINER" trino --output-format=ALIGNED"
mkdir -p $D && chmod a+rwx $D
$T --execute "CREATE CATALOG a6_hv USING hive WITH (\"hive.metastore\"='file', \"hive.metastore.version-compatibility\"='UNSAFE_ASSUME_COMPATIBILITY', \"hive.metastore.catalog.dir\"='local:///data/a6_fsms', \"fs.local.enabled\"='true', \"local.location\"='/', \"hive.hive-views.enabled\"='true')"
$T --execute "CREATE SCHEMA a6_hv.a6_s18099"
for p in 0 1; do
  mkdir -p $D/a6_s18099/hview_$p
  cat > $D/a6_s18099/hview_$p/.trinoSchema <<JSON
{"writerVersion":"484","owner":"trino","tableType":"VIRTUAL_VIEW","dataColumns":[{"name":"a","type":"string","properties":{}}],"partitionColumns":[],"parameters":{"transient_lastDdlTime":"1700000000"},"originalStorageFormat":{},"serdeParameters":{},"viewOriginalText":"select substr('123', $p, 2) as a","viewExpandedText":"select substr('123', $p, 2) as \`a\`","columnStatistics":{}}
JSON
done
chmod -R a+rwx $D
echo "-- Coral translation (default): expect '12' for both"
$T --execute "SELECT '0' p, a, length(a) len FROM a6_hv.a6_s18099.hview_0 UNION ALL SELECT '1', a, length(a) FROM a6_hv.a6_s18099.hview_1"
echo "-- Legacy (pass-through) translation, opt-in: Trino substr semantics"
$T --session a6_hv.hive_views_legacy_translation=true --execute "SELECT '0' p, a, length(a) len FROM a6_hv.a6_s18099.hview_0 UNION ALL SELECT '1', a, length(a) FROM a6_hv.a6_s18099.hview_1"
# cleanup
rm -rf $D/a6_s18099/hview_0 $D/a6_s18099/hview_1
$T --execute "DROP SCHEMA a6_hv.a6_s18099" ; $T --execute "DROP CATALOG a6_hv"
rm -rf $D

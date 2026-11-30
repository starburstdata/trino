#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #14745: concurrent ALTER TABLE ADD COLUMN on a Hive table backed by a real HMS (Hive 3.1.3 metastore).
# Prereq: container a6-hive running a Hive 3.1.3 metastore on trino-repro-net, and catalog a6_hms:
#   CREATE CATALOG a6_hms USING hive WITH ("hive.metastore.uri"='thrift://a6-hive:9083', "fs.local.enabled"='true',
#     "local.location"='/', "hive.temporary-staging-directory-enabled"='false')
# Contrast: the same against the file metastore catalog `hive` (synchronized in one JVM).
R="python3 -I $REPROS/a6_trino_rest.py"
ROUNDS=${ROUNDS:-5}
for cat in ${HMS_CATALOG:-a6_hms} hive; do
  if [ $cat != hive ]; then mkdir -p /tmp/trino-repro/data/a6_hive/warehouse/a6_s14745.db; chmod a+rwx /tmp/trino-repro/data/a6_hive/warehouse/a6_s14745.db; loc="WITH (location = 'file:///data/a6_hive/warehouse/a6_s14745.db')"; else loc=""; fi
  $R run "CREATE SCHEMA IF NOT EXISTS $cat.a6_s14745 $loc" >/dev/null
  lost=0
  for r in $(seq 1 $ROUNDS); do
    t=$cat.a6_s14745.t_$r
    $R run "CREATE TABLE $t (col integer) WITH (format='ORC')" >/dev/null
    out=$($R concurrent "ALTER TABLE $t ADD COLUMN col0 integer" "ALTER TABLE $t ADD COLUMN col1 integer" "ALTER TABLE $t ADD COLUMN col2 integer" "ALTER TABLE $t ADD COLUMN col3 integer")
    ok=$(echo "$out" | grep -c "^OK")
    cols=$($R run "SELECT count(*) FROM $cat.information_schema.columns WHERE table_schema='a6_s14745' AND table_name='t_$r'")
    echo "$cat round $r: ALTERs reported OK=$ok/4, columns now=$cols (expected $((1+ok)))  $( $R run "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ',') FROM $cat.information_schema.columns WHERE table_schema='a6_s14745' AND table_name='t_$r'")"
    [ "$cols" -lt $((1+ok)) ] && lost=$((lost+1))
    $R run "DROP TABLE $t" >/dev/null
  done
  echo "$cat: rounds with lost columns = $lost/$ROUNDS"
  $R run "DROP SCHEMA $cat.a6_s14745" >/dev/null
done

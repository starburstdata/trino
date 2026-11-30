#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #15913: product behaviour behind BaseTestHiveOnDataLake.testInsertOverwriteNonPartitionedTable.
# On S3 Trino cannot stage (createTemporaryDirectory -> empty), so writes go DIRECT_TO_TARGET_EXISTING_DIRECTORY and
# INSERT with insert_existing_partitions_behavior=OVERWRITE into an unpartitioned table must fail.
# Emulated with staging disabled, same caching config as the test, real HMS (a6-hive) and file metastore.
P=$REPROS/a6_trino_rest.py
R() { python3 -I $P run "$1"; }
N=${N:-40}
R "CREATE CATALOG a6_ow USING hive WITH (\"hive.metastore.uri\"='thrift://a6-hive:9083', \"fs.hadoop.enabled\"='true', \"hive.insert-existing-partitions-behavior\"='OVERWRITE', \"hive.non-managed-table-writes-enabled\"='true', \"hive.temporary-staging-directory-enabled\"='false', \"hive.metastore-cache-ttl\"='1d', \"hive.metastore-refresh-interval\"='1d')" >/dev/null
R "CREATE SCHEMA a6_ow.a6_s15913 WITH (location = 'file:///data/a6_hive/warehouse/a6_s15913.db')" >/dev/null
ok=0; other=0
for i in $(seq 1 $N); do
  t=a6_ow.a6_s15913.nation_$i
  R "CREATE TABLE $t (name varchar(25), comment varchar(152), nationkey bigint, regionkey bigint)" >/dev/null
  out=$(R "INSERT INTO $t SELECT name, comment, nationkey, regionkey FROM tpch.tiny.nation")
  case "$out" in
    *"Overwriting unpartitioned table not supported when writing directly to target directory"*) ;;
    ERROR*) other=$((other+1)); echo "iteration $i unexpected error: $out" ;;
    *) ok=$((ok+1)); echo "iteration $i: INSERT unexpectedly succeeded ($out rows); count now $(R "SELECT count(*) FROM $t")" ;;
  esac
  R "DROP TABLE $t" >/dev/null
done
echo "INSERT unexpectedly succeeded: $ok/$N; other errors: $other"
R "DROP SCHEMA a6_ow.a6_s15913" >/dev/null
R "DROP CATALOG a6_ow" >/dev/null

#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #17382: stress the exact statement sequence of TestWriteToHiveTransactionalTableInTrino.testDeleteOnPartitionedTable
# against a real Hive 3.1.3 HMS (container a6-hive, see a6_hive_setup.sh) via catalog a6_hmsh (Hadoop FS, file: scheme).
P=$REPROS/a6_trino_rest.py
N=${N:-30}
R() { python3 -I $P run "$1"; }
R "CREATE SCHEMA IF NOT EXISTS a6_hmsh.a6_s17382 WITH (location = 'file:///data/a6_hive/warehouse/a6_s17382.db')" >/dev/null
T=a6_hmsh.a6_s17382.partitioned_transactional_delete
bad=0
for i in $(seq 1 $N); do
  R "DROP TABLE IF EXISTS $T" >/dev/null
  R "CREATE TABLE $T (column1 INT, column2 INT) WITH (transactional = true, format = 'ORC', partitioned_by = ARRAY['column2'])" >/dev/null
  R "INSERT INTO $T VALUES (11, 12), (111, 121)" >/dev/null
  a=$(R "SELECT count(*) FROM $T")
  R "DELETE FROM $T WHERE column2 = 121" >/dev/null
  b=$(R "SELECT count(*) FROM $T")
  if [ "$a" != 2 ] || [ "$b" != 1 ]; then bad=$((bad+1)); echo "iteration $i: after insert=$a (exp 2), after delete=$b (exp 1)"; fi
  R "DROP TABLE $T" >/dev/null
done
echo "sequential: $bad/$N iterations wrong"
# concurrent variant: several tables at once to add load on HMS txn APIs
bad=0
for i in $(seq 1 $((N/5))); do
  for j in 1 2 3 4; do R "CREATE TABLE ${T}_$j (column1 INT, column2 INT) WITH (transactional = true, format = 'ORC', partitioned_by = ARRAY['column2'])" >/dev/null; done
  python3 -I $P concurrent "INSERT INTO ${T}_1 VALUES (11, 12), (111, 121)" "INSERT INTO ${T}_2 VALUES (11, 12), (111, 121)" "INSERT INTO ${T}_3 VALUES (11, 12), (111, 121)" "INSERT INTO ${T}_4 VALUES (11, 12), (111, 121)" | grep -v "^OK" 
  for j in 1 2 3 4; do c=$(R "SELECT count(*) FROM ${T}_$j"); [ "$c" != 2 ] && { bad=$((bad+1)); echo "concurrent round $i table $j: $c rows (exp 2)"; }; R "DROP TABLE ${T}_$j" >/dev/null; done
done
echo "concurrent: $bad wrong tables"
R "DROP SCHEMA a6_hmsh.a6_s17382" >/dev/null

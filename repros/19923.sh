#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #19923 Delta table_changes duplicates rows for commits that have add + cdc actions but no remove
# Uses the Spark 3.2.4 / Delta 2.0.2 table attached to the issue.
set -u
T() { docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1; }
DL=/tmp/a5_dl19923; DATA=/tmp/trino-repro/data/a5_d19923
mkdir -p "$DL" "$DATA"
[ -f "$DL/people2_delta.tgz" ] || curl -sSL -o "$DL/people2_delta.tgz" https://github.com/trinodb/trino/files/13502436/people2_delta.tgz
tar -xf "$DL/people2_delta.tgz" -C "$DATA"

T "CREATE CATALOG a5_delta USING delta_lake WITH (\"hive.metastore\" = 'file', \"hive.metastore.catalog.dir\" = 'local:///data/a5_d19923/metastore', \"fs.local.enabled\" = 'true', \"local.location\" = '/', \"delta.register-table-procedure.enabled\" = 'true')" >/dev/null
T "CREATE SCHEMA a5_delta.a5_s19923 WITH (location = 'local:///data/a5_d19923/schema')" >/dev/null
T "CALL a5_delta.system.register_table(schema_name => 'a5_s19923', table_name => 'people2', table_location => 'local:///data/a5_d19923/people2')" >/dev/null

# Commit 6 is an insert-only Spark MERGE: one 'add' (Bobby, Jimmy) + one 'cdc' file with the same 2 inserts, no 'remove'.
# Expected (Delta CDF spec: a version with cdc actions is read exclusively from its cdc files): 2 rows.
T "SELECT first_name, age, _change_type, _commit_version FROM TABLE(a5_delta.system.table_changes('a5_s19923', 'people2', 5)) WHERE _commit_version = 6 ORDER BY 1"
# Per-version row counts over the whole history
T "SELECT _commit_version, _change_type, count(*) FROM TABLE(a5_delta.system.table_changes('a5_s19923', 'people2')) GROUP BY 1, 2 ORDER BY 1, 2"

T "DROP TABLE a5_delta.a5_s19923.people2" >/dev/null 
T "DROP SCHEMA a5_delta.a5_s19923" >/dev/null
T "DROP CATALOG a5_delta" >/dev/null
rm -rf "$DATA" "$DL"

#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #4455: REVOKE [GRANT OPTION FOR] semantics in Hive sql-standard security with the file metastore.
# Docs (sql/revoke.md): GRANT OPTION FOR removes only the grant option; plain REVOKE removes both.
T() { local u=$1; shift; docker exec "$TRINO_CONTAINER" trino --user "$u" --output-format=TSV --execute "$*" 2>&1 | sed 's/^Query [^ ]* failed: /ERROR: /' | grep -v '^SET ROLE$' | head -4; }
ADM="SET ROLE admin IN a4_hive;"
mkdir -p /tmp/trino-repro/data/a4_hive
T admin "CREATE CATALOG a4_hive USING hive WITH (\"hive.metastore\" = 'file', \"hive.metastore.catalog.dir\" = 'local:///data/a4_hive', \"fs.local.enabled\" = 'true', \"local.location\" = '/', \"hive.security\" = 'sql-standard', \"hive.non-managed-table-writes-enabled\" = 'true', \"hive.temporary-staging-directory-enabled\" = 'false')"
T admin "$ADM CREATE SCHEMA a4_hive.a4_s4455"
T admin "$ADM CREATE TABLE a4_hive.a4_s4455.t AS SELECT 1 AS x"
show() { echo "-- $1 privileges:"; T admin "$ADM SELECT grantee, privilege_type, is_grantable FROM a4_hive.information_schema.table_privileges WHERE table_schema = 'a4_s4455' AND grantee IN ('bob','carol') ORDER BY 1, 2"; }
T admin "$ADM GRANT SELECT ON a4_hive.a4_s4455.t TO USER bob WITH GRANT OPTION"
T admin "$ADM GRANT SELECT ON a4_hive.a4_s4455.t TO USER carol WITH GRANT OPTION"
show "after GRANT ... WITH GRANT OPTION"
echo "== Case A: REVOKE GRANT OPTION FOR SELECT FROM bob (expected: bob keeps SELECT, is_grantable NO)"
T admin "$ADM REVOKE GRANT OPTION FOR SELECT ON a4_hive.a4_s4455.t FROM USER bob"
echo "== Case B: plain REVOKE SELECT FROM carol (expected: carol loses SELECT and grant option)"
T admin "$ADM REVOKE SELECT ON a4_hive.a4_s4455.t FROM USER carol"
show "after revokes"
echo "-- bob SELECT:";   T bob   "SELECT count(*) FROM a4_hive.a4_s4455.t"
echo "-- carol SELECT:"; T carol "SELECT count(*) FROM a4_hive.a4_s4455.t"
echo "== Case C: plain REVOKE again on carol, then GRANT without grant option + REVOKE GRANT OPTION FOR"
T admin "$ADM GRANT INSERT ON a4_hive.a4_s4455.t TO USER carol"
T admin "$ADM REVOKE GRANT OPTION FOR INSERT ON a4_hive.a4_s4455.t FROM USER carol"
show "after GRANT INSERT (no grant option) + REVOKE GRANT OPTION FOR INSERT (carol's SELECT also vanished: GRANT overwrote it)"
echo "== Case D: GRANT SELECT then GRANT INSERT to dave (expected: dave has SELECT and INSERT)"
T admin "$ADM GRANT SELECT ON a4_hive.a4_s4455.t TO USER dave"
T admin "$ADM GRANT INSERT ON a4_hive.a4_s4455.t TO USER dave"
T admin "$ADM SELECT grantee, privilege_type, is_grantable FROM a4_hive.information_schema.table_privileges WHERE table_schema = 'a4_s4455' AND grantee = 'dave' ORDER BY 1, 2"
# cleanup
T admin "$ADM DROP TABLE a4_hive.a4_s4455.t"
T admin "$ADM DROP SCHEMA a4_hive.a4_s4455"
T admin "DROP CATALOG a4_hive"
rm -rf /tmp/trino-repro/data/a4_hive

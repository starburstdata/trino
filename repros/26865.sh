#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #26865: ORC files whose footer says Calendar=JULIAN_GREGORIAN (Hive 4 default) are read as proleptic Gregorian.
# Prereq: bash a6_hive_setup.sh start apache/hive:4.0.1
# (With apache/hive:3.1.3 the same script shows no problem: Hive 3.1 writes proleptic days and no calendar entry.)
cat > /tmp/a6_26865.sql <<'SQL'
create database a6_h26865 location 'file:///data/a6_hive/warehouse/a6_h26865.db';
create external table a6_h26865.t (date_col date, tmst_col timestamp) stored as orc location 'file:///data/a6_hive/warehouse/a6_h26865.db/t';
insert into a6_h26865.t values ('0001-01-01', '0001-01-01 01:01:01.123'), ('1000-06-15', '1000-06-15 12:00:00.000'), ('1582-10-04', '1582-10-04 01:01:01.123'), ('1582-11-01', '1582-11-01 01:01:01.123'), ('2020-01-01', '2020-01-01 12:34:56.123');
select * from a6_h26865.t;
SQL
docker cp /tmp/a6_26865.sql a6-hive:/tmp/a6_26865.sql
echo "-- Hive:"; docker exec a6-hive beeline -u jdbc:hive2://localhost:10000/ --silent=true -f /tmp/a6_26865.sql 2>/dev/null | grep '^|'
echo "-- ORC footer:"; docker exec a6-hive bash -c 'hive --skiphadoopversion --skiphbasecp --orcfiledump /data/a6_hive/warehouse/a6_h26865.db/t/000000_0 2>/dev/null | grep -E "File Version|Calendar"'
echo "-- Trino 484:"
docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "SELECT date_col, tmst_col FROM a6_hmsh.a6_h26865.t ORDER BY tmst_col"
docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "SELECT count(*) FILTER (WHERE date_col = DATE '0001-01-01') eq_0001_01_01, count(*) FILTER (WHERE date_col = DATE '1582-10-04') eq_1582_10_04 FROM a6_hmsh.a6_h26865.t"
# cleanup (external table: drop metadata then files)
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a6_hmsh.a6_h26865.t"; docker exec "$TRINO_CONTAINER" trino --execute "DROP SCHEMA a6_hmsh.a6_h26865"
rm -rf /tmp/trino-repro/data/a6_hive/warehouse/a6_h26865.db

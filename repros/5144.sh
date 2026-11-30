#!/bin/bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #5144: Avro timestamps written by Hive 3.1 (HS2 JVM in Asia/Kathmandu) read by Trino 484.
# Prereq: bash a6_hive_setup.sh start apache/hive:3.1.3
cat > /tmp/a6_5144.sql <<'SQL'
create database a6_h5144 location 'file:///data/a6_hive/warehouse/a6_h5144.db';
create table a6_h5144.test_avro (id int, ts timestamp) stored as avro;
insert into a6_h5144.test_avro values (1, '2020-01-01 12:34:56.123'), (2, '1900-01-01 00:00:00.000');
select * from a6_h5144.test_avro order by id;
SQL
docker cp /tmp/a6_5144.sql a6-hive:/tmp/a6_5144.sql
echo "-- Hive 3.1.3:"; docker exec a6-hive beeline -u jdbc:hive2://localhost:10000/ --silent=true -f /tmp/a6_5144.sql 2>/dev/null | grep '^|'
echo "-- Avro file metadata:"; strings /tmp/trino-repro/data/a6_hive/warehouse/a6_h5144.db/test_avro/000000_0 | grep -A1 writer.time.zone
echo "-- Trino 484:"; docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "SELECT * FROM a6_hmsh.a6_h5144.test_avro ORDER BY id"
docker exec "$TRINO_CONTAINER" trino --execute "DROP TABLE a6_hmsh.a6_h5144.test_avro"; docker exec "$TRINO_CONTAINER" trino --execute "DROP SCHEMA a6_hmsh.a6_h5144"

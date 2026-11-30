#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #17812 CREATE TABLE with duplicate row field names is accepted; INSERT silently overwrites the first field.
. "$(dirname "$0")/a8_mongo_common.sh"
mongo_up
T "CREATE SCHEMA IF NOT EXISTS a8_mongo.a8_db"
T "CREATE TABLE a8_mongo.a8_db.a8_t17812 (a row(a int, a int, c int))"
T "INSERT INTO a8_mongo.a8_db.a8_t17812 SELECT row(1,2,3)"
T "SELECT * FROM a8_mongo.a8_db.a8_t17812"     # expected {a=1, a=2, c=3} or a CREATE TABLE error; actual {a=2, a=2, c=3}
echo "mongo> stored document:"
docker exec a8-mongo mongosh --quiet --eval 'db.getSiblingDB("a8_db").a8_t17812.find({}, {_id:0}).toArray()'
mongo_down

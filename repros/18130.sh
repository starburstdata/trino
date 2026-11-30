#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #18130 (x IS NULL OR x IN (..)) AND (y IS NULL OR y IN (..)) pushed to MongoDB.
. "$(dirname "$0")/a8_mongo_common.sh"
mongo_up
T "CREATE SCHEMA IF NOT EXISTS a8_mongo.a8_db"
T "CREATE TABLE a8_mongo.a8_db.a8_t18130 (id INT, genre VARCHAR, class VARCHAR)"
T "INSERT INTO a8_mongo.a8_db.a8_t18130 VALUES (1, 'Male', 'A'), (2, 'Female', 'B'), (3, 'Female', NULL), (4, NULL, 'B')"
Q="SELECT * FROM a8_mongo.a8_db.a8_t18130 WHERE (genre IS NULL OR genre IN ('Female')) AND (class IS NULL OR class IN ('A')) ORDER BY id"
T "$Q"                                                            # expected: only id 3
T "SET SESSION allow_pushdown_into_connectors = false; $Q"         # reference
T "EXPLAIN $Q" | grep -E "TableScan|ScanFilter"                   # predicate fully pushed (constraint on [class, genre])
mongo_down

#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #32459 MongoDB DELETE uses the collection's default collation, SELECT uses simple collation.
. "$(dirname "$0")/a8_mongo_common.sh"
mongo_up
seed() { M <<'JS' >/dev/null
db = db.getSiblingDB("a8_db");
db.a8_t32459.drop();
db.createCollection("a8_t32459", {collation: {locale: "en_US", strength: 2}});
db.a8_t32459.insertMany([{k: 1, v: "a"}, {k: 2, v: "A"}, {k: 3, v: "b"}]);
JS
}
seed
T "SELECT k, v FROM a8_mongo.a8_db.a8_t32459 WHERE v = 'a' ORDER BY k"   # expected: 1
T "DELETE FROM a8_mongo.a8_db.a8_t32459 WHERE v = 'a'"                    # expected: DELETE: 1 row
T "SELECT k, v FROM a8_mongo.a8_db.a8_t32459 ORDER BY k"                  # expected: 2|A, 3|b
seed
T "SELECT k, v FROM a8_mongo.a8_db.a8_t32459 WHERE v <> 'a' ORDER BY k"  # expected: 2|A, 3|b
T "DELETE FROM a8_mongo.a8_db.a8_t32459 WHERE v <> 'a'"                   # expected: DELETE: 2 rows
T "SELECT k, v FROM a8_mongo.a8_db.a8_t32459 ORDER BY k"                  # expected: 1|a
mongo_down

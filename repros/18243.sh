#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #18243 Selecting top-level "dotted.field" together with dereference dotted.field: dereference returns NULL.
. "$(dirname "$0")/a8_mongo_common.sh"
mongo_up
M <<'JS' >/dev/null
db = db.getSiblingDB("a8_db");
db.a8_t18243.drop();
db.a8_t18243.insertOne({_id: ObjectId("5126bbf64aed4daf9e2ab771"), "dotted.field": "foo", dotted: {field: "bar"}});
JS
T "SHOW COLUMNS FROM a8_mongo.a8_db.a8_t18243"
T "SELECT dotted.field FROM a8_mongo.a8_db.a8_t18243"                     # bar (correct)
T "SELECT \"dotted.field\" FROM a8_mongo.a8_db.a8_t18243"                 # NULL (known limitation, enshrined in testReadTopLevelDottedField)
T "SELECT \"dotted.field\", dotted.field FROM a8_mongo.a8_db.a8_t18243"   # expected: NULL, bar ; actual: NULL, NULL
T "EXPLAIN SELECT \"dotted.field\", dotted.field FROM a8_mongo.a8_db.a8_t18243" | grep -E "Output\\[|:=|TableScan"   # both outputs read one column handle
T "SET SESSION a8_mongo.projection_pushdown_enabled = false; SELECT \"dotted.field\", dotted.field FROM a8_mongo.a8_db.a8_t18243"  # fails: Path collision at dotted
mongo_down

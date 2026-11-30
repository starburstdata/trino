#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #21152: IN with a failing term fails or succeeds depending on whether it is evaluated by the
# interpreter (eager: all items evaluated) or by compiled code (constants checked first, non-constant
# items evaluated only when no constant matched). Each statement runs separately because the CLI
# stops at the first failure.
run() { echo ">> $1"; docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1 | grep -vE '^\s*$|^-+'; }
run "SELECT 3 IN (2, 4, 3, 5 / 0) AS constant"                                              # fails: Division by zero
run "SELECT IF(3 IN (2, 4, 3, 5 / 0), 1e0, x + x) AS in_if FROM (VALUES rand()) t(x)"       # returns 1.0 (issue)
run "SELECT x IN (2, 4, 3, 5 / 0) AS inlined_values FROM (VALUES 3) t(x)"                   # fails (VALUES inlined, interpreter)
run "CREATE SCHEMA IF NOT EXISTS memory.a1_s"
run "CREATE TABLE memory.a1_s.a1_t21152 AS SELECT * FROM (VALUES (3, 0), (7, 0)) t(x, y)"
run "SELECT x, x IN (2, 4, 3, 5 / y) AS r FROM memory.a1_s.a1_t21152 WHERE x = 3"          # true, no error
run "SELECT x, x IN (5 / y, 3) AS r FROM memory.a1_s.a1_t21152 WHERE x = 3"                # true, failing item listed first
run "SELECT x, x IN (2, 4, 3, 5 / y) AS r FROM memory.a1_s.a1_t21152 WHERE x = 7"          # fails: Division by zero
run "DROP TABLE memory.a1_s.a1_t21152"
run "DROP SCHEMA memory.a1_s"

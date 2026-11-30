-- #15334: index join with reduced index probe key (projection on index side).
-- NOT RUNNABLE on trino-repro: index joins need a connector implementing ConnectorIndexProvider.
-- In 484 only the Thrift connector (needs an external TrinoThriftService server) and the
-- test-only tpch "indexed" catalog (io.trino.testing.tpch.TpchIndexProvider) provide indexes.
-- The query below is the regression test AbstractTestIndexedQueries.testReducedIndexProjection
-- (added by PR #15335, Trino 405), executed by TestDistributedQueriesIndexed and
-- TestThriftDistributedQueriesIndexed against an H2 reference.
SELECT *
FROM lineitem l
INNER JOIN (
    SELECT orderkey, (orderkey + custkey) % 107 some_projection
    FROM orders
) o
ON l.orderkey = o.orderkey AND l.linenumber % 407 = o.some_projection;

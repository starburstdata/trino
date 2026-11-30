# Repros for open `correctness` issues in trinodb/trino

One repro per open issue labeled `correctness` (64 issues, as of 2026-11-30), each run against
Trino 484 and against master at `511d06523ad`. The captured output of every run is in
`results/484/` and `results/master/`; query ids are masked so the two diff cleanly.

## Running

```sh
env/start-trino.sh trino-repro trinodb/trino:484 18080   # Trino 484
./run.sh 484 32205.sql 32459.sh                           # writes results/484/<file>.out
```

To run against another build, start it under another name and point the scripts at it:

```sh
env/start-trino.sh trino-master trino:master 18081
TRINO_CONTAINER=trino-master TRINO_IMAGE=trino:master TRINO_URL=jdbc:trino://localhost:18081 \
TRINO_HTTP=http://localhost:18081 TRINO_JDBC_JAR=/path/to/trino-jdbc.jar ./run.sh master 32205.sql
```

- Catalogs: memory, tpch, and hive, iceberg and delta on a file metastore under `/tmp/trino-repro/data`
  (see `env/catalog`). Repros create other catalogs with `CREATE CATALOG`.
- `.sh` repros start the database they need on the Docker network `trino-repro-net` and remove it at the end.
- The Hive-metastore repros (#5144, #14745, #15913, #17382, #26865) need
  `repros/a6_hive_setup.sh start apache/hive:3.1.3` first (`apache/hive:4.0.1` for #26865).
- #15367 reads a Trino checkout: set `TRINO_SRC`.
- Defaults for all variables are in `env/defaults.sh`.

## Results

Verdict on 484: **Silent** = wrong rows or wrong data with no error; **Error** = the bug surfaces as a failure.
Master: **Same** = the same result as on 484.

| Issue | 484 | Master `511d06523ad` | Repro |
|---|---|---|---|
| [#32480](https://github.com/trinodb/trino/issues/32480) `= ALL` / `<> ANY` with ROW/ARRAY containing NULL | Silent | Same | [32480.sql](repros/32480.sql), [PostgreSQL reference](repros/a1_pg_reference.sql) |
| [#32459](https://github.com/trinodb/trino/issues/32459) MongoDB DELETE ignores collection collation | Silent | Same | [32459.sh](repros/32459.sh) |
| [#32384](https://github.com/trinodb/trino/issues/32384) `= ALL` / `<> ANY` with NULL operand | Silent | Same | [32384.sql](repros/32384.sql) |
| [#32328](https://github.com/trinodb/trino/issues/32328) Hive bucketing on -0.0 / 0.0 | Silent | Same | [32328.sql](repros/32328.sql) (pruning), [32328_join.sh](repros/32328_join.sh) (2-node join) |
| [#32256](https://github.com/trinodb/trino/issues/32256) Ignite LIKE with backslash | Silent | Same | [a7_32256.sh](repros/a7_32256.sh) |
| [#32247](https://github.com/trinodb/trino/issues/32247) Elasticsearch/OpenSearch LIKE ESCAPE '\' | Silent | Same | [32247.sh](repros/32247.sh) |
| [#32205](https://github.com/trinodb/trino/issues/32205) FETCH FIRST WITH TIES drops ORDER BY | Silent | Same | [32205.sql](repros/32205.sql) |
| [#32158](https://github.com/trinodb/trino/issues/32158) Iceberg nested ADD COLUMN ignores DEFAULT | Silent | Same | [32158.sql](repros/32158.sql) |
| [#31399](https://github.com/trinodb/trino/issues/31399) Iceberg equality deletes with extra columns | Silent | Same | [31399.sh](repros/31399.sh) |
| [#31191](https://github.com/trinodb/trino/issues/31191) cast properties from `canCoerce` | Silent | Partly: cast comparisons now correct by default because of `function_preimages_enabled` (d2b05015155), wrong again with it off; correlated `LIMIT 1` still wrong | [31191.sql](repros/31191.sql) |
| [#31072](https://github.com/trinodb/trino/issues/31072) concurrent MERGE on partitioned Iceberg | Silent | Same | [31072.sh](repros/31072.sh) |
| [#30779](https://github.com/trinodb/trino/issues/30779) UnwrapCastInComparison under LEGACY coercion | Silent | Partly: same as #31191 | [30779.sql](repros/30779.sql) |
| [#28763](https://github.com/trinodb/trino/issues/28763) overload selection | Not correctness | Same | [28763.sql](repros/28763.sql) |
| [#28370](https://github.com/trinodb/trino/issues/28370) ORDER BY OFFSET LIMIT order with TopN pushdown | Silent | Same | [28370.sh](repros/28370.sh) |
| [#28146](https://github.com/trinodb/trino/issues/28146) JDBC ResultSet numeric truncation | Silent | Same (master driver) | [28146.sh](repros/28146.sh) |
| [#26865](https://github.com/trinodb/trino/issues/26865) ORC CalendarType ignored | Silent | Same | [26865.sh](repros/26865.sh) |
| [#26257](https://github.com/trinodb/trino/issues/26257) IS NOT DISTINCT FROM join with dynamic filtering | Silent | Same | [26257.sql](repros/26257.sql) |
| [#26039](https://github.com/trinodb/trino/issues/26039) OpenSearch nested mapping filter | Silent | Same | [26039.sh](repros/26039.sh) |
| [#25943](https://github.com/trinodb/trino/issues/25943) no rows on JOIN with dynamic filters | Silent | Same | [25943.sql](repros/25943.sql) |
| [#24760](https://github.com/trinodb/trino/issues/24760) duplicate of #17208 | Silent | Same | [24760.sql](repros/24760.sql) |
| [#22691](https://github.com/trinodb/trino/issues/22691) GROUP BY non-deterministic function | Silent | Same | [22691.sql](repros/22691.sql) |
| [#22278](https://github.com/trinodb/trino/issues/22278) OpenX JSON turns parse errors into NULL | Silent | Same | [22278.sh](repros/22278.sh) |
| [#21922](https://github.com/trinodb/trino/issues/21922) PostgreSQL NaN pushdown | Silent | Partly: comparisons with constants fixed (#31330); column-to-column still wrong | [a7_21922.sh](repros/a7_21922.sh) |
| [#21754](https://github.com/trinodb/trino/issues/21754) Parquet float statistics | Fixed in 436 | Same | [21754.sh](repros/21754.sh) |
| [#21152](https://github.com/trinodb/trino/issues/21152) IN with failing term | Not correctness | Same | [21152.sh](repros/21152.sh) |
| [#20830](https://github.com/trinodb/trino/issues/20830) correlated aggregation with spill | Silent | Same | [20830.sql](repros/20830.sql) |
| [#20807](https://github.com/trinodb/trino/issues/20807) Hive DROP COLUMN shifts columns | Silent | Same | [20807.sql](repros/20807.sql) |
| [#20234](https://github.com/trinodb/trino/issues/20234) Oracle varchar range pushdown | Silent | Same | [a7_20234.sh](repros/a7_20234.sh) |
| [#19923](https://github.com/trinodb/trino/issues/19923) Delta table_changes duplicates | Silent | Same | [19923.sh](repros/19923.sh) |
| [#19472](https://github.com/trinodb/trino/issues/19472) non-deterministic array functions deduped | Fixed in 453 | Same | [19472.sql](repros/19472.sql) |
| [#19444](https://github.com/trinodb/trino/issues/19444) IS NULL for row of nulls | Silent | Same | [19444.sql](repros/19444.sql) |
| [#19138](https://github.com/trinodb/trino/issues/19138) ClickHouse double pushdown | Not a bug | Same verdict; see "Found on master" | [a7_19138.sh](repros/a7_19138.sh) |
| [#18413](https://github.com/trinodb/trino/issues/18413) PostgreSQL/SQL Server LIKE pushdown | Silent (PostgreSQL) | Same (LIKE is now pushed with `ESCAPE ''`; result unchanged) | [a7_18413.sh](repros/a7_18413.sh), [SQL Server](repros/a7_18413_sqlserver.sh) |
| [#18243](https://github.com/trinodb/trino/issues/18243) MongoDB dotted field next to dereference | Silent | Same | [18243.sh](repros/18243.sh) |
| [#18130](https://github.com/trinodb/trino/issues/18130) MongoDB filtering | Fixed in 430 | Same | [18130.sh](repros/18130.sh) |
| [#18099](https://github.com/trinodb/trino/issues/18099) Hive view with `substr` | Fixed in 467 | Same | [18099.sh](repros/18099.sh) |
| [#17812](https://github.com/trinodb/trino/issues/17812) MongoDB duplicate field names | Silent | Same | [17812.sh](repros/17812.sh) |
| [#17382](https://github.com/trinodb/trino/issues/17382) flaky transactional DELETE test | Not reproduced | Same | [17382.sh](repros/17382.sh) |
| [#17213](https://github.com/trinodb/trino/issues/17213) IN predicate umbrella | Silent | Same | [17213.sql](repros/17213.sql) |
| [#17209](https://github.com/trinodb/trino/issues/17209) correlated IN | Silent | Same | [17209.sql](repros/17209.sql) |
| [#17208](https://github.com/trinodb/trino/issues/17208) IN with identical indeterminate values | Silent | Same | [17208.sql](repros/17208.sql) |
| [#16433](https://github.com/trinodb/trino/issues/16433) DELETE target listed as input | Not correctness | Same | [16433.sh](repros/16433.sh) |
| [#15913](https://github.com/trinodb/trino/issues/15913) flaky INSERT OVERWRITE test | Not reproduced | Same | [15913.sh](repros/15913.sh) |
| [#15777](https://github.com/trinodb/trino/issues/15777) flaky PostgreSQL array test | Not reproduced | Same | [a7_15777.sh](repros/a7_15777.sh) |
| [#15367](https://github.com/trinodb/trino/issues/15367) Pinot smoke test empty result | Not correctness (code and CI analysis) | Same | [15367.sh](repros/15367.sh) |
| [#15334](https://github.com/trinodb/trino/issues/15334) index join | Fixed in 405 | Not run | [15334.sql](repros/15334.sql) (needs an index-capable connector) |
| [#14745](https://github.com/trinodb/trino/issues/14745) concurrent ADD COLUMN on HMS | Silent | Same | [14745.sh](repros/14745.sh) |
| [#14533](https://github.com/trinodb/trino/issues/14533) Elasticsearch `<>` filter | Not reproduced | Same | [14533.sh](repros/14533.sh) |
| [#14116](https://github.com/trinodb/trino/issues/14116) MySQL/MariaDB backslash escapes | Silent | Same | [a7_14116.sh](repros/a7_14116.sh) |
| [#11193](https://github.com/trinodb/trino/issues/11193) IN projection with indeterminate values | Silent | Same | [11193.sql](repros/11193.sql) |
| [#11001](https://github.com/trinodb/trino/issues/11001) Cassandra partition filtering | Fixed in 372–374 | Same | [11001.sh](repros/11001.sh) |
| [#10927](https://github.com/trinodb/trino/issues/10927) Cassandra decimal partition key | Silent | Same | [10927.sh](repros/10927.sh) |
| [#10788](https://github.com/trinodb/trino/issues/10788) JDBC "Query already begun" | Error; plus silent lost writes | Same (master driver) | [10788.sh](repros/10788.sh) |
| [#10208](https://github.com/trinodb/trino/issues/10208) negative dates in JDBC connectors | Fixed in 366–371 | Same | [a7_10208.sh](repros/a7_10208.sh) |
| [#10164](https://github.com/trinodb/trino/issues/10164) Pinot upsert duplicates | Silent | Same | [10164.sh](repros/10164.sh) |
| [#10118](https://github.com/trinodb/trino/issues/10118) varchar \|\| char | Fixed in 482 | Same | [10118.sql](repros/10118.sql) |
| [#9134](https://github.com/trinodb/trino/issues/9134) Pinot aggregation subquery | Fixed in 414 | Same | [9134.sh](repros/9134.sh) |
| [#9030](https://github.com/trinodb/trino/issues/9030) char vs long varchar | Fixed in 482 | Same | [9030.sql](repros/9030.sql) |
| [#8893](https://github.com/trinodb/trino/issues/8893) floatToRawIntBits ordering | Not a bug | Same | [8893.sql](repros/8893.sql) |
| [#7809](https://github.com/trinodb/trino/issues/7809) IN with ARRAY containing NULL | Silent | Same | [7809.sql](repros/7809.sql) |
| [#7798](https://github.com/trinodb/trino/issues/7798) IN with ROW containing NULL | Silent | Same | [7798.sql](repros/7798.sql) |
| [#5144](https://github.com/trinodb/trino/issues/5144) Avro timestamps from Hive 3.1 | Fixed in 420 | Same | [5144.sh](repros/5144.sh) |
| [#4455](https://github.com/trinodb/trino/issues/4455) REVOKE GRANT OPTION FOR | Not correctness (access control) | Same | [4455.sh](repros/4455.sh) |
| [#560](https://github.com/trinodb/trino/issues/560) IS DISTINCT semantics in array/map functions | Fixed in 421 | Same | [560.sh](repros/560.sh) |

Outputs for `<file>` are `results/484/<file>.out` and `results/master/<file>.out`.

## Found on master

The ClickHouse connector on master writes some doubles differently from 484. `INSERT ... VALUES (4, 2.225E-307)`
stores `0x0043FFD47E080F88` on master and the exact `0x0043FFD47E080F89` on 484, and `4.9E-324` is stored as `0.0`.
15,000 ordinary values round-trip exactly on both. Visible in `results/*/a7_19138.sh.out` (row 4).
The ClickHouse JDBC driver moved to 0.11.x after 484; that it causes this is unconfirmed.

## Notes

- Master was built from source and packaged with `core/docker/build.sh`. Its `node_version` reads
  `484-870-gebaa163` because of how the version is derived in a git worktree; the sources are `511d06523ad`.
- Repros for non-deterministic issues (#22691, #28370, #10164, the #32328 join) report hit rates or retry until
  the bug shows, so their output differs between runs.
- The flaky-test issues (#15777, #15913, #17382) replay the test's statements against a server; the tests
  themselves are not run.

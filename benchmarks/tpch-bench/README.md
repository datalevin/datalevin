# JCC-H Benchmark

Runs 22 analytical queries against Datalevin, SQLite, and PostgreSQL using the
same generated data and query parameters. JCC-H adds skew and correlations
across joins, so filtering dimension tables can change the frequency and fanout
seen later in a plan. The default workload uses both skewed data and the skewed
query parameters. [JCC-H paper](https://ir.cwi.nl/pub/27429)

This is a TPC-H-derived workload, not an audited TPC-H result. See the
[TPC fair-use rules](https://www.tpc.org/information/other/policy_fair_use5.asp).

## Setup

Run commands from this directory:

```bash
scripts/fetch-dbgen.sh
scripts/generate-data.sh 1
```

Scale factor 1 generates about 1 GB of data, including six million lineitems.
Use `0.01` for a quick check. The script builds a pinned JCC-H generator in
`dbgen-jcch/` and writes `.tbl` files, query SQL, and the matching parameter log
to `data/jcch/`. Set `TPCH_DATA_DIR` to use a different directory. All three
loaders read the same tables. [JCC-H generator](https://github.com/ldbc/dbgen.JCC-H)

By default the scripts pass `-k` to both `dbgen` and `qgen`. The query seed
defaults to 42 and can be set with `JCCH_SEED`. To run normal query parameters
against the same skewed tables, generate a second query stream at the same scale
and reuse the loaded databases.

```bash
JCCH_QUERY_MODE=normal TPCH_DATA_DIR="$PWD/data/jcch-normal" scripts/generate-queries.sh 1
```

Set `TPCH_DATA_DIR` to the directory for the stream you want to run. The Datalog
translations use the generated parameter log. SQL execution adapts the generated
syntax for each dialect and computes Q17's average once per selected part. Dates
use ISO strings and the queries keep their ordering and row limits.

Use separate data and database paths when measuring multiple scales. The
loaders accept `:data-dir` and the Datalevin and SQLite runners accept `:dir`
and `:path`, respectively. Rebuild the databases after generating new tables.

Datalevin uses normalized entities linked by references. Following the JOB
loader, each table has a separate entity-ID range, and foreign keys become
target entity IDs before bulk loading. Ranges use actual source-key maxima,
including sparse order keys and zero-based region keys. Composite-key rows
use deterministic row ordinals within their own ranges; their unique tuples
contain references. Queries join entity IDs and project business keys where
the SQL result requires them.

## Run

Run each complete query set twice in separate processes. The first pass warms
the database; report the second pass. Do not repeat individual queries to
calculate averages or medians.

### Datalevin

```bash
clj -X:datalevin-db
clj -X:datalevin-bench '{:queries :all :out "jcch_datalevin_warmup.csv"}'
clj -X:datalevin-bench '{:queries :all :out "jcch_datalevin_pass.csv"}'
```

The default Datalevin store is `db-jcch/`. The loader starts with a
100,000 MiB map. Override `:mapsize` in MiB for larger datasets.

### SQLite

```bash
clj -X:sqlite-db
clj -X:sqlite-bench '{:queries :all :out "jcch_sqlite_warmup.csv"}'
clj -X:sqlite-bench '{:queries :all :out "jcch_sqlite_pass.csv"}'
```

The default SQLite store is `jcch.sqlite.db`.

### PostgreSQL

Create a dedicated database. The loader replaces the benchmark tables in the
database named by `:url`.

```bash
createdb jcch
clj -X:pg-db '{:url "jdbc:postgresql://localhost:5432/jcch"}'

# macOS with Homebrew PostgreSQL: reset caches before warmup.
sudo /usr/sbin/purge
brew services restart postgresql@18

clj -X:pg-bench '{:url "jdbc:postgresql://localhost:5432/jcch" :out "jcch_postgres_warmup.csv"}'
clj -X:pg-bench '{:url "jdbc:postgresql://localhost:5432/jcch" :out "jcch_postgres_pass.csv"}'
```

Use your server's service manager on other installations. Reset once before
warmup; keep PostgreSQL running and do not purge caches between the two passes.
Connection settings can also come from the `pg.url`, `pg.user`, and `pg.pass`
JVM properties.

## Verify results

After loading Datalevin and SQLite, compare all 22 query results:

```bash
clj -X:verify '{:queries :all :out "jcch_verification.edn"}'
```

Verification checks table counts, disjoint entity-ID ranges, reference targets,
result values, ordering, and limits. Old scalar-key databases require a rebuild.
Monetary aggregates use a relative tolerance of `1e-6`; identifiers, counts, and quantity
sums must match exactly. SQLite uses case-sensitive `LIKE` to match the queries.
The command exits nonzero on failure. Use `:dump? true` to print mismatches or
`:timeout-ms 120000` to set a per-query deadline. If you override the database
paths, give the verifier the same `:dir` and `:sqlite` paths.

The release check builds temporary Datalevin and SQLite databases from the
same scale-factor-1 skewed data and verifies all 22 queries with both normal
and skewed parameters from seed 42. Run it from this directory after compiling
the Datalevin Java classes.

```bash
scripts/verify-regression.sh
```

Pass `0.01` for a quick smoke run. The release check uses scale factor 1.

## Measurement

- Use the same data, query order, machine, and database settings. Run without
  competing builds, tests, or benchmarks.
- Loading, indexing, verification, and warmup are excluded from reported times.
- All three timing runners accept `:timeout` in seconds and default to 120.
  They record `timeout` in the CSV and continue with the next query.
  Completed rows are flushed during the pass. PostgreSQL uses a session
  statement timeout and Datalevin uses its cooperative query deadline.
- Datalevin disables query-result caching. Each process starts with fresh plan
  caches; normal plan caching remains enabled within the pass.
- Datalevin and SQLite timings include consuming results. PostgreSQL reports
  server-side `EXPLAIN ANALYZE` planning and execution, excluding JDBC transfer.
- Datalevin's `:explain? true` option adds preparation and execution timings.
  Preparation can include nested-query execution.
- SQLite uses WAL and a 1 GiB read memory map. On macOS, the harness temporarily
  pauses the current user's media-analysis daemons during measurement.

## SF1 results

| Workload (22 queries each) | Datalevin 1.2.12 | PostgreSQL 18.6 | SQLite 3.51.1 |
| --- | ---: | ---: | ---: |
| JCC-H skewed | 19.31 s | 16.45 s | 131.47 s |
| TPC-H uniform | 6.71 s | 7.12 s | 20.99 s |

JCC-H used skewed parameters from seed 42. TPC-H used the checked-in uniform
parameters. Times include planning and execution after warmup. The JCC-H
PostgreSQL total sums the median time for each query over three passes.

<details>
<summary>JCC-H skewed times by query in milliseconds</summary>

| Query | Datalevin 1.2.12 | PostgreSQL 18.6 | SQLite 3.51.1 |
| --- | ---: | ---: | ---: |
| Q1 | 4,687.8 | 840.4 | 4,084.6 |
| Q2 | 832.9 | 538.6 | 101,656.1 |
| Q3 | 417.3 | 157.7 | 383.9 |
| Q4 | 134.4 | 104.4 | 131.7 |
| Q5 | 369.5 | 328.8 | 340.7 |
| Q6 | 385.0 | 129.3 | 363.3 |
| Q7 | 1,254.3 | 1,339.1 | 3,436.2 |
| Q8 | 979.6 | 1,432.8 | 569.6 |
| Q9 | 3,125.0 | 2,834.9 | 4,792.5 |
| Q10 | 490.4 | 428.0 | 1,190.8 |
| Q11 | 127.4 | 176.8 | 151.9 |
| Q12 | 485.2 | 317.1 | 1,129.8 |
| Q13 | 614.8 | 242.9 | 944.3 |
| Q14 | 61.3 | 120.8 | 4,401.0 |
| Q15 | 253.2 | 152.0 | 482.6 |
| Q16 | 162.5 | 235.1 | 200.7 |
| Q17 | 1,692.7 | 2,123.6 | 1,934.2 |
| Q18 | 722.8 | 1,838.7 | 845.1 |
| Q19 | 455.9 | 1,156.7 | 1,467.2 |
| Q20 | 621.0 | 1,365.7 | 1,076.7 |
| Q21 | 1,389.6 | 553.0 | 1,853.9 |
| Q22 | 48.1 | 29.8 | 32.7 |

</details>

## TPC-H control

Set `TPCH_WORKLOAD=tpch` for generation and execution to use the original
uniform workload, or pass `:workload :tpch` to each Clojure command. The
control uses `data/tbl/`, `db/`, `sqlite.db`, and the checked-in SQL queries
with fixed TPC-H parameters.

<details>
<summary>TPC-H control times by query in milliseconds</summary>

| Query | Datalevin 1.2.12 | PostgreSQL 18.6 | SQLite 3.51.1 |
| --- | ---: | ---: | ---: |
| Q1 | 1,048.6 | 902.5 | 3,790.7 |
| Q2 | 119.1 | 175.1 | 141.0 |
| Q3 | 444.4 | 204.2 | 542.6 |
| Q4 | 127.9 | 106.9 | 135.3 |
| Q5 | 543.8 | 325.5 | 339.7 |
| Q6 | 453.0 | 131.2 | 338.2 |
| Q7 | 255.7 | 366.8 | 3,991.3 |
| Q8 | 80.5 | 142.1 | 125.2 |
| Q9 | 703.0 | 1,070.6 | 1,465.5 |
| Q10 | 240.5 | 188.0 | 1,006.5 |
| Q11 | 70.8 | 75.3 | 36.7 |
| Q12 | 341.2 | 236.0 | 857.2 |
| Q13 | 579.4 | 299.1 | 1,022.9 |
| Q14 | 112.0 | 128.9 | 4,558.2 |
| Q15 | 118.1 | 176.2 | 344.5 |
| Q16 | 163.6 | 107.7 | 105.5 |
| Q17 | 44.0 | 482.2 | 51.0 |
| Q18 | 553.4 | 1,504.3 | 548.7 |
| Q19 | 55.3 | 28.1 | 28.7 |
| Q20 | 38.5 | 169.0 | 70.2 |
| Q21 | 535.4 | 268.4 | 1,450.9 |
| Q22 | 86.5 | 35.0 | 38.0 |

</details>

## Tests

```bash
clj -M:test
```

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
- Datalevin disables query-result caching. Each process starts with fresh plan
  caches; normal plan caching remains enabled within the pass.
- Datalevin and SQLite timings include consuming results. PostgreSQL reports
  server-side `EXPLAIN ANALYZE` planning and execution, excluding JDBC transfer.
- Datalevin's `:explain? true` option adds preparation and execution timings.
  Preparation can include nested-query execution.
- SQLite uses WAL and a 1 GiB read memory map. On macOS, the harness temporarily
  pauses the current user's media-analysis daemons during measurement.

## JCC-H SF1 results

Datalevin took 17.18 s across both parameter streams, compared with 21.90 s for
PostgreSQL, a 22% reduction. Datalevin had the lower median on 12 of 22 normal
bindings and 14 of 22 skewed bindings. Q6 had the largest relative gap at
2.21× the PostgreSQL time on both streams. Skewed Q21 had the largest absolute
gap at 369 ms.

Measured on 2026-12-04 on a 12-core Apple M3 Pro with 36 GiB RAM and macOS
26.6.2. Both streams used the same skewed SF1 tables and qgen seed 42. The
Datalevin development checkout ran on Java 21.0.13.0.3 with a 10 GiB heap,
fresh plan caches for each query, and result caching and background sampling
disabled. PostgreSQL 18.6 used 128 MiB shared buffers, 4 MiB work memory, and up
to two parallel workers per gather.

Times in milliseconds are medians from three complete measured passes after
one warmup pass. The totals sum those per-query medians. Datalevin times include
result collection. PostgreSQL times include planning and server execution.
All 44 Datalevin results matched the SQLite reference on every pass.

| Query | Normal Datalevin | Normal PostgreSQL | Skewed Datalevin | Skewed PostgreSQL |
|---|---:|---:|---:|---:|
| Q1 | 895.3 | 836.5 | 849.2 | 840.4 |
| Q2 | 19.3 | 148.1 | 360.3 | 538.6 |
| Q3 | 330.8 | 197.9 | 270.6 | 157.7 |
| Q4 | 27.2 | 58.5 | 80.1 | 104.4 |
| Q5 | 218.0 | 315.3 | 190.0 | 328.8 |
| Q6 | 262.0 | 118.7 | 285.4 | 129.3 |
| Q7 | 25.0 | 49.6 | 1,039.9 | 1,339.1 |
| Q8 | 28.1 | 160.4 | 1,284.9 | 1,432.8 |
| Q9 | 333.5 | 583.6 | 2,780.4 | 2,834.9 |
| Q10 | 37.8 | 96.9 | 469.0 | 428.0 |
| Q11 | 8.4 | 6.7 | 72.4 | 176.8 |
| Q12 | 242.2 | 216.1 | 398.5 | 317.1 |
| Q13 | 474.7 | 407.8 | 465.7 | 242.9 |
| Q14 | 198.3 | 132.5 | 53.4 | 120.8 |
| Q15 | 107.2 | 136.4 | 200.2 | 152.0 |
| Q16 | 94.8 | 88.0 | 128.5 | 235.1 |
| Q17 | 23.6 | 279.4 | 1,544.3 | 2,123.6 |
| Q18 | 630.0 | 1,263.8 | 722.6 | 1,838.7 |
| Q19 | 36.9 | 32.2 | 360.4 | 1,156.7 |
| Q20 | 16.6 | 116.1 | 498.3 | 1,365.7 |
| Q21 | 99.1 | 180.7 | 922.5 | 553.0 |
| Q22 | 62.4 | 32.4 | 27.9 | 29.8 |
| **Total** | **4,171.2** | **5,457.6** | **13,004.5** | **16,446.2** |

## TPC-H control

Set `TPCH_WORKLOAD=tpch` for generation and execution to use the original
uniform workload, or pass `:workload :tpch` to each Clojure command. The
control uses `data/tbl/`, `db/`, `sqlite.db`, and the checked-in SQL queries
with fixed TPC-H parameters. The timings below are from that control.

Scale factor 1 (6,001,215 lineitems), measured on a 12-core Apple M3 Pro with
36 GiB RAM and macOS 26.6.2. All three engines were measured on 2026-11-05.
Versions: Datalevin 1.2.10
development checkout on Clojure 1.12.6 and Java 21.0.13.0.3 (8 GiB heap),
SQLite 3.51.1, and PostgreSQL 18.6.
PostgreSQL used 128 MiB shared buffers, 4 MiB work memory, and up to two parallel
workers per gather. Datalevin's parallel aggregate scans and grouped witness
checks use up to four participants, including the calling thread; existing join
execution uses its normal worker budget.

Times below are from the second complete pass, with warmup and measurement in
separate JVMs. The existing SF1 databases were reused, with matching row counts
for all eight tables. PostgreSQL stayed running before and between its passes;
neither its shared buffers nor the OS filesystem cache was reset for this run.

Units are milliseconds; lower is better. PostgreSQL times include planning and
execution; Datalevin and SQLite also include consuming results. All 22
Datalevin queries passed the SQLite correctness check.

| Query | Datalevin (ms) | SQLite (ms) | PostgreSQL (ms) |
|---|---:|---:|---:|
| Q1 | 1,115.9 | 3,790.7 | 902.5 |
| Q2 | 130.7 | 141.0 | 175.1 |
| Q3 | 451.9 | 542.6 | 204.2 |
| Q4 | 158.3 | 135.3 | 106.9 |
| Q5 | 354.4 | 339.7 | 325.5 |
| Q6 | 369.6 | 338.2 | 131.2 |
| Q7 | 271.4 | 3,991.3 | 366.8 |
| Q8 | 91.6 | 125.2 | 142.1 |
| Q9 | 1,136.8 | 1,465.5 | 1,070.6 |
| Q10 | 269.0 | 1,006.5 | 188.0 |
| Q11 | 74.2 | 36.7 | 75.3 |
| Q12 | 412.5 | 857.2 | 236.0 |
| Q13 | 718.8 | 1,022.9 | 299.1 |
| Q14 | 144.4 | 4,558.2 | 128.9 |
| Q15 | 151.0 | 344.5 | 176.2 |
| Q16 | 156.1 | 105.5 | 107.7 |
| Q17 | 48.4 | 51.0 | 482.2 |
| Q18 | 571.8 | 548.7 | 1,504.3 |
| Q19 | 54.5 | 28.7 | 28.1 |
| Q20 | 46.4 | 70.2 | 169.0 |
| Q21 | 516.1 | 1,450.9 | 268.4 |
| Q22 | 82.3 | 38.0 | 35.0 |
| **Total** | **7,326.1** | **20,988.5** | **7,123.2** |


## Tests

```bash
clj -M:test
```

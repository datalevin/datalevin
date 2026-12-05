# TPC-DS-derived DSB benchmark

[Microsoft's DSB](https://github.com/microsoft/dsb) extends TPC-DS with skewed
value frequencies and correlations within and across tables. The harness
compares Datalevin, SQLite, and PostgreSQL using DSB's full set of 15
single-block select-project-join templates. For example, Q18 combines
customer education, geography, and product category filters over catalog sales.
DSB also publishes aggregation and multi-block workloads outside this suite.
[DSB paper](https://www.vldb.org/pvldb/vol14/p3376-ding.pdf)

## SF1 results

Datalevin averaged **15.70 s** for all 480 query bindings, compared with
**42.81 s** for PostgreSQL 18.6 (2.73× speedup). Datalevin was faster on
338 of 480 bindings and 11 of 15 template totals. Q25 accounts for most of
the time difference. Across the other 14 templates, Datalevin took 13.60 s
and PostgreSQL took 21.15 s (1.56×). PostgreSQL's largest time advantage
was on Q72, where it finished the 32 bindings about 0.55 s sooner.

Each row shows the mean time in seconds to run all 32 bindings of a template
after warmup. The total covers one pass over the full workload.

| Template | Datalevin (s) | PostgreSQL (s) |
|---|---:|---:|
| Q13 | 2.737 | 3.782 |
| Q18 | 0.391 | 0.617 |
| Q19 | 0.261 | 0.595 |
| Q25 | 2.101 | 21.657 |
| Q27 | 0.333 | 1.407 |
| Q40 | 0.179 | 0.144 |
| Q50 | 0.597 | 0.860 |
| Q72 | 2.365 | 1.814 |
| Q84 | 0.083 | 0.068 |
| Q85 | 1.326 | 1.322 |
| Q91 | 0.326 | 0.389 |
| Q99 | 1.479 | 3.342 |
| Q100 | 1.693 | 1.928 |
| Q101 | 0.615 | 1.384 |
| Q102 | 1.215 | 3.500 |
| **Total** | **15.702** | **42.809** |

Both engines used SF1 data and the same 32 parameter streams from query seed
42. Datalevin ran two trials, each with one warmup and two measured passes,
a 6 GiB JVM heap, planner sampling seed 396, and result caching disabled.
Every Datalevin result matched the saved SQL answer. The PostgreSQL figures
come from two measured passes in an earlier run of the original SQL, with up
to two parallel workers per gather.
[Datalevin timings](../../doc/measurements/dsb-postgres-gaps/q72-18-timings.csv) ·
[PostgreSQL timings](../../doc/measurements/dsb-postgres-sf1.csv)

## Generate the workload

From the Datalevin repository root, run `clojure -T:build compile-java`. Then
run the remaining commands from `benchmarks/tpcds-bench` with Clojure CLI and
a JDK supported by Datalevin. Generation requires Bash, curl, GNU Make, a C
compiler, and the C lexer/parser build tools (`lex`, `yacc`).

```sh
scripts/generate.sh 1 42 1
```

The arguments are scale factor, query seed, and number of parameter streams per
template. They default to the values shown. Use `scripts/generate.sh 1 42 32`
to generate the 480 bindings in the results table. The script builds a pinned upstream
generator and generates all tables together to preserve cross-table
correlations. It uses DSB's default parameter distribution. The bundle in
`data/sf1` contains the DSB revision and parameters, table files, and SQL for
each query instance. Set `DSB_DATA_DIR` to write to a different fresh directory,
then use `:data-dir` with the Clojure commands. At SF1, reserve several GiB for
the data and additional space for each indexed database.

## Load and verify

Create a fresh PostgreSQL database named `dsb` or set `DSB_PG_URL` to the JDBC
URL for your benchmark database. PostgreSQL credentials can be supplied through
`DSB_PG_USER` and `DSB_PG_PASSWORD`. Use the `C` collation so that string
minima have the same ordering in all three engines.

```sh
createdb --template=template0 --locale=C dsb
clojure -J-Xmx5g -X:dev:load :engine :datalevin
clojure -J-Xmx5g -X:dev:load :engine :sqlite
clojure -X:dev:load :engine :postgres
clojure -J-Xmx5g -X:dev:verify
```

Datalevin and SQLite default to `db/sf1/datalevin` and `db/sf1/sqlite.db`.
Use `:db-dir`, `:sqlite-file`, or `:url` to select other databases. Use
`:mapsize` (MiB) when a larger Datalevin load needs a larger initial map.
The verifier compares each engine's complete result row, including NULLs,
against PostgreSQL running the original generated SQL.
At SF1 with query seed 42, both tested streams agreed across all three engines
for all 15 templates.

The release check generates SF1 with seed 42 and 32 streams, loads a fresh
Datalevin database, and checks all 480 bindings. The fixture records the
complete result row from SQLite running each original SQL query, with
`nil` for SQL NULL. The check removes its temporary data and database on exit.
[SQL answer fixture](test/data/sf1-seed42-answers.edn)

```sh
scripts/verify-regression.sh
```

## Measure

```sh
clojure -J-Xmx5g -X:dev:bench :engine :datalevin > datalevin.csv
clojure -J-Xmx5g -X:dev:bench :engine :sqlite > sqlite.csv
clojure -X:dev:bench :engine :postgres > postgres.csv
```

Each command runs one complete warmup pass and one measured pass by default.
Change these with `:warmup` and `:runs`. Use `:queries '[18 72]'` with
`:bench` or `:verify` to select templates, including every generated stream
for each selected template. CSV query labels identify the template and
zero-based stream.

All three engines analyze the loaded data. Datalevin maps dimension foreign keys to `:db.type/ref` attributes. Each dimension row has an entity ID derived from its table and SQL surrogate key. Fact rows have independent entity IDs, preserving multiplicity. The query translator uses the parent entity variable for a foreign-key join and returns the original SQL key for a projected minimum. A database loaded with the earlier scalar layout needs a fresh Datalevin load in a new directory. The existing SQL databases can be reused. The SQL databases load
all 24 tables and index the filter and join columns. SQLite and Datalevin
represent dates as epoch days. Datalog translation runs before measurement and
Datalevin result caching is disabled. Timings cover each engine's query call
through result consumption.

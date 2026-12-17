# Join Order Benchmark (JOB)

[JOB](https://github.com/gregrahn/join-order-benchmark) is a standard SQL
benchmark that stresses database query optimizers, as described in the
influential paper:

Viktor Leis, et al. "How Good Are Query Optimizers, Really?" PVLDB Volume 9, No.
3, 2015 [pdf](http://www.vldb.org/pvldb/vol9/p204-leis.pdf)

This benchmark uses real world data set, and is extremely challenging, compared
with other benchmarks, such as TPC series. We ported this benchmark to Datalog
to see how Datalevin handle complex queries.

## Data Set

The data set is originally from Internet Movie Database
[IMDB](https://developer.imdb.com/non-commercial-datasets/), downloaded in
May 2013. The exported CSV files of the data set can be downloaded from
https://event.cwi.nl/da/job/imdb.tgz

Unpack the downloaded `imdb.tgz` to obtain 21 CSV files, totaling 3.7 GiB. Each
CSV file is a table. The data is highly normalized, with many foreign key
references. The biggest table has over 36 million rows, while the smallest
has only 4 rows.

### PostgreSQL

Assume a PostgreSQL server is running on localhost:5432.

This program loads CSV data, creates schema, creats indexes, and runs ANALYZE:

```bash
clj -Xpg-db
```

### SQLite

Similarly, this program loads CSV data into a local `sqlite.db` file, creates
schema, creates indexes, and runs ANALYZE:

```bash
clj -Xsqlite-db
```

### Datalevin

We translated the SQL schema to equivalent Datalevin
[schema](src/datalevin_bench/core.clj), as shown in `datalevin-bench.core`
namespace. The attribute names follow Clojure convention.

Run this command from `JOB-bench` with a fresh `db/` directory. It checks
that every CSV primary key fits its table's entity ID range, loads the data,
and runs analyze. The loader uses an offset of 45,000,000 for `movie_info_idx`
to keep its entity IDs separate from those of `movie_info`. If you built a
database with the old offset of 40,000,000, move it aside before rebuilding.
Loading over it would retain the old entities' attributes.

```bash
clj -Xdb
```

This loads 277,878,454 datoms into Datalevin. Datalevin creates indexes for
everything by default, so there is no separate indexing step.

On the benchmark machine described below, a clean build with the JVM's
automatically selected heap completed with these timings:

|Phase|Time (seconds)|
|---|---:|
|Load CSV data and build indexes|501.0|
|Analyze|11.4|
|End-to-end wall clock time|517.2|

The resulting database occupies 17 GB. The run used the default 2,097,152-datom
fill batch and did not specify `-Xmx`.

## Queries

The `queries` directory contains 113 SQL queries for this benchmark. These
queries all involve more than 5 tables and often have 10 or more where clauses,

We manually translated the SQL queries to equivalent Datalevin queries, and
manually verified the results under the comparison conventions in Note 1.
The Datalog port omits constant or repeated output columns and represents an
empty aggregate input as `[]`. Unfiltered reference-target joins can also be
omitted when the imported references are valid; an entity reference does not
require an extra attribute clause merely to mimic a SQL table.

For example, the query 1b of the benchmark:

```SQL
SELECT MIN(mc.note) AS production_note,
       MIN(t.title) AS movie_title,
       MIN(t.production_year) AS movie_year
FROM company_type AS ct,
     info_type AS it,
     movie_companies AS mc,
     movie_info_idx AS mi_idx,
     title AS t
WHERE ct.kind = 'production companies'
  AND it.info = 'bottom 10 rank'
  AND mc.note NOT LIKE '%(as Metro-Goldwyn-Mayer Pictures)%'
  AND t.production_year BETWEEN 2005 AND 2010
  AND ct.id = mc.company_type_id
  AND t.id = mc.movie_id
  AND t.id = mi_idx.movie_id
  AND mc.movie_id = mi_idx.movie_id
  AND it.id = mi_idx.info_type_id;
```
is translated into the equivalent Datalevin query:

```Clojure
'[:find (min ?mc.note) (min ?t.title) (min ?t.production-year)
  :where
  [?ct :company-type/kind "production companies"]
  [?it :info-type/info "bottom 10 rank"]
  [?mc :movie-companies/note ?mc.note]
  [(not-like ?mc.note "%(as Metro-Goldwyn-Mayer Pictures)%")]
  [?t :title/production-year ?t.production-year]
  [(<= 2005 ?t.production-year 2010)]
  [?mc :movie-companies/company-type ?ct]
  [?mc :movie-companies/movie ?t]
  [?mi :movie-info-idx/movie ?t]
  [?mi :movie-info-idx/info-type ?it]
  [?t :title/title ?t.title]]
```

Most queries in the benchmark are more complex than this example.

For Datalevin, both `lein` and `clj` build tools are needed, the former is for
building the main project, and the later for running tests and benchmarks.

After loading the IMDb database, check query results with:

```bash
clj -Xtest
```

See Note 1 below for collation differences between systems.

## Run Benchmark

These software were tested on a MacBook Pro 16 inch Nov 2023, Apple M3 Pro chip,
6 performance cores and 6 efficiency cores, 36GB memory, 1TB SSD disk:

* Homebrew PostgreSQL@18
* SQLite (via sqlite-jdbc)
* Datalevin latest in this repository
* Clojure 1.12.6 for the current Datalevin benchmark

Run the PostgreSQL benchmark twice to warm the database and then measure a
full pass. The runner saves server-reported planning and execution times to
`postgres_onepass_time.csv`.

```bash
clj -Xpg-bench
clj -Xpg-bench
```

For SQLite, run `clj -Xsqlite-bench` once to warm up, then run again. Results
are written to `sqlite_onepass_time.csv`. Queries that exceed 60 seconds are
recorded as timeout.

```bash
clj -Xsqlite-bench
clj -Xsqlite-bench
```

For Datalevin, warm up with one pass and measure a second. The runner saves
preparation and execution times from `d/explain` to
`datalevin_onepass_time.csv`. It disables intermediate row counting during
timing.

```bash
lein run   # this runs tests to ensure this code base works
clj -Xbench
clj -Xbench
```

To reproduce the published Datalevin results, use the 1.2.13 release JAR
and fix the planner sampling seed at 396. Run both passes from this
directory. The second pass replaces the warmup CSV.

```bash
release='{:aliases {:release {:override-deps
  {datalevin/datalevin {:mvn/version "1.2.13"}}}}}'
run_job_pass() {
  clojure -Sdeps "$release" -M:dev:release -e "
    (require 'datalevin-bench.core)
    (binding [datalevin.util/*reservoir-sampling-seed* 396]
      (datalevin-bench.core/-main))
    (shutdown-agents)"
}
run_job_pass && run_job_pass
```

For the grid runner, use the same two separate invocations:

```bash
clj -Xgrid
clj -Xgrid
```

`grid` disables query-result caching and clears the plan cache before every
query. Per-query timings cover `d/q`; the final total also includes cache
clearing and reporting. Compare grid totals with other grid runs using the same
queries and dependencies. The explain-based `-Xbench` runner reports preparation
and execution separately and does not clear the plan cache between queries.

## Results

| System | Queries completed | Time for completed queries |
| --- | ---: | ---: |
| Datalevin 1.2.13 | 113 / 113 | 13.68 s |
| PostgreSQL 18.6 | 113 / 113 | 135.17 s |
| SQLite | 104 / 113 | 281.8 s |

The [Datalevin timings](datalevin_onepass_time.csv) come from a single
measured pass in a fresh JVM after one full warmup pass. The run used
the 1.2.13 release JAR and Clojure 1.12.6. The PostgreSQL and SQLite
results are from earlier runs on the same machine. Datalevin and
PostgreSQL times include planning. SQLite reached the 60-second limit
on nine queries.

<details>
<summary>Per-query times in milliseconds</summary>

| Query | Datalevin 1.2.13 | PostgreSQL 18.6 | SQLite |
| --- | ---: | ---: | ---: |
| 1a | 19.6 | 28.8 | 138.7 |
| 1b | 9.3 | 25.1 | 134.5 |
| 1c | 5.6 | 25.9 | 125.1 |
| 1d | 5.7 | 25.3 | 141.2 |
| 2a | 47.7 | 276.0 | 91.2 |
| 2b | 40.7 | 267.3 | 89.1 |
| 2c | 6.1 | 248.4 | 86.0 |
| 2d | 37.8 | 376.0 | 113.2 |
| 3a | 36.9 | 122.4 | 143.9 |
| 3b | 10.9 | 73.5 | 116.2 |
| 3c | 63.6 | 211.8 | 196.1 |
| 4a | 15.8 | 78.4 | 232.2 |
| 4b | 14.6 | 68.6 | 57.7 |
| 4c | 19.3 | 76.7 | 392.0 |
| 5a | 26.0 | 57.0 | 77.5 |
| 5b | 21.6 | 52.0 | 76.6 |
| 5c | 87.6 | 75.9 | 89.9 |
| 6a | 17.5 | 16.2 | 277.4 |
| 6b | 9.3 | 163.9 | 387.2 |
| 6c | 6.2 | 7.9 | 274.5 |
| 6d | 138.4 | 4,684.9 | 1,533.0 |
| 6e | 9.8 | 13.4 | 280.2 |
| 6f | 366.2 | 5,073.9 | 2,319.5 |
| 7a | 79.3 | 701.5 | 460.9 |
| 7b | 11.7 | 163.9 | 105.8 |
| 7c | 625.7 | 2,158.7 | 4,482.2 |
| 8a | 63.9 | 838.6 | 2,273.5 |
| 8b | 8.7 | 70.2 | 350.1 |
| 8c | 3.5 | 1,775.9 | timeout |
| 8d | 164.1 | 675.4 | timeout |
| 9a | 157.3 | 116.9 | 6,804.3 |
| 9b | 85.4 | 110.5 | 2,759.1 |
| 9c | 109.1 | 252.4 | 38,617.0 |
| 9d | 309.8 | 2,054.8 | 38,763.4 |
| 10a | 1,136.5 | 203.8 | 356.1 |
| 10b | 78.3 | 100.6 | 119.6 |
| 10c | 456.7 | 7,334.4 | timeout |
| 11a | 69.8 | 39.8 | 58.3 |
| 11b | 22.6 | 18.8 | 17.1 |
| 11c | 154.2 | 518.2 | 114.7 |
| 11d | 44.4 | 80.7 | 336.9 |
| 12a | 176.6 | 125.5 | 1,444.0 |
| 12b | 398.3 | 29.0 | 1,863.3 |
| 12c | 231.6 | 336.2 | 1,994.0 |
| 13a | 203.7 | 520.6 | 408.0 |
| 13b | 141.1 | 229.3 | 1,246.4 |
| 13c | 32.9 | 227.3 | 1,216.9 |
| 13d | 435.7 | 826.2 | 2,822.2 |
| 14a | 48.6 | 236.0 | 203.9 |
| 14b | 19.5 | 87.4 | 122.1 |
| 14c | 184.4 | 481.1 | 373.8 |
| 15a | 56.7 | 134.6 | 2,616.3 |
| 15b | 23.2 | 23.6 | 16.4 |
| 15c | 46.0 | 247.5 | timeout |
| 15d | 46.6 | 349.4 | timeout |
| 16a | 27.9 | 151.3 | 47.8 |
| 16b | 378.6 | 11,998.3 | 8,296.8 |
| 16c | 70.7 | 963.5 | 525.4 |
| 16d | 70.4 | 727.4 | 409.0 |
| 17a | 392.3 | 7,177.2 | 2,392.3 |
| 17b | 182.6 | 6,346.2 | 4,310.4 |
| 17c | 17.1 | 6,962.8 | 4,287.6 |
| 17d | 244.3 | 9,796.7 | 4,432.7 |
| 17e | 8.2 | 7,886.5 | 4,304.8 |
| 17f | 340.2 | 7,358.9 | 5,688.9 |
| 18a | 240.7 | 2,536.4 | 16,852.7 |
| 18b | 89.3 | 134.4 | 540.1 |
| 18c | 511.7 | 3,387.0 | 17,992.1 |
| 19a | 252.2 | 146.4 | 4,472.9 |
| 19b | 42.1 | 65.6 | 745.5 |
| 19c | 283.8 | 910.6 | 19,694.4 |
| 19d | 459.7 | 1,620.3 | 20,813.3 |
| 20a | 167.5 | 2,498.7 | 3,596.2 |
| 20b | 164.1 | 1,795.0 | 935.9 |
| 20c | 107.5 | 1,025.5 | 2,267.9 |
| 21a | 26.0 | 136.8 | 102.0 |
| 21b | 24.9 | 34.8 | 88.0 |
| 21c | 27.4 | 37.0 | 121.5 |
| 22a | 58.6 | 366.7 | 1,286.5 |
| 22b | 37.0 | 450.0 | 1,172.3 |
| 22c | 163.0 | 1,299.8 | 2,175.0 |
| 22d | 363.3 | 782.5 | 3,077.4 |
| 23a | 48.0 | 157.1 | timeout |
| 23b | 26.7 | 57.9 | timeout |
| 23c | 50.5 | 191.2 | timeout |
| 24a | 63.6 | 338.8 | 6,360.2 |
| 24b | 24.6 | 52.2 | 23.8 |
| 25a | 296.0 | 1,802.6 | 1,791.8 |
| 25b | 17.7 | 180.9 | 806.8 |
| 25c | 250.8 | 6,383.5 | 6,082.1 |
| 26a | 127.3 | 647.1 | 2,335.1 |
| 26b | 50.1 | 170.1 | 1,300.0 |
| 26c | 72.6 | 1,215.1 | 1,417.1 |
| 27a | 34.3 | 43.1 | 318.4 |
| 27b | 93.4 | 35.8 | 209.1 |
| 27c | 36.4 | 47.6 | 252.8 |
| 28a | 59.0 | 479.7 | 1,325.6 |
| 28b | 53.9 | 284.9 | 552.5 |
| 28c | 60.2 | 344.8 | timeout |
| 29a | 50.6 | 64.2 | 9.3 |
| 29b | 44.0 | 54.9 | 8.0 |
| 29c | 53.6 | 123.8 | 422.2 |
| 30a | 124.7 | 4,049.6 | 2,450.7 |
| 30b | 44.2 | 820.8 | 2,396.3 |
| 30c | 250.5 | 5,992.6 | 2,111.3 |
| 31a | 77.7 | 695.7 | 1,082.2 |
| 31b | 85.8 | 254.1 | 1,001.8 |
| 31c | 63.2 | 696.2 | 1,430.0 |
| 32a | 15.3 | 9.1 | 60.6 |
| 32b | 12.8 | 67.1 | 62.8 |
| 33a | 33.9 | 58.1 | 27.7 |
| 33b | 33.0 | 58.1 | 23.7 |
| 33c | 35.1 | 82.8 | 38.8 |

</details>

## Notes

1. Manual verification is needed because PostgreSQL's `MIN` function uses
  locale-aware collation (e.g. `en_US.UTF-8`), which may differ from strict
  UTF-8 byte ordering used by Datalevin. For example, for query 1b, PostgreSQL
  `MIN(mc_note)` returns `"(as Grosvenor Park)"` under locale collation, but
  `"(Set Decoration Rentals)"` would be the correct answer based on strict UTF-8
  byte ordering. So we removed `MIN()` to obtain full results in order to verify
  that Datalevin produces exactly the same results as PostgreSQL before applying
  `MIN()`.

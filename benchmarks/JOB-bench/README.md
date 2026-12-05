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
and runs analyze. If you have a database built with the old `movie_info_idx`
offset of 40,000,000, move it aside before rebuilding. Loading over it would
retain the old entities' attributes.

```bash
clj -Xdb
```

This loads 277,878,411 datoms into Datalevin. Datalevin creates indexes for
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

The results below give the heap and cache settings for the reported comparison.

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

In the December 4, 2026 comparison, Datalevin completed all 113 JOB queries in
**14.44 seconds** on average. PostgreSQL 18.6 took **135.17 seconds** on the
same host. The ratio of suite totals was **9.36×**. Giving each query equal
weight, the median per-query speedup was **4.40×**, and Datalevin was faster
on **109 of 113** queries.

| Engine | Preparation or planning (s) | Execution (s) | Total (s) |
|---|---:|---:|---:|
| Datalevin | 1.93 | 12.51 | 14.44 |
| PostgreSQL 18.6 | 1.48 | 133.69 | 135.17 |

Both engines ran the full suite after warmup. Datalevin used a 6 GiB heap,
disabled result caching and started each call with a fresh plan cache. Its
two measured passes took 13.97 s and 14.92 s (sampling seeds 397 and 396).
All answers matched the saved JOB fixtures. PostgreSQL ran the supplied SQL in
a separate warm pass using `EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)`.
Times exclude client startup and connection overhead. [Raw timings by phase](job_warm_2026-12-04.csv)

PostgreSQL was faster on 5c in both passes (76 ms versus 84 and 86 ms for
Datalevin). Its other three wins on average, 12b, 27b and 32a, changed winner
between passes. The largest absolute saving was on 16b, which took 0.91 s in
Datalevin and 12.00 s in PostgreSQL.

### Family 9

These are medians from a separate set of warm repetitions, including planning.
Each query ran 12 times for Datalevin and eight for PostgreSQL after warmup. On 9b, starting
with the filtered people reduced the number of rows reaching the title lookup
from 650,505 to 367. [Plans and measurement details](../../doc/measurements/job-postgres-gaps/README.md)

| Query | Datalevin (ms) | PostgreSQL (ms) |
|---|---:|---:|
| 9a | 82.7 | 116.6 |
| 9b | 77.2 | 110.1 |
| 9c | 108.8 | 180.7 |
| 9d | 421.6 | 2,053.5 |

### All queries

Datalevin times below are the mean of the two full-suite passes. PostgreSQL
times come from its full-suite pass. The SQLite column comes from the August
23, 2026 run. SQLite completed 104 queries in 281.8 s and reached the 60 s
timeout on the other nine. [SQLite timing data](sqlite_onepass_time.csv)

<details>
<summary>Per-query times in milliseconds</summary>

| Query | Datalevin | PostgreSQL | SQLite (August 2026) |
|---|---:|---:|---:|
| 1a | 7.6 | 28.8 | 138.7 |
| 1b | 5.8 | 25.1 | 134.5 |
| 1c | 5.0 | 25.9 | 125.1 |
| 1d | 7.5 | 25.3 | 141.2 |
| 2a | 45.4 | 276.0 | 91.2 |
| 2b | 41.6 | 267.3 | 89.1 |
| 2c | 4.1 | 248.4 | 86.0 |
| 2d | 53.7 | 376.0 | 113.2 |
| 3a | 42.3 | 122.4 | 143.9 |
| 3b | 11.6 | 73.5 | 116.2 |
| 3c | 80.2 | 211.8 | 196.1 |
| 4a | 25.7 | 78.4 | 232.2 |
| 4b | 16.2 | 68.6 | 57.7 |
| 4c | 27.8 | 76.7 | 392.0 |
| 5a | 23.6 | 57.0 | 77.5 |
| 5b | 22.0 | 52.0 | 76.6 |
| 5c | 85.3 | 75.9 | 89.9 |
| 6a | 10.2 | 16.2 | 277.4 |
| 6b | 8.4 | 163.9 | 387.2 |
| 6c | 5.9 | 7.9 | 274.5 |
| 6d | 571.7 | 4,684.9 | 1,533.0 |
| 6e | 9.3 | 13.4 | 280.2 |
| 6f | 578.0 | 5,073.9 | 2,319.5 |
| 7a | 25.9 | 701.5 | 460.9 |
| 7b | 10.6 | 163.9 | 105.8 |
| 7c | 666.3 | 2,158.7 | 4,482.2 |
| 8a | 55.3 | 838.6 | 2,273.5 |
| 8b | 8.2 | 70.2 | 350.1 |
| 8c | 2.5 | 1,775.9 | timeout |
| 8d | 216.3 | 675.4 | timeout |
| 9a | 100.4 | 116.9 | 6,804.3 |
| 9b | 68.6 | 110.5 | 2,759.1 |
| 9c | 117.0 | 252.4 | 38,617.0 |
| 9d | 450.0 | 2,054.8 | 38,763.4 |
| 10a | 153.9 | 203.8 | 356.1 |
| 10b | 56.9 | 100.6 | 119.6 |
| 10c | 592.5 | 7,334.4 | timeout |
| 11a | 11.8 | 39.8 | 58.3 |
| 11b | 7.3 | 18.8 | 17.1 |
| 11c | 74.3 | 518.2 | 114.7 |
| 11d | 21.6 | 80.7 | 336.9 |
| 12a | 61.3 | 125.5 | 1,444.0 |
| 12b | 68.7 | 29.0 | 1,863.3 |
| 12c | 206.7 | 336.2 | 1,994.0 |
| 13a | 215.6 | 520.6 | 408.0 |
| 13b | 87.4 | 229.3 | 1,246.4 |
| 13c | 9.0 | 227.3 | 1,216.9 |
| 13d | 605.3 | 826.2 | 2,822.2 |
| 14a | 41.7 | 236.0 | 203.9 |
| 14b | 19.9 | 87.4 | 122.1 |
| 14c | 110.4 | 481.1 | 373.8 |
| 15a | 34.6 | 134.6 | 2,616.3 |
| 15b | 16.9 | 23.6 | 16.4 |
| 15c | 62.2 | 247.5 | timeout |
| 15d | 80.9 | 349.4 | timeout |
| 16a | 28.4 | 151.3 | 47.8 |
| 16b | 906.1 | 11,998.3 | 8,296.8 |
| 16c | 130.4 | 963.5 | 525.4 |
| 16d | 96.3 | 727.4 | 409.0 |
| 17a | 467.8 | 7,177.2 | 2,392.3 |
| 17b | 199.9 | 6,346.2 | 4,310.4 |
| 17c | 20.4 | 6,962.8 | 4,287.6 |
| 17d | 645.0 | 9,796.7 | 4,432.7 |
| 17e | 3.5 | 7,886.5 | 4,304.8 |
| 17f | 556.2 | 7,358.9 | 5,688.9 |
| 18a | 228.2 | 2,536.4 | 16,852.7 |
| 18b | 130.5 | 134.4 | 540.1 |
| 18c | 295.2 | 3,387.0 | 17,992.1 |
| 19a | 122.7 | 146.4 | 4,472.9 |
| 19b | 45.5 | 65.6 | 745.5 |
| 19c | 209.0 | 910.6 | 19,694.4 |
| 19d | 359.9 | 1,620.3 | 20,813.3 |
| 20a | 875.6 | 2,498.7 | 3,596.2 |
| 20b | 833.1 | 1,795.0 | 935.9 |
| 20c | 80.3 | 1,025.5 | 2,267.9 |
| 21a | 16.8 | 136.8 | 102.0 |
| 21b | 13.9 | 34.8 | 88.0 |
| 21c | 18.9 | 37.0 | 121.5 |
| 22a | 41.2 | 366.7 | 1,286.5 |
| 22b | 32.3 | 450.0 | 1,172.3 |
| 22c | 110.9 | 1,299.8 | 2,175.0 |
| 22d | 165.4 | 782.5 | 3,077.4 |
| 23a | 32.6 | 157.1 | timeout |
| 23b | 19.4 | 57.9 | timeout |
| 23c | 32.9 | 191.2 | timeout |
| 24a | 40.6 | 338.8 | 6,360.2 |
| 24b | 18.0 | 52.2 | 23.8 |
| 25a | 188.0 | 1,802.6 | 1,791.8 |
| 25b | 12.1 | 180.9 | 806.8 |
| 25c | 226.3 | 6,383.5 | 6,082.1 |
| 26a | 122.0 | 647.1 | 2,335.1 |
| 26b | 54.9 | 170.1 | 1,300.0 |
| 26c | 70.1 | 1,215.1 | 1,417.1 |
| 27a | 24.9 | 43.1 | 318.4 |
| 27b | 49.8 | 35.8 | 209.1 |
| 27c | 29.0 | 47.6 | 252.8 |
| 28a | 68.2 | 479.7 | 1,325.6 |
| 28b | 41.0 | 284.9 | 552.5 |
| 28c | 52.7 | 344.8 | timeout |
| 29a | 40.8 | 64.2 | 9.3 |
| 29b | 37.9 | 54.9 | 8.0 |
| 29c | 46.7 | 123.8 | 422.2 |
| 30a | 125.7 | 4,049.6 | 2,450.7 |
| 30b | 35.6 | 820.8 | 2,396.3 |
| 30c | 226.1 | 5,992.6 | 2,111.3 |
| 31a | 65.1 | 695.7 | 1,082.2 |
| 31b | 24.8 | 254.1 | 1,001.8 |
| 31c | 66.0 | 696.2 | 1,430.0 |
| 32a | 10.0 | 9.1 | 60.6 |
| 32b | 12.1 | 67.1 | 62.8 |
| 33a | 31.7 | 58.1 | 27.7 |
| 33b | 23.1 | 58.1 | 23.7 |
| 33c | 33.6 | 82.8 | 38.8 |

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

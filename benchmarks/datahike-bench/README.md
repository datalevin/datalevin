# Datalevin vs. Datahike read benchmark

This suite measures how long Datalevin and Datahike take to answer 33
Datalog queries on the same in-memory data. Both databases run inside
the application. The timings cover repeated reads and exclude writes,
database startup and network access.

## Results

In a default run on 25 December 2026, both engines returned matching
answers for all 33 cases. Datalevin had lower latency in every case.
The **median speedup was 3.24×** across the 33 queries.

| Group | Cases | What it measures | Median speedup |
| --- | ---: | --- | ---: |
| `queries` | 15 | Lookups, filters, joins, negation and disjunction | 2.33× |
| `aggregates` | 6 | Salary statistics and grouping by sex and name | 3.80× |
| `joins` | 5 | People, departments and divisions | 2.07× |
| `rules` | 7 | Recursive traversal of trees and chains | 5.03× |

Speedup is Datahike time divided by Datalevin time for each case.
A value of 2× means Datalevin took half as long. Each case counts equally
in the median. For an application that runs some queries more often than
others, compare the individual timings below.

<details>
<summary>View all 33 cases and timings</summary>

Times are milliseconds per query. Lower is faster.

| Case | Rows | Datalevin (ms) | Datahike (ms) | Speedup |
| --- | ---: | ---: | ---: | ---: |
| `q1` | 2,450 | 0.044 | 0.083 | 1.87× |
| `q2` | 2,450 | 0.267 | 0.382 | 1.43× |
| `q2-switch` | 2,450 | 0.186 | 0.290 | 1.56× |
| `q3` | 1,190 | 0.176 | 0.261 | 1.49× |
| `q4` | 1,190 | 0.189 | 0.283 | 1.50× |
| `q5` | 20,000 | 2.422 | 5.636 | 2.33× |
| `qpred1` | 9,906 | 0.283 | 0.925 | 3.26× |
| `qpred2` | 9,906 | 0.264 | 0.855 | 3.24× |
| `q-or` | 4,895 | 0.974 | 1.488 | 1.53× |
| `q-not` | 9,923 | 1.049 | 3.842 | 3.66× |
| `q-or-join` | 4,895 | 0.253 | 3.223 | 12.76× |
| `q-not-join` | 9,923 | 0.818 | 1.710 | 2.09× |
| `q-pred-range` | 5,938 | 0.152 | 0.601 | 3.94× |
| `q-5-merge` | 10,077 | 0.440 | 1.563 | 3.55× |
| `q-rule` | 10,069 | 1.366 | 4.893 | 3.58× |
| `q-agg-avg` | 1 | 2.392 | 8.726 | 3.65× |
| `q-agg-group` | 2 | 5.213 | 16.251 | 3.12× |
| `q-agg-filter` | 1 | 1.646 | 7.342 | 4.46× |
| `q-agg-pred` | 2 | 2.639 | 10.409 | 3.94× |
| `q-agg-multi` | 16 | 6.524 | 20.522 | 3.15× |
| `q-agg-stats` | 1 | 3.074 | 19.206 | 6.25× |
| `q-join-ref-1` | 200 | 0.074 | 0.106 | 1.44× |
| `q-join-ref-10` | 1,800 | 0.359 | 0.745 | 2.07× |
| `q-join-pred` | 3,800 | 0.670 | 1.192 | 1.78× |
| `q-join-chain` | 20,000 | 3.076 | 12.535 | 4.07× |
| `q-join-selective` | 2,875 | 0.865 | 2.036 | 2.35× |
| `rules-wide-3x3` | 102 | 0.051 | 0.256 | 5.03× |
| `rules-wide-5x3` | 1,641 | 0.149 | 0.683 | 4.58× |
| `rules-wide-7x3` | 21,324 | 4.188 | 6.508 | 1.55× |
| `rules-wide-4x6` | 5,910 | 0.601 | 1.889 | 3.14× |
| `rules-long-10x3` | 165 | 0.053 | 0.286 | 5.35× |
| `rules-long-30x3` | 1,395 | 0.102 | 0.644 | 6.31× |
| `rules-long-30x5` | 2,325 | 0.149 | 0.942 | 6.30× |

</details>

Download the [full results as CSV][csv] for unrounded timings.

The run used the Datalevin development checkout labeled 1.2.13,
Datahike 0.8.2066, Clojure 1.12.5 and OpenJDK 21.0.13 on a 12-core
Apple M3 Pro with 36 GiB of memory. Hardware, JVM warmup, system load
and query order can affect the results.

## How the query planners differ

[Datahike’s 2026 planner][dh-planner] appears to borrow from the
[optimizer architecture Datalevin documented in 2024][dl-original].
Both group patterns by entity, fetch multiple attributes in one scan
and use index counts to choose a join order.

Datalevin has since moved beyond that architecture. The version measured
here uses Demand–Evidence Optimization (DEO, to be published as an academic
paper).

## Run the benchmark

Install the Clojure CLI and JDK 21. From the Datalevin repository root,
compile the Java classes and run the suite. The runner generates its
data locally and checks each answer before timing the query.

```sh
clojure -T:build compile-java
cd benchmarks/datahike-bench
clojure -M:bench > /tmp/datahike-read.csv
```

The CSV contains one row per case. The `group`, `case` and `rows` columns
identify the workload, query and result count. The `datalevin_ms` and
`datahike_ms` columns give each engine’s time per call in milliseconds.

### Run a subset

From `benchmarks/datahike-bench`, pass any combination of group names
and case names. The runner executes each selected case once in suite
order. With no names, it runs all 33 cases.

```sh
# Run all joins and one recursive query
clojure -M:bench joins rules-wide-7x3

# Compare two queries that differ only in clause order
clojure -M:bench --long q2 q2-switch

# Check answers without collecting timings
clojure -M:bench --check
```

An unknown name, empty result or mismatch fails the run. To test the
benchmark runner itself, use `clojure -M:bench:test`.

## Workloads

The [query definitions and data generators][workloads] adapt
[Datahike’s DataScript benchmark][source] ([EPL 1.0][license]).
The case names follow the upstream suite.

- **Queries and aggregates** share 20,000 people. For example, `q5`
  returns everyone who shares an age with someone named Ivan. The
  result contains each matching person once.
- **Joins** connect 20,000 people to 100 departments and 10 divisions.
  `q-join-ref-1` selects one department. Despite its name, `q-join-ref-10`
  selects nine because the budget must be strictly above 450,000.
- **Rules** find every reachable pair of nodes. In `rules-wide-7x3`,
  the tree has depth seven and three children per internal node.
  `rules-long-30x5` uses five independent chains of 30 edges each.

## Timing and correctness

Both engines run in one JVM with a 1–5 GiB heap and direct linking.
Query result caching is off. Plans and indexes can warm up. The runner
loads each dataset once per engine and excludes setup, snapshot
acquisition and answer checks from the timings.

For each case, each engine warms up for 600 ms. Five rounds follow,
alternating which engine runs first. Each engine runs batches of ten
calls for at least 350 ms per round. The reported latency is the median
of the five per-round averages. `--long` increases both the warmup and
each timing window to two seconds per engine.

The [runner][runner] compares unordered results after mapping entity IDs
back to the input IDs. To allow for rounding, two aggregate values
`a` and `b` can differ by up to `1e-12 × max(1, |a|, |b|)`.

Datalevin runs with the write-ahead log disabled. Datahike uses its
persistent sorted set index and query planner, with history and search
caching disabled. Datahike uses attribute references except for joins.
These settings, seeded data and alternating execution order can affect
comparisons with the [upstream results][results].

[csv]: ../../doc/measurements/datahike-read-2026-12-25.csv
[dh-planner]: https://github.com/replikativ/datahike/pull/795
[dl-original]: https://github.com/datalevin/datalevin/blob/0.9.0/doc/query.md
[workloads]: src/datahike_bench/workloads.clj
[runner]: src/datahike_bench/core.clj
[source]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/benchmark/src/benchmark/datascript_bench.clj
[license]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/LICENSE
[results]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/doc/query-engine.md#performance

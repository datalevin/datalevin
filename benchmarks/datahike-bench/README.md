# Datahike read benchmark

This suite compares the local Datalevin checkout with Datahike 0.8.2066 on
the 33 read cases adapted from [Datahike's DataScript benchmark][source]
([EPL 1.0][license]). It keeps the upstream case names, queries, and rules.
The comparison covers embedded reads with Datahike's persistent sorted set
index. It excludes writes, Datomic, and the optional Stratum aggregate engine.

## Run

Use the Clojure CLI and JDK 21. From the Datalevin repository root, compile
the Java classes once and again after changing Java sources. The benchmark
has its own dependencies and generates all fixtures in memory.

```sh
clojure -T:build compile-java
cd benchmarks/datahike-bench
clojure -M:bench --check
clojure -M:bench > /tmp/datahike-read.csv
```

With no selectors, the runner executes all cases. Combine group and case
names to run a subset in suite order. Overlapping selections run once.

```sh
clojure -M:bench queries aggregates
clojure -M:bench --check joins rules
clojure -M:bench q5 q-join-chain rules-wide-7x3
clojure -M:bench --long q2 q2-switch
clojure -M:bench:test
```

`--check` runs both engines and prints group, case, and row count as CSV.
Timed runs also check answers and append `datalevin_ms` and `datahike_ms`.
An empty answer, mismatch, or unknown selector fails the run. The last
command runs the fixture, selection, and comparison tests.

## Workloads

| Group | Cases | Data and operations |
| --- | ---: | --- |
| `queries` | 15 | Lookups, predicates, joins, negation, disjunction, and a rule |
| `aggregates` | 6 | Salary statistics and grouping by sex and name |
| `joins` | 5 | 20,000 people in 100 departments and 10 divisions |
| `rules` | 7 | Transitive closure over four trees and three sets of chains |

Both engines load the same transaction data. The first two groups share
20,000 people. About half follow a randomly selected person, possibly
themselves. The people generator and the organization salary generator
each use a Java random number generator seeded with 42.
In `q5`, each person named Ivan joins everyone of the same age. Projection
removes duplicate matches. In the organization fixture, person `i` belongs
to department `i mod 100`, and department `j` belongs to division `j mod 10`.
Explicit temporary IDs keep these links independent of query result order.
The upstream name `q-join-ref-10` is preserved even though the strict budget
cutoff above 450,000 selects nine departments. Rule names give depth first,
then branching factor or number of independent chains.

The runner maps entity IDs back to the original temporary IDs before
comparing unordered rows. It compares aggregate group keys exactly and
allows numeric error up to `1e-12 × max(1, |a|, |b|)` for rounding.

## Timing

Both engines run in one JVM with direct linking and a 1–5 GiB heap. The
runner uses in-memory databases, disables Datalevin WAL, and enables the
Datahike planner with history and search caching disabled. Datahike uses
attribute references except in the join fixture, matching the source.
Query result caching is off in both engines. Plans and indexes can warm up.

Each fixture loads once per engine. Setup, snapshot acquisition, and answer
checks are outside the timer. Each engine warms up for 600 ms per case.
Five paired rounds follow, alternating which engine goes first. Each window
runs batches of ten calls for at least 350 ms. The reported time is the
median of the five window means in milliseconds per call. Lower is faster.
`--long` uses the upstream durations of two seconds for both warmup and
each measurement window. The seeded inputs, shared snapshots, matched
storage, and alternating order can affect comparisons with [upstream
results][results].

## Results

One default run on 25 December 2026 used the local Datalevin development
tree (version label 1.2.13), Datahike 0.8.2066, Clojure 1.12.5, and OpenJDK
21.0.13 on a 12-core Apple M3 Pro with 36 GiB of memory. All 33 cases
passed the answer checks. Timings are sensitive to JVM warmup and case
order, especially for short queries.

Datalevin had lower latency in 32 of 33 cases. The one-department join
(`q-join-ref-1`) took 107 µs for Datalevin and 105 µs for Datahike.
The order reversed in a [longer run][measurements], where both engines
took about 105 µs.

| Case | Rows | Datalevin (ms) | Datahike (ms) |
| --- | ---: | ---: | ---: |
| `q1` | 2450 | 0.041 | 0.076 |
| `q2` | 2450 | 0.197 | 0.285 |
| `q2-switch` | 2450 | 0.167 | 0.274 |
| `q3` | 1190 | 0.171 | 0.250 |
| `q4` | 1190 | 0.195 | 0.284 |
| `q5` | 20000 | 1.757 | 4.630 |
| `qpred1` | 9906 | 0.224 | 0.774 |
| `qpred2` | 9906 | 0.230 | 0.786 |
| `q-or` | 4895 | 0.869 | 1.292 |
| `q-not` | 9923 | 0.799 | 2.449 |
| `q-or-join` | 4895 | 2.737 | 3.386 |
| `q-not-join` | 9923 | 0.783 | 2.049 |
| `q-pred-range` | 5938 | 0.152 | 0.628 |
| `q-5-merge` | 10077 | 0.459 | 1.494 |
| `q-rule` | 10069 | 1.481 | 5.261 |
| `q-agg-avg` | 1 | 2.287 | 8.759 |
| `q-agg-group` | 2 | 5.217 | 15.969 |
| `q-agg-filter` | 1 | 1.692 | 7.168 |
| `q-agg-pred` | 2 | 2.619 | 10.756 |
| `q-agg-multi` | 16 | 6.265 | 19.595 |
| `q-agg-stats` | 1 | 3.029 | 18.955 |
| `q-join-ref-1` | 200 | 0.107 | 0.105 |
| `q-join-ref-10` | 1800 | 0.356 | 0.657 |
| `q-join-pred` | 3800 | 0.647 | 1.112 |
| `q-join-chain` | 20000 | 3.122 | 12.197 |
| `q-join-selective` | 2875 | 0.934 | 2.047 |
| `rules-wide-3x3` | 102 | 0.050 | 0.272 |
| `rules-wide-5x3` | 1641 | 0.157 | 0.677 |
| `rules-wide-7x3` | 21324 | 4.159 | 6.219 |
| `rules-wide-4x6` | 5910 | 0.643 | 1.869 |
| `rules-long-10x3` | 165 | 0.054 | 0.291 |
| `rules-long-30x3` | 1395 | 0.110 | 0.638 |
| `rules-long-30x5` | 2325 | 0.171 | 0.984 |

[measurements]: ../../doc/measurements/datahike-read-2026-12-25.md

[source]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/benchmark/src/benchmark/datascript_bench.clj
[license]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/LICENSE
[results]: https://github.com/replikativ/datahike/blob/3e2808cc67adf37936411e432ee7a1af536a7386/doc/query-engine.md#performance

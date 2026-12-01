# Histogram baseline for the native optimizer

This benchmark asks how much a plan choice depends on exact base counts and on sampling the fanout of reached keys. Four configurations cross two sources of base estimates (exact index counts or per-column statistics) with two sources of join estimates (Datalevin's one-hop policy or static statistics). They use the same native join search, physical operators, cost functions, bindings, and executor. The four configurations disable terminal probing to isolate those two choices. A fifth runs the production configuration with its default terminal gate enabled.

## Statistics and estimates

Collect on a quiescent local database. Declare a relation's required single-valued anchor, other single-valued attributes, and foreign-key destinations. The anchor supplies the row count. An optional column contributes its nonmissing count. A full scan gives the baseline exact frequencies for constructing its synopsis, including the exact distinct count. At target 100 it retains at most 100 most-common values (MCVs) and 100 quantile buckets over the remaining rows. Ties stay in one bucket. The transient frequency maps are discarded.

- Equality uses the retained frequency or the residual mass divided by the residual distinct count. A range sums MCVs and covered buckets and interpolates within boundary buckets.
- Conjunctive filters multiply marginal selectivities. An opaque residual predicate receives selectivity 1/3. Reference joins assume the declared FK points into the destination relation and use its row count. Other equality joins multiply matching MCV frequencies and distribute the unmatched mass using distinct counts in both directions. The same independence assumption scales the resulting join for other restrictions. These choices follow the conventional single-column approach illustrated in the [PostgreSQL estimation examples](https://www.postgresql.org/docs/18/row-estimation-examples.html) and [equality-join implementation](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/selfuncs.c).
- The static join arm prices ordinary conjunctive graph plans without executing small candidate roots or sampling continuations. The two sampling arms use the native small-root execution, sampling, and uncertainty rules. An estimated empty match still executes so a stale catalog cannot suppress a valid answer.

The calibrated scope covers local SQL-like entity families, conjunctions, single-column equality and range filters, and inner equality joins. It assumes valid relation membership, complete anchors, and the declared FK constraints. Extended statistics, disjunctive joins, multi-valued attributes, and specialized access rewrites are outside this calibration. Refresh reruns collection on a quiescent snapshot. The experiment records the full pass cost and serialized synopsis size. Measuring refresh under concurrent writes requires a separate workload.

## Reproduce

Run from the repository root with the native Clojure dependencies available, Python 3, and a PostgreSQL connection that can create temporary tables. Supply an empty fixture directory or reuse an existing paired fixture. PostgreSQL uses the normal libpq environment and the reference run used PostgreSQL 18.6. The harness uses temporary tables, conventional PK/FK constraints and secondary indexes, a statistics target of 100, and single-worker plans for unambiguous row counts.

```sh
clojure -T:build compile-java
run=$(mktemp -d)
mkdir "$run/fixtures"
clj -J-Xmx5g -M:dev benchmarks/histogram-baseline/paired.clj --generate "$run/fixtures"
clj -J-Xmx5g -M:dev benchmarks/histogram-baseline/paired.clj "$run/fixtures" "$run/trials"
python3 benchmarks/histogram-baseline/postgres.py "$run/trials/original" "$run/trials/swapped"
```

For the JOB control, supply the database produced by the repository's JOB benchmark. The SQL script reads the exported rows from its working directory.

```sh
clj -J-Xmx6g -M:dev benchmarks/histogram-baseline/job.clj benchmarks/JOB-bench/db "$run/job"
script_path="$PWD/benchmarks/histogram-baseline/job.sql"
(cd "$run/job" && psql -Xq -v ON_ERROR_STOP=1 -d postgres -f "$script_path")
```

On the paired fixture both histogram planners estimated the uniform range exactly and gave the same estimate of 2,296 at the A–B–C prefix. Swapping which B keys each binding reached changed the actual size from 65,536 to 256 and vice versa. All five Datalevin configurations chose the same starting attribute on this fixture. The real-data JOB prefix and the adjusted MCV budget test show where the estimators differ. [Measurements and raw paired trials](../../doc/measurements/histogram-baseline/README.md)

The [full JOB comparison](../../doc/measurements/histogram-job/README.md) covers all 113 bindings and 33 families, with separate planning and replay times, two same-seed passes, a second sampling seed, and exact-cardinality interventions on individual join prefixes.

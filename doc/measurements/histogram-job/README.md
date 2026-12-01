# Full JOB comparison of histogram estimates and guarded one-hop sampling

## Results

Against the fastest of five measured candidates per binding, the histogram planner incurred a supported tenfold **execution** loss on five bindings and production on one. Including planning reduced that difference to three versus one. Losses occur on different bindings under the two policies.

| Latency measured | Histogram only | Production only | Shared | Neither | Unresolved |
|---|---:|---:|---:|---:|---:|
| Execution | 5 | 1 | 0 | 99 | 8 |
| Planning + execution | 3 | 1 | 0 | 100 | 9 |

Histogram-only execution losses were 2c, 17c, 18a, 22d and 33b. Only 2c, 17c and 18a also met the total-latency criterion. Production's 11c crossed both thresholds. For execution, the difference in supported hit fractions was +3.54 percentage points for histogram minus production, with a family-bootstrap 95% interval of 0.00 to +7.63 points. For total latency, the difference was +1.77 points, interval −1.75 to +5.22. These intervals include zero. The table counts require agreement between the two main passes and, for flagged cases, the counterbalanced check.

| JOB binding | Production replay | Histogram replay | Production with planning | Histogram with planning |
|---|---:|---:|---:|---:|
| 2c | 0.18 ms | 39.32 ms | 6.72 ms | 41.71 ms |
| 17c | 19.14 ms | 400.08 ms | 36.83 ms | 403.00 ms |
| 18a | 181.55 ms | 2,067.99 ms | 195.94 ms | 2,072.17 ms |
| 22d | 159.29 ms | 1,538.30 ms | 200.18 ms | 1,553.66 ms |
| 11c | 226.05 ms | 19.65 ms | 240.79 ms | 23.66 ms |

The medians above use five warm, position-balanced trials per policy. Large ratios have different practical costs. The histogram's additional execution time was about 39 ms on 2c and 1.89 s on 18a. The fastest of all five policies can be a hybrid, so an arm can cross the threshold against that reference while having a smaller head-to-head ratio.

Median planning time across the 226 main trials per policy was 29.04 ms for production and 6.03 ms for histogram. On the 24 bindings where both chose the same explained operator order it was 12.31 and 2.23 ms, respectively. Across all trials median total latency was 154.67 and 138.75 ms. Cheap planning and protection against expensive executions favor different choices on this workload.

The two main passes alone flagged six histogram-only and two production-only execution losses. Counterbalancing reduced histogram's relative execution loss on 25b from over 20× in both passes to about 3×, and production's loss on 26b from over 30× in both passes to below 5×. Both are unresolved. The only timeout in the two main passes occurred on 25c in the exact-base/static-join hybrid. Under a second sampling seed all six initially flagged histogram cases and both initially flagged production cases again crossed the execution threshold in a single pass. The explained plan changed on 16 bindings for production and on zero for histogram. This checks one additional seed.

Holding histogram base estimates fixed in the four-arm experiment, switching to guarded one-hop moved all six initially repeat-confirmed histogram execution losses below 10× in both passes and introduced one on 11c. Holding the static join model fixed, substituting exact base counts cleared 2c and 25b, left 22d unresolved, retained the losses on 17c, 18a and 33b, and introduced a loss on 25c. These comparisons use the two full passes for all hybrid arms. The additional counterbalanced check was selected by the primary policies.

## Single-prefix interventions

For four bindings identified from the first pass, we corrected exactly one joined-prefix cardinality in the histogram planner. Every other estimate, alternative, cost function, operator and predicate stayed under the baseline policy. We collected the true count offline and gave it to the planner during candidate enumeration. An independent aggregate query verified that the raw FK matches and the entire corrected prefix had the same cardinality. The control and corrected policies alternated order across six rounds, discarding round zero for each.

| Binding and first expansion | Baseline rows | Actual rows supplied | Control replay | Corrected replay | First relation after correction |
|---|---:|---:|---:|---:|---|
| 2c, selected keyword → movie keywords | 34 | 41,840 | 41.69 ms | 0.41 ms | Company country |
| 17c, same keyword and FK | 34 | 41,840 | 371.10 ms | 20.57 ms | Person name starting with X |
| 18a, votes → indexed movie info | 12,213 | 459,925 | 2,179.81 ms | 960.34 ms | Budget info type |
| 22d, four requested keywords → movie keywords | 135 | 37,091 | 1,857.87 ms | 3,324.79 ms | Rating info type |

On 2c and 17c, correcting the same underestimated FK expansion changed the starting relation and removed most of the measured loss. On 18a it helped by about 2.3× and still left substantial execution cost. On 22d it raised the cost of the keyword-first candidate enough for the optimizer to choose a slower rating-first alternative. All 48 complete-query replays returned the expected answer. These four diagnostic cases establish the effect of supplying the exact count for those candidates. They give no estimate of the frequency or runtime payoff of a new probing policy.

## Method

All 113 published bindings across the 33 JOB families ran against the same local IMDb snapshot, using the repository's Datalog translations and its expected SQL aggregate answers. Each query and policy had a fresh plan cache. The histogram target was 100. Statistics covered the queried columns and a required anchor per table, including nullable SQL columns represented by absent datoms. Collection visited every row of each declared column. The JOB source files define the relation membership and foreign keys. Collection scanned 244,206,425 datoms across 49 attributes and 21 tables in 132.8 seconds and produced a 307,468-byte EDN catalog. Its per-column summaries retain MCVs, distinct counts and residual histograms. The calibrated synopsis assumes independence across columns, FK containment, and selectivity 1/3 for opaque residual predicates. JOB includes substring predicates and correlated filters, so this experiment alone cannot attribute the entire policy difference to histogram resolution or predict PostgreSQL execution times.

| Arm | Base cardinalities | Join cardinalities | Terminal gate |
|---|---|---|---|
| native | counted index | guarded one-hop | production default |
| histogram | histogram | synopsis | off |
| exact-one-hop | counted index | guarded one-hop | off |
| exact-synopsis | counted index | synopsis | off |
| histogram-one-hop | histogram | guarded one-hop | off |

The main comparison uses two independently started JVMs at seed 396. Both query order and arm order within each binding were shuffled, with a different deterministic order in each pass. Each arm planned and executed binding 1b for JVM warm-up. One timed replay per arm and binding followed in each pass, including choices with the same explained steps. The harness executes the selected context without replanning and preserves any small root results materialized during planning. It records planning and execution times separately. The total is their sum. Each completed execution must match the JOB answer fixture. Interpreting the execution comparison alongside the total matters when one arm has already done useful work during planning.

There are 1,695 timed trials in the three full passes, of which 1,694 completed with the expected answer and one exceeded the deadline. The 480 counterbalanced and warm-up trials all matched the expected answer. A script-reader error occurred on exit from the first JVM after the last checkpoint. The 565 distinct binding–policy rows were verified before aggregation, and both subsequent full runs exited successfully.

The reference is the fastest of the five measured candidates for that binding in that pass. A confirmed loss is at least 10× that reference in both passes. A clear result stays below 10× in both. Threshold crossings that fail to repeat, and censoring that could change the classification, are unresolved. Each phase receives an eight-second budget. An execution timeout supplies a lower bound of 8,000 ms. For ratios we divide the candidate's lower bound by the fastest completed time and its upper bound by the smallest candidate lower bound. Keep a binding when all policies choose the same plan. The reference cannot detect an unobserved better plan on that binding.

A second check covers every binding where either primary policy crossed the threshold or was censored inconclusively in either metric in either main pass. It warms every arm, then replans and replays each arm five times under seed 396, rotating the order so every arm occupies each position once. It compares median times against the smallest of the five medians. A supported loss requires both independent screenings and the counterbalanced check to clear 10×. Disagreement remains unresolved. Bindings clear for both policies in both metrics in both main passes receive no additional confirmation trials.

The primary comparison is between the native and histogram policies. Shared means both incurred a confirmed loss against a faster measured alternative. The other two definite outcomes are a loss unique to one of the primary policies, or neither primary policy losing tenfold. The hybrid arms isolate changes to base estimation and join estimation. The family bootstrap resamples 33 families with replacement and retains all their bindings. It describes variation in the difference between repeat-confirmed loss fractions, counting every binding in the denominator.

## Evidence

[Binding classifications and lower bounds](bindings.csv), [counts by family](families.csv), [policy medians and timeouts](arms.csv), [individual planning and execution times](trials.csv), and [counterbalanced median replays](balanced.csv) preserve the entire population. The compressed JSON lines also include the selected operators, nested join orders, materialized root cardinalities, and estimated rows at each stage. [First pass](pass1.jsonl.gz), [independent replay](pass2.jsonl.gz), [alternate sampling seed](pass3.jsonl.gz), [counterbalanced replay](balanced.jsonl.gz), and [single-prefix interventions](injection.jsonl.gz).

The same physical operator order appeared under both primary policies in 24 bindings in both same-seed passes. Five also matched on the recorded small-root materializations. Three bindings had the same explained steps and materialization sizes under all five configurations. Comparisons use step descriptions and nesting, normalize generated variable names, and ignore estimated stage sizes. The timing results always come from executing each arm's own context.

## Reproduction

Run from the research-branch root with a loaded JOB database, the native Java classes, Clojure CLI, and Python 3. Use a fresh output directory for each snapshot. The catalog records the canonical database file, file size, modification time, transaction and maximum entity ID. Run collection and replays on a quiescent database. A completed arm is checkpointed after its answer check, so a pass can resume on the same snapshot.

```sh
clojure -T:build compile-java
db=/absolute/path/to/JOB-bench/db
out=$(mktemp -d)
job_clj() {
  clj -J-Xmx8g -Sdeps '{:aliases {:job {:extra-paths ["benchmarks/JOB-bench/src" "benchmarks/histogram-baseline"]}}}' -M:dev:job "$@"
}
bench=benchmarks/histogram-baseline
job_clj "$bench/job_catalog.clj" collect "$db" "$out/catalog.edn"
job_clj "$bench/full_job.clj" "$db" "$out/catalog.edn" "$out/pass1.jsonl" 396 1
job_clj "$bench/full_job.clj" "$db" "$out/catalog.edn" "$out/pass2.jsonl" 396 2
job_clj "$bench/full_job.clj" "$db" "$out/catalog.edn" "$out/pass3.jsonl" 397 3
python3 "$bench/summarize_job.py" "$out/tables" "$out/pass1.jsonl" "$out/pass2.jsonl" --alternate "$out/pass3.jsonl"
job_clj "$bench/balanced_job.clj" "$db" "$out/catalog.edn" "$out/tables/trials.csv" "$out/balanced.jsonl"
python3 "$bench/summarize_job.py" "$out/tables" "$out/pass1.jsonl" "$out/pass2.jsonl" --alternate "$out/pass3.jsonl" --balanced "$out/balanced.jsonl"
python3 "$bench/inject_job.py" "$db" "$out/catalog.edn" "$out/injection.jsonl"
```

Execute the passes sequentially on the same host. The second seed is a sensitivity check. It does not add independent bindings to the workload population. The intervention script uses a temporary classpath overlay and checks that the correction fired. It computes the exact prefix independently using both indexed FK counts and the corresponding conjunctive query, then replans and verifies the complete aggregate answer.

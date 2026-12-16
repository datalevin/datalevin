# Temporel benchmark

Datalevin, DuckDB and compiled Soufflé run on the same seeded inputs.
The workloads come from sections 6.2–6.5 of
[Optimizing Nested Recursive Queries](https://doi.org/10.1145/3639271)
([paper](https://par.nsf.gov/servlets/purl/10518784)).

## Results

Median milliseconds on an Apple M3 Pro with JDK 21, DuckDB 2.0.1 and
Soufflé 2.5. Numbers in parentheses are window widths.

| Workload | Inputs | Datalevin | Soufflé | DuckDB recursive | DuckDB alternative |
|---|---:|---:|---:|---:|---:|
| WIN-SUM (30) | 512 | 2.56 | 0.111 | 4.14 | 0.313 |
| WIN-ZSCORE (10) | 512 | 2.91 | 0.276 | 7.90 | 0.457 |
| WIN-ZSCORE (30) | 512 | 2.50 | 0.255 | 7.77 | 0.469 |
| Hadamard | 512 | 3.32 | 0.472 | 0.392 | 0.440 |
| K-means | 512 | 14.75 | — | 5.85 | 5.79 |
| WIN-SUM (30) | 2,048 | 2.05 | 0.349 | 12.88 | 0.341 |
| WIN-ZSCORE (10) | 2,048 | 4.53 | 0.992 | 26.48 | 0.707 |
| WIN-ZSCORE (30) | 2,048 | 3.83 | 0.892 | 26.38 | 0.881 |
| Hadamard | 2,048 | 9.16 | 2.00 | 0.525 | 0.723 |
| K-means | 2,048 | 43.25 | — | 8.13 | 8.04 |

DuckDB recursive uses ordinary recursive CTEs. The alternative uses SQL
window functions for WIN-SUM and WIN-ZSCORE, and `USING KEY` to replace
the previous vector element or centroid in Hadamard and K-means.
Soufflé requires stable inputs for aggregation, so the recursive
K-means update has no direct equivalent.

## Running the benchmark

From this directory, after building the Java classes at the project root,
run Datalevin alone with Clojure CLI and JDK 21.

```sh
clojure -M:test
clojure -M:bench 512 2048
```

For all three engines, install 64-bit Soufflé with its C++ headers and
compiler toolchain. Put `souffle` and `souffle-compile.py` on the path.
The comparison alias supplies DuckDB through JDBC.

```sh
clojure -M:compare:check
clojure -M:compare
```

Each size argument sets the number of vector elements or points. The
defaults are 512 and 2,048. To run one comparison engine separately,
use `clojure -M:compare duckdb 512` or `clojure -M:compare souffle 512`.
The DuckDB command works without a Soufflé installation.

## Timing

Each query gets three timed calls with a 30-second limit per call.
Window queries get one warmup. Hadamard and K-means get up to 128 and 32
warmups respectively, stopping after a call takes total warmup time past
two seconds. The EDN output includes the warmup count, timed samples and
median in milliseconds. Seed 396 generates the input.

The timer includes execution, Datalevin's JVM loop compilation and
materializing all output rows. Loading, SQL preparation, Soufflé
compilation and correctness checks are excluded.

Datalevin runs embedded with result caching off. DuckDB uses one thread
and returns rows through JDBC. Each Soufflé call runs the compiled program
in a fresh process on one thread. Its timer includes copying the result
into a C++ vector and excludes process startup and serialization.

## Workloads

- **WIN-SUM** adds the incoming value and subtracts the outgoing value for
  a 30-element window. The starting index is one.
- **WIN-ZSCORE** joins two recursive series, the sum and the sum of squares,
  at widths 10 and 30. The current value is centered and divided by the
  population standard deviation. This uses the conventional z-score formula
  in place of the expression printed in Figure 8c. Constant windows yield
  zero. Both window queries return every complete window.
- **Hadamard product** multiplies a vector elementwise by a fixed vector
  ten times and requests just the final vector, following Figure 9.
- **K-means** assigns 2D points to two centers for ten updates. Initial
  centers are (25, 25) and (75, 75). Ties go to the first center. Two
  averages in one Datalevin rule head compute the new coordinates. The
  point ID keeps repeated points distinct. The seeded inputs keep both
  groups populated.

Every call checks all rows. The independent calculations rescan each
window, use direct powers for vector elements and group points in Clojure
for each centroid update. Integer values must match exactly. Floating
results have an absolute tolerance of 1e-10.

## Release checks

Release checks require only Datalevin. From the repository root, run
`python3 script/release-perf.py 1.2.12 temporel`
to compare the checkout against a published version. The release check
runs one warmup pass and one measured pass at each default size. A slowdown
of 1.25× or more in total time across both sizes blocks release. For baselines
through 1.2.12, K-means runs only in the correctness suite because it needs
aggregate rule heads.

## Fixed window count

```sh
clojure -J-Xmx8g -J-Dclojure.compiler.direct-linking=true -M padding.clj
```

The control runs WIN-SUM on the same first 512 positions in three stores
with 512, 2,048 and 8,192 rows. Position 513 is absent in all three.
The recurrence stops there and returns the same 483 windows. The script
rotates store order across six timed passes after one warmup.

Each pass alternates which form runs first. The pattern form uses
`[?next :v ?new]`. The lookup form uses `[(get-some $ ?next :v) [_ ?new]]`
and does the same for the outgoing value. The two forms are equivalent
here because each position has one value.

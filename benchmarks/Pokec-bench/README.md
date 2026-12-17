# Cozo Pokec read benchmark

This benchmark runs the 20 Datalog read shapes from Cozo v0.7.6's Pokec
benchmark against embedded Cozo RocksDB and embedded Datalevin LMDB. The
inputs are the two published snapshots with 10,000 and 100,000 vertices.
Import, process startup, and oracle validation are outside the query timer.
The workload covers point reads, aggregates, graph expansion, cycles, and
limited path matches. [Cozo benchmark source][cozo-source] · [Pokec data][snap]
· [Read results](#read-results) · [Rule results](#rule-results)

The adapters run the same 196 cases per snapshot using 12 vertex IDs sampled
with seed 396, one warmup pass, and two shuffled measurement passes. Both
materialize the complete result of each query and check it against an
independent evaluator over the profiles and edges. For the two unordered
`LIMIT 1` queries the evaluator checks that the returned row is eligible.
Datalevin disables result caching and uses a single 30-second budget across
the stages of each query. Cozo uses the same query deadline.

The Datalevin adapter uses the Pokec IDs as entity IDs and a cardinality-many
reference for the directed connections. It uses distinct Datalog frontiers
for the original three- and four-hop expansion rules. The upstream v0.7.6
implementation executes the same traversal for both four-hop expansion
variants and returns only IDs for `neighbours_2_filter_data`. The adapters
preserve those query shapes.

## Read results

Each total covers 392 timed reads across two passes. All 588 answers per
engine and snapshot passed validation, including the warmup.

| Vertices | Directed edges | Cozo 0.7.6 | Datalevin |
| ---: | ---: | ---: | ---: |
| 10,000 | 121,716 | 1.246 s | 1.879 s |
| 100,000 | 1,768,515 | 12.828 s | 11.873 s |

These runs used a 12-core Apple M3 Pro with 36 GB of memory. The
10,000-vertex Datalevin run used the 1.2.13 checkout on December 16, 2026.
The 100,000-vertex run used a December 11 development build with the
bounded index walk for `LIMIT` queries. Both Cozo runs were on December 11.
The Datalevin builds differ, so the totals cannot isolate the effect of
graph size.

<details>
<summary>Median time per query in milliseconds</summary>

Each aggregate has two timed samples. Each other query has 24 samples
across 12 starting vertices. Column headings give vertex counts.

| Query | Cozo 10k | Datalevin 10k | Cozo 100k | Datalevin 100k |
| --- | ---: | ---: | ---: | ---: |
| `aggregation_count` | 2.965 | 1.092 | 27.330 | 3.625 |
| `aggregation_filter` | 3.639 | 6.797 | 36.136 | 67.276 |
| `aggregation_group` | 3.694 | 6.396 | 36.516 | 71.006 |
| `aggregation_min_max` | 3.582 | 4.063 | 35.530 | 118.404 |
| `expansion_1_filter` | 0.108 | 0.552 | 0.179 | 0.610 |
| `expansion_1_plain` | 0.067 | 0.398 | 0.085 | 0.369 |
| `expansion_2_filter` | 0.435 | 1.093 | 1.425 | 2.272 |
| `expansion_2_plain` | 0.173 | 0.579 | 0.604 | 0.879 |
| `expansion_3_filter` | 6.852 | 3.859 | 33.894 | 18.154 |
| `expansion_3_plain` | 2.449 | 3.433 | 9.038 | 11.431 |
| `expansion_4_filter` | 20.265 | 27.911 | 182.294 | 141.531 |
| `expansion_4_plain` | 20.536 | 29.245 | 177.893 | 130.355 |
| `neighbours_2_data_only` | 0.592 | 5.651 | 1.458 | 69.837 |
| `neighbours_2_filter_data` | 0.651 | 3.937 | 1.527 | 22.691 |
| `neighbours_2_filter_only` | 0.617 | 3.579 | 1.607 | 24.778 |
| `neighbours_2_plain` | 0.330 | 0.727 | 0.604 | 1.159 |
| `pattern_cycle` | 0.114 | 0.429 | 0.157 | 0.573 |
| `pattern_long` | 0.091 | 0.182 | 0.126 | 0.198 |
| `pattern_short` | 0.063 | 0.410 | 0.071 | 0.429 |
| `single_vertex_read` | 0.059 | 0.582 | 0.078 | 0.341 |

</details>

## Run on Apple Silicon

Install Clojure CLI, JDK 21, and Python 3.12. Run the commands from this
directory after building the Datalevin Java classes from the repository root
with `clojure -T:build compile-java`.

```sh
work=$(mktemp -d /tmp/pokec-comparison.XXXXXXXX)
release=https://github.com/cozodb/cozo/releases/download/v0.7.6
wheel=cozo_embedded-0.7.6-cp37-abi3-macosx_11_0_arm64.whl
datasets=https://s3.eu-west-1.amazonaws.com/deps.memgraph.io/dataset/pokec/benchmark
curl -fsSL "$release/$wheel" -o "$work/$wheel"
unzip -q "$work/$wheel" -d "$work/python"
curl -fsSL https://raw.githubusercontent.com/cozodb/cozo/v0.7.6/cozo-core/benches/pokec.rs \
  -o "$work/pokec.rs"

for size in small medium; do
  curl -fsSL "$datasets/pokec_${size}_import.cypher" -o "$work/$size.cypher"
  python3.12 -B pokec.py prepare "$work/$size.cypher" "$work/pokec.rs" "$work/$size"
  PYTHONPATH="$work/python" python3.12 -B pokec.py cozo \
    "$work/$size" "$work/$size-rocksdb" > "$work/$size-cozo.jsonl"
  clojure -M:bench "$work/$size" "$work/$size-lmdb" > "$work/$size-datalevin.jsonl"
  python3.12 -B pokec.py compare "$work/$size-cozo.jsonl" "$work/$size-datalevin.jsonl"
done
```

The object names `small` and `medium` correspond to Cozo's source code.
They are called `tiny` and `small` in Cozo's [published performance writeup].

## Datalevin rules

Use the same prepared datasets to compare direct queries and rules for
friends of friends and aggregation. The optional trailing numbers select
PageRank update counts. Each count compares full history, the optimized
rule evaluator and a client loop around `d/q`.

```sh
clojure -M:rules "$work/small" "$work/small-lmdb" 5 20
clojure -M:rules "$work/medium" "$work/medium-lmdb" 5
```

The runner creates the store if needed and writes one EDN map per sample.
Omit the update counts to run only the traversal and aggregation queries.

### Rule results

The table shows median milliseconds per call after one warmup pass and
eight measured passes. Each traversal covers 12 starting vertices per
pass. Each aggregate runs once per pass. Both forms passed every check.
The 10k results use the December 16 checkout and the 100k results use
the December 11 development build.

| Task | 10k direct | 10k rules | 100k direct | 100k rules |
| --- | ---: | ---: | ---: | ---: |
| Exactly two hops | 0.583 | 0.388 | 0.890 | 0.813 |
| One or two hops | 0.613 | 0.826 | 1.242 | 1.452 |
| Group by age | 6.310 | 1.639 | 35.687 | 16.866 |
| Group adults by age | 6.530 | 2.927 | 37.501 | 15.781 |
| Count users and age values | 0.886 | 1.410 | 3.797 | 11.185 |
| Min, max and mean user ID | 3.893 | 3.756 | 70.719 | 75.989 |

### PageRank results

On 10,000 vertices, the December 16 run compared rules that keep every
round with rules that retain only the values needed for the next round.
The client loop uses `d/q` for incoming contributions and updates scores
in Clojure. Times are medians of three runs after one warmup per mode.
All three modes agreed on every vertex's score within `1e-12`.

| Updates | Full history | Optimized rules | Client loop |
| ---: | ---: | ---: | ---: |
| 5 | 0.431 s | 0.178 s | 0.658 s |
| 20 | 1.776 s | 0.608 s | 2.532 s |

On 100,000 vertices, five updates with optimized rules took **3.077 s**
at the median in a separate December 13 run. It used three warmups and
six measured runs and checked the scores against the client loop.

## Oracle tests and release checks

Run `clojure -M:test` here. Python 3 downloads and verifies the 10,000-user
snapshot. To reuse a local copy, set `POKEC_SMALL_CYPHER` to the absolute
path of `pokec_small_import.cypher`. The tests need no Cozo installation.
They check the 196 direct reads, 28 rule calls and every vertex's score
after five PageRank updates against answers computed from the input graph.

From the repository root, run
`python3 script/release-perf.py <previous-version> pokec`. The release
guard runs one warmup pass and one measured pass. It compares total time
across all supported query bindings and PageRank modes.
A slowdown of 1.25× or more blocks release.
Baselines through 1.2.12 support 24 comparisons. Aggregate rule heads
add three more reads and rule-based PageRank once both versions support them.

[cozo-source]: https://github.com/cozodb/cozo/blob/v0.7.6/cozo-core/benches/pokec.rs
[snap]: https://snap.stanford.edu/data/soc-pokec.html
[published performance writeup]: https://github.com/cozodb/cozo/wiki/Cozo-is-an-extremely-performant-graph-database-that-runs-everywhere/12bc6c9cac950d88fd0c8166f20d96c422ccd368

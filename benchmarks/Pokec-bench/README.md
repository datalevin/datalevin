# Cozo Pokec read benchmark

This benchmark runs the 20 Datalog read shapes from Cozo v0.7.6's Pokec
benchmark against embedded Cozo RocksDB and embedded Datalevin LMDB. The
inputs are the two published snapshots with 10,000 and 100,000 vertices.
Import, process startup, and oracle validation are outside the query timer.
The workload covers point reads, aggregates, graph expansion, cycles, and
limited path matches. [Cozo benchmark source][cozo-source] · [Pokec data][snap]
· [Measured results](../../doc/measurements/pokec-cozo/README.md)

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

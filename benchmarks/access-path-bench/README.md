# Access-path Benchmark

This benchmark measures the query-engine benefit of Datalevin physical access
paths. It covers AVE, idoc, fulltext, and vector access, plus an ordinary
unordered fan-out query named `control`. Each query runs in two modes:

1. **Conventional**: physical access methods are disabled and the query uses
   its normal complete plan.
2. **Access**: physical access methods are enabled. Eligible queries use
   `:adaptive-top-k` or `:adaptive-limit`, including the unordered control query.

Before timing, the runner requires both modes to return exactly the same ordered
result for AVE, fulltext, and vector queries. Idoc and control use unordered
limits, so both windows are checked for distinctness and membership in the
complete conventional result. Query-result caching is disabled in both modes.
Measurements alternate the execution order of the two modes and report median
and p95 latency.

The synthetic workload deliberately asks the source function for a wide top-N
window, joins it with a selective boolean attribute and multi-valued metadata,
and asks the root query for a small ordered result. Conventional execution
expands the full ranked window through those joins; access execution only
expands the candidate prefix needed to prove the top-k. This is the workload
shape the access path is designed to improve. The idoc workload exercises
adaptive unordered limits. The control workload joins 2,000 qualifying entities
to 64 tags each and requests 10 rows. Its unordered AVE alternative lets the
existing adaptive executor stop after enough distinct results, avoiding the
complete 128,000-pair intermediate. This alternative is available for finite,
unordered relation queries over typed, indexed attributes with variable
projections, patterns, and predicates. Aggregates, `:with`, rules, and function
clauses retain their existing planning paths.

The runner also accepts a conventional control plan when an engine does not
support unordered adaptive limits.

## Vector benchmark scope

The vector result remains relative to the existing approximate
`vec-neighbors` function. Both modes execute the same HNSW search with the same
`:top` value. The access path does **not** claim to reduce HNSW graph traversal;
it avoids materializing and processing the unused approximate result rows in
the Datalog query pipeline.

The reported candidate window is query-level work, not internal HNSW
candidates.

<a id="reference-result"></a>

## Datalevin 1.2.12 results

Median query latency over twenty measurements per mode, after eight
warmup runs, with 20,000 entities.

| Workload | Conventional (ms) | Optimized (ms) |
| --- | ---: | ---: |
| AVE | 57.72 | 25.91 |
| Control | 41.88 | 0.88 |
| Full-text | 56.84 | 1.82 |
| Indexed document | 66.77 | 2.54 |
| Vector | 62.01 | 7.74 |

The optimized control query used limit pushdown.

## Run

From this directory:

```console
clojure -M:bench
```

The defaults load 20,000 entities, add 64 metadata values to one entity in ten,
request a source-local fulltext/vector top 10,000, and return the root top 10.
All five workloads run by default. Each mode gets eight warmup runs and twenty
measured runs. Use `--workloads` with a comma-separated subset of
`ave,idoc,fulltext,vector,control` to narrow a run.

For a quick smoke run:

```console
clojure -M:bench --records 2000 --source-top 1000 \
  --dimensions 8 --warmup 2 --iterations 5
```

To save the complete result map, including raw latency samples and host
metadata:

```console
clojure -M:bench --output results.edn
```

Run `clojure -M:bench --help` for all options. Database loading and indexing are
reported separately and are excluded from query latency.

## Interpreting the result

The most useful fields are:

- `median speedup`: conventional median latency divided by access median
  latency.
- `candidate window`: the conventional source top-N compared with the
  optimizer's maximum access attempt before its safe conventional fallback.
- `source checks`: diagnostic source work where a provider exposes a safe
  filter hook. This shows lazy consumption for fulltext; it intentionally stays
  unchanged for the current eager vector source.

The runner fails before timing if an access workload does not select its
expected adaptive mode, the control selects a mode other than conventional or
adaptive limit, an ordered result differs, an unordered window contains
duplicates or rows outside the complete result, or a root result window is not
full.

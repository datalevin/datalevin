# STATS-CEB

STATS-CEB measures join performance across 146 SQL `COUNT(*)` queries on the
`stats_simplified` dataset. Datalevin runs the equivalent Datalog queries
and checks the exact join counts against the published answers.

## Performance

In the December 4, 2026 comparison, Datalevin completed all 146 bindings
within eight seconds each. PostgreSQL 18.6 completed 137. Every returned
count matched the published answer.

| Metric | Datalevin | PostgreSQL 18.6 |
| --- | ---: | ---: |
| Completed within 8 seconds | 146 / 146 | 137 / 146 |
| Total time with an 8-second cap per binding | 19.0 s | 157.5 s |
| Total time on the 137 shared completions | 18.1 s | 85.5 s |
| Median on shared completions | 87.5 ms | 68.9 ms |
| P95 on shared completions | 352.5 ms | 3,859.8 ms |

Both engines ran on the same arm64 macOS host in separate passes with the
same query order. Timings include planning and execution. Datalevin built
a fresh plan for each binding with result caching disabled. PostgreSQL
used the published schema and indexes with `ANALYZE` statistics, JIT enabled,
and up to two parallel workers per gather.

[Method and per-binding timings](../../doc/measurements/vldb2027/stats-ceb/execution-2026-12-04/README.md) ·
[Planner investigation for bindings 25 and 92](../../doc/measurements/vldb2027/stats-ceb/execution-2026-12-04/bindings-25-92.md)

## Run the correctness check

The check loads the pinned dataset into a fresh Datalevin store and verifies
all 146 counts. `release.clj` runs it before updating the release version.

Run these commands from the repository root.

```sh
clojure -T:build compile-java
benchmarks/stats-ceb/scripts/verify-regression.sh
```

The script downloads the pinned upstream archive. Set `STATS_CEB_ARCHIVE`
to the absolute path of an existing copy to run from a local archive.

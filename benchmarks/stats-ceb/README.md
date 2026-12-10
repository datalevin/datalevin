# STATS-CEB

STATS-CEB measures join performance across 146 SQL `COUNT(*)` queries on the
`stats_simplified` dataset. Datalevin runs the equivalent Datalog queries
and checks the exact join counts against the published answers.

## Performance

| System | Counts completed within 8 s each | Total time including timeouts |
| --- | ---: | ---: |
| Datalevin 1.2.12 | 146 / 146 | 6.30 s |
| PostgreSQL 18.6 | 137 / 146 | 157.54 s |
| SQLite 3.54.1 | 121 / 146 | 285.27 s |

Every returned count matched the published answer. Datalevin's time is the
mean of two passes after warmup. Each SQL timeout contributes eight seconds
to its total.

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

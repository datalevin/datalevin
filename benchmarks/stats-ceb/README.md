# STATS-CEB

STATS-CEB measures join performance across 146 SQL `COUNT(*)` queries on the
`stats_simplified` dataset. Datalevin runs the equivalent Datalog queries
and checks the exact join counts against the published answers.

## Performance

Datalevin 1.2.12 matched all 146 published counts in an average of **6.30 s**
per pass. The result covers planning and execution across two measured
passes after one warmup pass.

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

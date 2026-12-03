# STATS-CEB correctness check

The check loads the pinned `stats_simplified` dataset into a fresh Datalevin
store and compares the exact count for each of the 146 published workload
bindings with its published SQL `COUNT(*)` answer. `release.clj` runs this
check before updating the release version.

From the repository root, run `clojure -T:build compile-java` and then
`benchmarks/stats-ceb/scripts/verify-regression.sh`. The script downloads the
pinned upstream archive. Set `STATS_CEB_ARCHIVE` to the absolute path of an
existing copy to run from a local archive.

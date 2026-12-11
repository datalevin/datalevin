#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
root=$(mktemp -d "${TMPDIR:-/tmp}/datalevin-stats-ceb.XXXXXX")
trap 'rm -rf -- "$root"' EXIT

pin=670cb8d4bf4cbfa32f94fdf17f33973d3fd67d1b
archive=${STATS_CEB_ARCHIVE:-}
if [[ -z "$archive" ]]; then
  archive="$root/artifact.tgz"
  curl -fLsS --retry 3 \
    "https://codeload.github.com/Nathaniel-Han/End-to-End-CardEst-Benchmark/tar.gz/$pin" \
    -o "$archive"
fi

prefix="End-to-End-CardEst-Benchmark-$pin"
mkdir "$root/artifact"
tar -xzf "$archive" --strip-components=1 -C "$root/artifact" \
  "$prefix/datasets/stats_simplified" \
  "$prefix/workloads/stats_CEB/stats_CEB.sql"

STATS_OUT="$root" python3 benchmarks/stats-ceb/scripts/prepare.py
clojure -J-Xmx5g -M:dev benchmarks/stats-ceb/src/datalevin_stats_ceb/verify.clj "$root"
if [[ ${1:-} == 1.2.11 ]]; then
  # STATS-CEB was introduced after 1.2.11 and that baseline timed out.
  echo "STATS-CEB counts verified. Timing comparisons start with 1.2.12."
elif [[ -n ${1:-} ]]; then
  python3 script/release-perf.py "$1" stats "$root/db" "$root"
fi

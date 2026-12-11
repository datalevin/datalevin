#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
export TPCH_DIR="$PWD" TPCH_WORKLOAD=jcch JCCH_SEED=42

scale="${1:-1}"
root="$(mktemp -d "${TMPDIR:-/tmp}/datalevin-jcch.XXXXXX")"
trap 'rm -rf -- "$root"' EXIT

TPCH_DATA_DIR="$root/skew" JCCH_QUERY_MODE=skew scripts/generate-data.sh "$scale"
TPCH_DATA_DIR="$root/normal" JCCH_QUERY_MODE=normal scripts/generate-queries.sh "$scale"

TPCH_DATA_DIR="$root/skew" clojure -J-Xmx10g -X:datalevin-db :dir "\"$root/datalevin\""
TPCH_DATA_DIR="$root/skew" clojure -J-Xmx10g -X:sqlite-db :path "\"$root/reference.sqlite\""

status=0
for stream in normal skew; do
  echo "Verifying all 22 JCC-H $stream queries at scale factor $scale"
  TPCH_DATA_DIR="$root/$stream" clojure -J-Xmx10g -X:verify \
    :dir "\"$root/datalevin\"" :sqlite "\"$root/reference.sqlite\"" \
    :queries :all ':dump?' true :timeout-ms 120000 || status=1
done
if [[ $status == 0 && -n ${2:-} ]]; then
  for stream in normal skew; do
    echo "Comparing per-query JCC-H $stream performance"
    python3 ../../script/release-perf.py "$2" jcch "$root/datalevin" \
      "$root/$stream" || status=1
  done
fi
exit "$status"

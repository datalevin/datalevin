#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
root=$(mktemp -d "${TMPDIR:-/tmp}/datalevin-dsb.XXXXXX")
trap 'rm -rf -- "$root"' EXIT

DSB_DATA_DIR="$root/data" scripts/generate.sh 1 42 32
paths=(:data-dir "\"$root/data\"" :db-dir "\"$root/datalevin\"")
clojure -J-Xmx5g -X:dev:load :engine :datalevin "${paths[@]}"
clojure -J-Xmx5g -X:dev:verify-answers "${paths[@]}" \
  :answers-file '"test/data/sf1-seed42-answers.edn"'
if [[ -n ${1:-} ]]; then
  python3 ../../script/release-perf.py "$1" dsb "$root/datalevin" "$root/data"
fi

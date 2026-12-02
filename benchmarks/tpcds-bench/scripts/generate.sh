#!/usr/bin/env bash
set -euo pipefail

project=$(cd "$(dirname "$0")/.." && pwd)
scale=${1:-1}
seed=${2:-42}
streams=${3:-1}
for n in "$scale" "$seed" "$streams"; do
  if [[ ! $n =~ ^[1-9][0-9]*$ ]]; then
    echo 'Usage: generate.sh [positive-scale [positive-seed [positive-streams]]]' >&2
    exit 2
  fi
done

out=${DSB_DATA_DIR:-$project/data/sf$scale}
if [[ -e $out ]]; then
  echo "Output already exists: $out" >&2
  exit 1
fi
source_dir=$("$project/scripts/fetch-tools.sh")
mkdir -p "$(dirname "$out")"
out=$(cd "$(dirname "$out")" && pwd)/$(basename "$out")
work=$(mktemp -d "$out.part.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir "$work/queries" "$work/query-stream"
ln -s "$source_dir/code/tools/tpcds.idx" "$work/tpcds.idx"
ln -s "$source_dir/query_templates_pg/spj_queries" "$work/templates"

(
  cd "$work"
  # One invocation produces both data and the metadata used for correlations.
  "$source_dir/code/tools/dsdgen" -SCALE "$scale" -TERMINATE N -DIR .
  for id in 013 018 019 025 027 040 050 072 084 085 091 099 100 101 102; do
    "$source_dir/code/tools/dsqgen" -OUTPUT_DIR query-stream -STREAMS "$streams" \
      -DIRECTORY templates \
      -TEMPLATE "query${id}_spj.tpl" -DIALECT postgres -RNGSEED "$seed" \
      -PARAM_DIST default -SCALE "$scale" > "$work/query-stream/generate.log"
    for ((i = 0; i < streams; i++)); do
      mv "$work/query-stream/query_$i.sql" "$work/queries/$id-$i.sql"
    done
  done
)

cp "$source_dir/scripts/create_tables.sql" "$work/schema.sql"
rm -r "$work/query-stream"
rm "$work/tpcds.idx" "$work/templates"
printf '{:revision "%s" :scale %s :seed %s :streams %s}\n' \
  "$(basename "$source_dir")" "$scale" "$seed" "$streams" > "$work/workload.edn"
mv "$work" "$out"
printf 'Generated DSB data and queries in %s\n' "$out"

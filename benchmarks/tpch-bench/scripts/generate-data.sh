#!/usr/bin/env bash
#
# Generate JCC-H data and its matching query inputs with the upstream tools.
#
# Usage: scripts/generate-data.sh [scale-factor]
#
# The default scale factor is 1 (about 1 GB of flat files, 6M lineitem rows).
# Use 0.01 for a quick smoke run. TPCH_WORKLOAD=tpch generates the uniform baseline.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCALE="${1:-1}"
WORKLOAD="${TPCH_WORKLOAD:-jcch}"
case "$WORKLOAD" in
  jcch)
    DBGEN_DIR="${DBGEN_DIR:-$HERE/dbgen-jcch}"
    OUT_DIR="${TPCH_DATA_DIR:-$HERE/data/jcch}"
    ;;
  tpch)
    DBGEN_DIR="${DBGEN_DIR:-$HERE/dbgen}"
    OUT_DIR="${TPCH_DATA_DIR:-$HERE/data/tbl}"
    ;;
  *) echo "TPCH_WORKLOAD must be jcch or tpch" >&2; exit 1 ;;
esac

if [[ ! -x "$DBGEN_DIR/dbgen" ]]; then
  DBGEN_DIR="$DBGEN_DIR" "$HERE/scripts/fetch-dbgen.sh"
fi

DBGEN_DIR="$(cd "$DBGEN_DIR" && pwd)"
mkdir -p "$OUT_DIR"
cd "$OUT_DIR"
echo "Generating $WORKLOAD SF=${SCALE} data into $PWD"
if [[ "$WORKLOAD" == jcch ]]; then
  "$DBGEN_DIR/dbgen" -k -b "$DBGEN_DIR/dists.dss" -f -s "$SCALE"
  DBGEN_DIR="$DBGEN_DIR" TPCH_DATA_DIR="$PWD" "$HERE/scripts/generate-queries.sh" "$SCALE"
else
  "$DBGEN_DIR/dbgen" -b "$DBGEN_DIR/dists.dss" -f -s "$SCALE"
fi
echo "Generated:"
ls -1 ./*.tbl

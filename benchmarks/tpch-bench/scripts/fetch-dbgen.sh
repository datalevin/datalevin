#!/usr/bin/env bash
#
# Fetch and build the pinned dbgen/qgen tools for the selected workload.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "${TPCH_WORKLOAD:-jcch}" in
  jcch)
    repo="ldbc/dbgen.JCC-H"
    revision="370e8b3d5d6b15e6c52f020d3bb0ca9d0856ddc3"
    DBGEN_DIR="${DBGEN_DIR:-$HERE/dbgen-jcch}"
    ;;
  tpch)
    repo="electrum/tpch-dbgen"
    revision="32f1c1b92d1664dba542e927d23d86ffa57aa253"
    DBGEN_DIR="${DBGEN_DIR:-$HERE/dbgen}"
    ;;
  *) echo "TPCH_WORKLOAD must be jcch or tpch" >&2; exit 1 ;;
esac

if [[ -x "$DBGEN_DIR/dbgen" && -x "$DBGEN_DIR/qgen" ]]; then
  echo "dbgen/qgen already built in $DBGEN_DIR"
  exit 0
fi

mkdir -p "$DBGEN_DIR"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

echo "Downloading $repo at $revision..."
curl -fsSL -o "$tmp/dbgen.tar.gz" "https://codeload.github.com/$repo/tar.gz/$revision"
tar xzf "$tmp/dbgen.tar.gz" -C "$DBGEN_DIR" --strip-components 1

cd "$DBGEN_DIR"
# DB2 is the most portable dialect: it avoids Oracle's rownum row-count
# artifact, which is invalid in PostgreSQL and SQLite.
make clean >/dev/null 2>&1 || true
make DATABASE=DB2 >/dev/null

echo "Built dbgen/qgen in $DBGEN_DIR"

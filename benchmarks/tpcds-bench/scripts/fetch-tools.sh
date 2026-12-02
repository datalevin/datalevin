#!/usr/bin/env bash
set -euo pipefail

project=$(cd "$(dirname "$0")/.." && pwd)
revision=ec9a156ceee923db1114cbe388f6183b53d49787
cache=${DSB_TOOLS_DIR:-$project/.tools}
mkdir -p "$cache"
cache=$(cd "$cache" && pwd)
source_dir=$cache/$revision

if [[ ! -f $source_dir/.built ]]; then
  work=$(mktemp -d "$cache/build.XXXXXX")
  trap 'rm -rf "$work"' EXIT
  curl --fail --silent --show-error --location \
    "https://codeload.github.com/microsoft/dsb/tar.gz/$revision" \
    -o "$work/dsb.tar.gz"
  tar -xzf "$work/dsb.tar.gz" --strip-components=1 -C "$work"
  rm "$work/dsb.tar.gz"

  (
    cd "$work/code/tools"
    flags="-O2 -fcommon -std=gnu11 -Wno-implicit-function-declaration -Wno-implicit-int -Wno-incompatible-pointer-types -Wno-int-conversion"
    if [[ $(uname -s) == Darwin ]]; then
      mkdir .compat
      printf '#include <stdlib.h>\n' > .compat/malloc.h
      printf '#include <limits.h>\n#define MAXINT INT_MAX\n#define MININT INT_MIN\n' > .compat/values.h
      flags="$flags -I.compat"
    fi
    make -j1 CC="${CC:-cc}" LINUX_CFLAGS="$flags" dsdgen dsqgen > "$work/build.log" 2>&1
  ) || { cat "$work/build.log" >&2; exit 1; }

  touch "$work/.built"
  mv "$work" "$source_dir"
fi

printf '%s\n' "$source_dir"

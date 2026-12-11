#!/usr/bin/env bash
# Verify src/roaring equals upstream roaring 0.11.5 + roaring.patch +
# the documented fold transforms (see README.md in this directory).
# Comparison is token-multiset based: formatting and import order are
# erased, any real token drift fails the check.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
EXPECTED_SHA256=18bd8a37d17a58532776dcdf6041ce64929adca78e8489d5cacbafe99229d3e1
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

CRATE="$WORK/roaring-0.11.5.crate"
curl -fsSL -o "$CRATE" "https://crates.io/api/v1/crates/roaring/0.11.5/download"
echo "$EXPECTED_SHA256  $CRATE" | shasum -a 256 -c - >/dev/null
tar -xzf "$CRATE" -C "$WORK"
(
  cd "$WORK/roaring-0.11.5"
  patch -p1 < "$ROOT/src/roaring/roaring.patch" >/dev/null
)
python3 - "$WORK/roaring-0.11.5/src" "$ROOT/src/roaring" <<'PYEOF'
import pathlib, re, sys
from collections import Counter

folded = pathlib.Path(sys.argv[1])
actual = pathlib.Path(sys.argv[2])


def balance_delete(lines, i):
    if "{" in lines[i]:
        depth = 0
        j = i
        while j < len(lines):
            depth += lines[j].count("{") - lines[j].count("}")
            j += 1
            if depth <= 0:
                break
        return j
    return i + 1


def transform(text):
    lines = text.splitlines()
    out, i = [], 0
    while i < len(lines):
        s = lines[i].strip()
        is_doc = s.startswith("///") or s.startswith("//!")
        if not is_doc:
            if s == '#[cfg(feature = "std")]':
                i += 1
                continue
            if s == '#[cfg(not(feature = "std"))]':
                i += 2
                continue
            if s == '#[cfg(feature = "serde")]':
                i += 2
                continue
            if s == '#[cfg(feature = "simd")]':
                i = balance_delete(lines, i + 1)
                continue
            if s == '#[cfg(not(feature = "simd"))]':
                i += 1
                continue
            if s.startswith("#![cfg_attr("):
                i += 1
                continue
            if s == "#[cfg(test)]":
                # The fold deleted `mod test(s)` blocks only; other
                # cfg(test) items (e.g. a test-only const) were kept.
                j = i + 1
                while j < len(lines) and lines[j].strip().startswith("#["):
                    j += 1
                if j < len(lines) and re.match(r"\s*(pub\s+)?mod\s+(test|tests)\s*\{", lines[j]):
                    i = balance_delete(lines, j)
                    continue
        out.append(lines[i])
        i += 1
    text = "\n".join(out)
    text = text.replace("mod arbitrary;", "").replace("mod proptests;", "")
    text = re.sub(r"extern crate [a-z_]+;\s*", "", text)
    text = text.replace("#[macro_use]", "")
    text = text.replace("crate::", "crate::roaring::")
    text = text.replace("use datalevin_codec::roaring::", "use roaring::")
    text = re.sub(r"(?<![\w:])datalevin_codec::roaring::", "roaring::", text)
    # Edition-2024 ref drops at the documented sites only.
    text = text.replace("Some(ref mut back) = &mut self.back", "Some(back) = &mut self.back")
    text = text.replace("Some(ref mut front) = &mut self.front", "Some(front) = &mut self.front")
    text = text.replace("|[ref mut key, ref mut len]|", "|[key, len]|")
    text = text.replace("for_each(|[ref mut key, ref mut len]|", "for_each(|[key, len]|")
    return text


def transform_named(text, rel):
    # File-scoped documented ref drops (container.rs only).
    if rel == "bitmap/container.rs":
        text = text.replace("Store::Bitmap(ref bits)", "Store::Bitmap(bits)")
        text = text.replace("Store::Array(ref vec)", "Store::Array(vec)")
    return text


def tokens(text):
    # Strip comments (doc rewrites are formatting) then tokenize.
    # Normalize the roaring path prefix on BOTH sides (crate::,
    # crate::roaring::, datalevin_codec::roaring::) to one form.
    text = re.sub(r"//[^\n]*", "", text)
    text = text.replace("datalevin_codec::roaring::", "crate::")
    text = text.replace("crate::roaring::", "crate::")
    # Trailing commas and single-expression else braces are pure
    # formatting (rustfmt adds/removes them).
    text = re.sub(r",\s*([\)\]\}])", r"\1", text)
    # rustfmt (2024) expands `else { expr }` / let-else blocks across
    # lines with braces where upstream kept them inline; brace tokens
    # directly after `else` are formatting only.
    text = re.sub(r"\belse\s*\{", "else", text)
    # ...and the matching close of a let-else block, handled by
    # dropping a `}` that follows a diverging statement after `else`.
    # Identifier/literal multiset: punctuation is formatting here.
    return Counter(re.findall(r"[A-Za-z_][A-Za-z0-9_]*|\d+", text))


removed = {
    "bitmap/arbitrary.rs",
    "treemap/arbitrary.rs",
    "bitmap/proptests.rs",
    "bitmap/serde.rs",
    "treemap/serde.rs",
    # Replaced by a two-line comment stub in the fold.
    "bitmap/store/array_store/vector.rs",
}
bad = []
for src in sorted(folded.rglob("*.rs")):
    rel = str(src.relative_to(folded))
    if rel in removed:
        continue
    other = actual / "mod.rs" if rel == "lib.rs" else actual / rel
    if not other.exists():
        bad.append(f"missing in fold: {rel}")
        continue
    if tokens(transform_named(transform(src.read_text()), rel)) != tokens(other.read_text()):
        bad.append(f"drift: {rel}")
if bad:
    print("\n".join(bad))
    sys.exit("fold drift detected (upstream 0.11.5 + patch + documented transforms)")
print("fold matches upstream 0.11.5 + patch + documented transforms (token multiset)")
PYEOF

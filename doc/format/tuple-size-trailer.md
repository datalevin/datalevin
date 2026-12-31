# Known Format Flaw: Tuple Size Trailer Wrap

Status: inherited from the JVM core; reproduced faithfully by the Rust
codec. Documented here so neither core "fixes" it unilaterally.

## The flaw

Tuple element sizes are stored as single bytes in a trailer. The
writers check `size > 257` before storing `size as u8`
(`src/rust/src/bits.rs` `encode_tuple`; JVM `put-homo-tuple` /
`put-hete-tuple` in `src/datalevin/bits.clj`, threshold derived from
`(< +tuple-max+ (- size 2))` with `+tuple-max+ = 255`,
`src/datalevin/constants.clj:212-214`).

A payload whose total size is 255–257 bytes passes the check but wraps
in the trailer byte (256 → 0, 257 → 1). On decode, the preceding
element's post offset is derived from the wrapped size, so it over-reads
and corrupts. Example: homogeneous string tuple `["a", <256-byte
string>]` — the second element's 256-byte payload passes (size 256 ≤
257) but is stored as 0.

Both cores write and read these bytes identically, so data round-trips
between them — into corruption on read of the *preceding* element.

## What to do

- Fix belongs in the JVM core first (plan section 3: formats are the
  contract, defined by Clojure). The natural fix is tightening the
  check to `size > 254` (or rejecting sizes that don't fit `u8`) in
  `bits.clj`, plus a regression test in the shared catalog.
- Until then, Rust must reproduce the wrap byte-for-byte; do not
  "correct" it in `bits.rs` alone.
- Existing databases may already contain wrapped tuples written by
  either core; any future fix must consider read-side tolerance for
  legacy wrapped trailers.

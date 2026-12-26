# Folded Roaring

`src/roaring` is the published crates.io `roaring` 0.11.5 source (MIT or
Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE` at the crate root),
folded into `datalevin-codec` so the crate can be published without a path
dependency (see `../dtlvtest/doc/rust-core-plan.md` section 4). The archive has
SHA-256
`18bd8a37d17a58532776dcdf6041ce64929adca78e8489d5cacbafe99229d3e1`.

Differences from the published crate:

- The `std` feature is unconditional; the `simd` and `serde` features and
  their code (`vector.rs`, the `serde` modules) are removed. Scalar array
  operations are used unconditionally.
- `crate::` paths now mean `datalevin_codec::roaring::`.
- The local patches recorded in `roaring.patch` (bulk writes of contiguous
  container words on little-endian hosts, vectorizable sorted/unique
  checks) are applied.
- `extern crate alloc;` lives at the `datalevin-codec` crate root, and a
  few explicit `ref` pattern bindings were dropped for edition 2024
  obvious-behavior-change compatibility. No algorithm or format code
  changed.
- Upstream's inline `#[cfg(test)]` modules (including the proptest
  suites) are not folded; format parity is pinned by
  `tests/roaring_compat.rs` against the registry crate instead.

The unmodified registry crate remains a dev dependency
(`roaring-upstream` in `Cargo.toml`), used as an independent wire-format
and validation oracle in `tests/roaring_compat.rs`. Remove this folded
copy when an upstream release provides equivalent optimizations and can
be depended on from the registry.

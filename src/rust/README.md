# datalevin-codec

Platform-neutral codecs shared by Datalevin runtimes: the Nippy 3.7/3.9
value codec (including Datalevin custom types), the data-model `Value`
types, storage encodings (`bits`: typed buffers, tagged scalars,
BigDecimal/BigInteger, tuples, AVG/giant layout, term-info), Zstandard/
LZ4/Snappy/XZ compression with its dictionary manifest, Hu-Tucker key
compression, and CSV record coding. The Roaring bitmap implementation
(rust-roaring 0.11.5, MIT/Apache-2.0) is folded in under `src/roaring`
with the local bulk-write/validation patches documented there.

Formats are defined by the Clojure implementation; this crate implements
them byte-for-byte, including documented JVM quirks. Building links
bundled zstd (C) and xz2 native code, so a C toolchain is required.
Minimum supported Rust version: 1.90.

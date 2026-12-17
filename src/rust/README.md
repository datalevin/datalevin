# Datalevin Rust core

**Work in progress.** The native client can run a subset of operations
against a Datalevin server today. Embedded databases are still planned.

All future native Datalevin implementations and language bindings will
use the Rust core. The goal is to give applications one API for two ways
to use Datalevin without running a JVM in the application process.

- **Embedded** applications open a local database and run queries and
  transactions in the same process.
- **Client** applications connect to a Datalevin server over the existing
  wire protocol. The server runs the queries and transactions.

Rust applications use the `datalevin` crate directly. Native bindings for
other languages build on the same API. Clojure remains the reference
implementation and powers the JVM and server.

## Implementation status

| Component | Status | Scope |
|---|---|---|
| Rust client | Partial | Remote queries, pulls, transactions and KV access |
| C API | Partial | Remote connections, queries, entity reads and transactions |
| Python | Partial | Opt-in native backend for remote operations |
| JavaScript | Planned | The current binding uses the JVM |
| Embedded storage | Planned | Local KV storage and write-ahead logging |
| Embedded Datalog | Planned | Local reads, transactions and query execution |
| Value codecs | Implemented | Nippy, Datalevin types and compression |
| Storage codecs | Partial | Some scalar encodings still need parity testing |

Enabling the `embedded` Cargo feature does not yet enable local storage.
`Connection::open_embedded` returns an unsupported-feature error.

## Shared codecs

The workspace root is the `datalevin-codec` crate. It implements the
formats defined by Clojure, including documented JVM quirks, so the two
runtimes can exchange the same bytes.

- The `Value` data model and Nippy 3.7/3.9 codec include Datalevin custom
  types.
- Storage encodings (`bits`) cover typed buffers, tagged scalars,
  BigDecimal/BigInteger, tuples, AVG/giant layout and term-info.
- Compression includes Zstandard, LZ4, Snappy, XZ, the dictionary manifest
  and Hu-Tucker key compression. The crate also encodes CSV records.
- `src/roaring` contains rust-roaring 0.11.5 (MIT/Apache-2.0) and documents
  the local bulk-write and validation patches.

Building the crate requires Rust 1.90 or later and a C toolchain for the
bundled zstd and xz2 native code.

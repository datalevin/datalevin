# Format Notes

The Clojure implementation defines the on-disk and wire formats; these
notes describe them, and the shared tests in `../dtlvtest` pin them. Each
milestone of the [Rust core plan](../../../dtlvtest/doc/rust-core-plan.md)
documents its formats before implementing them.

| Note | Contents | Milestone |
|---|---|---|
| [feature-records.md](feature-records.md) | `VERSION` file, commit-marker major, `write-protocol.edn`, `:wal-writer-protocol` in `kv-info`, and what Rust does with values it does not implement | R0 |
| [tuple-size-trailer.md](tuple-size-trailer.md) | Known inherited flaw: tuple element size trailer wraps at 255–257-byte payloads; fix belongs in the JVM core first | R0 (note) |
| wire protocol | Frame header, payload formats, negotiation, request and response shapes, native request path, `pull-wire`, `read-encode` | R1 |
| KV | DBI names and `kv-info` keys, key and value compression | R2 |
| WAL | Txlog segments and commit markers | R2 |
| datom indexes | Index layouts, giants, schema store | R3 |
| allocation | Entity, tempid, tx and giant id allocation; group commit ordering | R4 |
| search | Full-text search and idoc files | R7 |
| vector | Vector index files and DBIs | R7 |

Related notes that predate this index: [nippy.md](../nippy.md) (the value
codec) and [wal.md](../wal.md) with
[the writer lock](../../../dtlvtest/doc/wal-writer-lock.md) (WAL behavior,
the writer lock, and its refresh rules).

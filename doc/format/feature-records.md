# Feature Records

A Datalevin database directory and its `datalevin/kv-info` DBI carry
records that state which format versions wrote the data. Both cores read
them before opening a database and refuse, with an error naming the
feature, any value they do not implement (plan section 3: refuse, never
guess). This note is the R0 record; later milestones add the notes named
in [README.md](README.md).

## `VERSION` file

- Location: `VERSION` beside `data.mdb` (`c/version-file-name`,
  `src/datalevin/constants.clj:25`).
- Content: one version string such as `1.2.12` (the current
  `c/version`, `constants.clj:21`), parsed as
  `major[.minor[.patch]]` (`parse-version`, `constants.clj:31`).
- Gate: storage compatibility compares major and minor only; patch is
  non-breaking (`compare-storage-versions`, `constants.clj:38`). A newer
  stored major/minor is refused: "Database was opened by a newer
  Datalevin version" (`binding/cpp/open.clj:604`). An older one triggers
  migration on the JVM. A missing `VERSION` beside an existing
  `data.mdb` requires migration; an unparsable one is corrupt.
- Special case: `1.3.0` is a legacy WAL fence for earlier development
  builds (`legacy-wal-storage-version`, `open.clj:151`), recognised by
  the WAL upgrade path, not a generally newer storage version.
- Rust: read and parse before creating or opening the environment.
  Accept stored major/minor equal to the supported `(1, 2)` (any patch);
  refuse newer and older values, and unparsable content, naming the
  stored and supported versions. Migration stays a JVM offline
  operation; Rust never migrates or rewrites `VERSION`. A directory
  without `data.mdb` is a new database and Rust writes the current
  version when it creates it (R2).

## Commit-marker format major

- The binary commit-marker format major is 2
  (`commit-marker-format-major`, `src/datalevin/txlog.clj:54`).
- The marker version in effect, `:wal-commit-marker-version` in the
  loaded info, defaults to 1 (`*wal-commit-marker-version*`,
  `constants.clj:574`; `commit-marker-version`, `txlog.clj:138`).
  Runtime-config validation accepts 1 through 2 and refuses anything
  else: "Unsupported WAL commit marker version" (`txlog.clj:213`).
- Marker slots live in `kv-info` under `:wal/marker-a` and
  `:wal/marker-b` (`constants.clj:682`); their binary layout is defined
  by the WAL note in R2.
- Rust: refuse a marker version outside 1 through 2, naming the version
  and the supported range, before replaying or writing any WAL record.

## `write-protocol.edn` marker and lease

- Location: `write-protocol.edn` in the database directory, beside the
  lease file `write-protocol.lock`
  (`src/datalevin/tx_state/protocol.clj:25,146`).
- Content: an EDN map `{:version 1 :mode <mode> :db-identity <uuid>
  :generation <uuid>}`, optionally with `:public-options`. Modes are
  `:legacy-writer-v1` (shared lease, WAL writer protocol) and
  `:kv-independent-v1` (exclusive lease). A WAL-writer database may
  instead carry the tagged literal `#datalevin/wal-writer 1`
  (`protocol.clj:29`); unknown tags and other versions are refused by
  the reader (`protocol.clj:44`).
- The lease is an OS file lock on byte range 0 to `Long/MAX_VALUE` of
  `write-protocol.lock`, shared for `:legacy-writer-v1` and exclusive
  otherwise; `fcntl` record locks on POSIX and `LockFileEx` on Windows,
  never `flock` (plan section 7). Contention raises
  `:txlog/write-protocol-in-use`; a mode or identity mismatch raises
  `:txlog/write-protocol-mismatch` (`protocol.clj:91,104`).
- Rust: take the same lease for the lifetime of every persistent open,
  with the same lock calls. Refuse unknown modes, marker versions and
  tags by name. No native open precedes reading this marker.

## `:wal-writer-protocol` in `kv-info`

- Key `:wal-writer-protocol` in the `datalevin/kv-info` DBI
  (`constants.clj:255`). The upgrade writes value `1` together with
  `:wal? true`, `:wal-commit-marker? true` and the first commit marker
  (`src/datalevin/kv/txlog.clj:2278`).
- Absent on a WAL database means the writer-protocol upgrade is pending:
  the first shared open performs it quiescently (recovery, commit
  marker version 2 state, then this record); while another process
  holds the lease, writes fail with `:txlog/upgrade-pending`
  (`protocol.clj:226`). Present means the protocol-v2 WAL path
  (`:protocol-v2?`, `txlog.clj:431`) with per-batch `wal-writer.lock`
  in shared mode.
- Rust: implement both modes and the upgrade in R2 with the JVM's
  defaults and error keys. Until `:wal-writer-protocol` support lands,
  a database carrying the record, or a WAL database whose upgrade is
  pending, is refused by name rather than opened.

## Other records

- `datalevin/kv-info` is the DBI holding the records above, DBI
  declarations under `[:dbis <name>]`, and the compression manifest
  (`src/datalevin/compress.clj:92`). The manifest and the immutable
  `keycode.bin` / `valcode.bin` dictionary files are defined by the KV
  note in R2.
- There is no separate DLMDB data-format marker file in the database
  directory; format identity comes from the DLMDB environment itself
  (the JVM core distinguishes DLMDB by its native library version
  string, `src/datalevin/lmdb.clj:908`). The KV note in R2 pins how
  Rust detects and refuses a non-DLMDB environment.
- Every further feature record a milestone needs is added to the JVM
  core first, documented here, and refused by Rust until implemented.

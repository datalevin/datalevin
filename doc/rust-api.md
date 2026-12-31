# Rust API Design

Draft for R0 of the [Rust core plan](../../dtlvtest/doc/rust-core-plan.md),
to be reviewed before the `datalevin` facade's first release in R1a. The
facade stays below 1.0 until R5 completes, so shapes here may change;
after 1.0 it follows semantic versioning (plan section 4). Sketches
below fix the conventions later milestones fill in, with rustdoc and
runnable doc-tests in CI.

## Errors

Fallible calls return `Result<T, datalevin::Error>`. `Error` carries a
`#[non_exhaustive]` kind mirroring the `:error` key of the JVM's
`ex-data`, and the JVM's message text verbatim (including the U+2019
apostrophe in messages such as "can’t"). Invalid input never panics.

```rust
#[non_exhaustive]
pub enum ErrorKind {
    WriteProtocolInUse,      // :txlog/write-protocol-in-use
    WriteProtocolMismatch,   // :txlog/write-protocol-mismatch
    UpgradePending,          // :txlog/upgrade-pending
    WalRequired,             // :txlog/wal-required
    OfflineUpgradeRequired,  // :txlog/offline-upgrade-required
    UnsupportedVersion { found: String, supported: String },
    UnsupportedFeature { feature: String },
    CustomType { name: Keyword },
    Unknown(Keyword),        // any future :error keyword, preserved
}

pub struct Error {
    pub kind: ErrorKind,
    pub message: String,     // the JVM message text
    pub data: Vec<(Keyword, Value)>, // remaining ex-data, when present
}
```

`Display` prints the JVM message. Refusals (plan section 3) are
`UnsupportedVersion` / `UnsupportedFeature` errors naming the feature;
they are never panics and never silent fallbacks.

## Values

The goal is data interoperability and API parity, not a mirror of the
JVM's object model or of Datalevin's internal representations. So the
public `Value` is Datalevin's data model, distinct from the Nippy
codec's value enum:

- `datalevin-codec::nippy::Value` covers every Nippy type, so the wire
  and storage layers can read and write anything the JVM produces. It
  stays inside the lower crates and never reaches the facade.
- `datalevin-codec::value::Value` is the public model, re-exported by
  the facade with `Keyword`, `Symbol`, `Datom`, `SchemaType` and
  `CustomTypeDescriptor`.

```rust
#[non_exhaustive]
pub enum Value {
    Nil, Bool(bool), Char(char),
    Long(i64), Float(f32), Double(f64),
    BigInt(BigInt), BigDec(BigDec), Ratio(BigInt, BigInt),
    String(String), Keyword(Keyword), Symbol(Symbol),
    Uuid([u8; 16]), Instant(i64),           // epoch milliseconds
    Bytes(Vec<u8>), Floats(Vec<f32>),       // :db.type/bytes, :db.type/vec
    Vector(Vec<Value>), List(Vec<Value>),
    Set(Vec<Value>), Map(Vec<(Value, Value)>),
    Datom(Box<Datom>),
}
```

Reading a Nippy value into the public model follows one rule:
**normalize when Clojure `=` holds between the JVM value and the result;
otherwise refuse.**

| Nippy value | Public value |
|---|---|
| `Byte`, `Short`, `Integer`, `Long` | `Long` |
| Clojure `BigInt`, `java.math.BigInteger` | `BigInt` |
| `Seq`, `Queue` | `List` |
| `MapEntry` | `Vector` of two |
| `SortedSet`, `SortedMap` | `Set`, `Map` |
| `SpillableVector`, `SpillableMap`, `SpillableSet` | `Vector`, `Map`, `Set` |
| `Meta` | the value; metadata is dropped (it is not part of `=`) |
| `Date` | `Instant` |
| `Reader` (Nippy's EDN fallback) | parsed by the EDN reader below |

A `Datom`'s attribute is a `Value`: a keyword in a database, but any
value in a JVM datom, so one read from Nippy or EDN keeps it.
`Datom::new` takes a keyword.

`Float` stays apart from `Double`: `:db.type/float` is a schema type, and
`(= (float 0.1) 0.1)` is false.

Everything else is refused with `UnsupportedFeature` naming the JVM
class: records, deftypes, `Serializable`, regexes, URIs,
`java.sql.Date`, `java.time` values, typed arrays other than
`float[]`, stored functions, entities, and internal bitmaps and int
arrays. A refusal applies to the operation that meets the value, as
for custom types (plan section 6): the database still opens, and other
reads are unaffected.

A set or map stored with elements equal by Clojure `=` (a `java.util`
set holding `Integer 1` and `Long 1`, say) reads as Nippy thaws it on
the JVM, `(into #{} ...)` or `(into {} ...)`: a set keeps the first of
equal elements, and a map keeps the first of equal keys with the last
value. A Rust `Value::Set` or `Value::Map` built with such elements
means the same collapsed collection: it is equal to and hashes as the
collapsed one, and is written to Nippy and printed collapsed. Elements
holding a byte or float array never collapse: the JVM compares arrays
by identity, and every read or thaw makes new ones, so a set of two
equal byte arrays has two elements there and here. A datom's value is
the exception: Datalevin compares it with byte arrays by content, so
two datoms differing only in equal byte-array values collapse. Elements
holding a NaN never collapse either, as every NaN Nippy thaws is a new,
unequal object. A `Float` and a `Double` of the same value, or `0.0`
and `-0.0`, collapse, as they do on the JVM in the cases checked; the
JVM keeps them apart only where its hash tree happens to place them
apart (`#{[(float 1.5)] [1.5]}`, say), which Rust does not reproduce.
A corpus of JVM thaws of such raw sets and maps, generated by
`datalevin.test.codec.collapse-support/write-cases!` and checked in as
`resources/datalevin/nippy/jvm-collapse.tsv`, pins these rules. A ratio
keeps the form it was stored in, as `clojure.lang.Ratio`'s constructor
does, and compares by numerator and denominator, as Clojure's `=` does
(`2/4` is not `1/2`, and `3/1` is not `3`). `Value::ratio` divides as
Clojure's `/` does and returns a reduced `Ratio`, or an integer when
the quotient is whole.

Writing uses one canonical Nippy encoding per public variant: `Long`,
`Double`, `java.math.BigInteger` (Datalevin's `:db.type/bigint`),
`java.util.Date`, and the persistent collections. Round trips are
therefore equal by Clojure `=`, not byte-identical. A JVM `Integer`
read and written back by Rust becomes a `Long`.

`Value` equality is Clojure `=`: a `Long` equals a `BigInt` of the
same value, a `Float` equals a `Double` of the same value, decimals
compare by value (`1.0M` equals `1.00M`), vectors equal lists with the
same elements, and sets and maps ignore order. Arrays compare by
content, unlike the JVM's identity. NaN equals NaN, as the
single `##NaN` object does in Clojure, so `Value` is `Eq` and its
`Hash` agrees with equality. A datom's equality ignores its tx, as in
Datalevin.

### EDN

`datalevin-codec::edn` reads EDN text as the JVM's
`clojure.edn/read-string` does with Datalevin's data readers
(`src/data_readers.clj`): `read_string` reads the first form, and
`Reader` reads successive forms. It follows `clojure.lang.EdnReader`
rule for rule, including radix and octal integers, ratios, `##Inf`,
metadata (dropped), namespaced maps and `#_`. Collections nest at most
128 deep, Nippy's default depth limit, and so do forms that wrap the
next form (tags, metadata, `#_`); deeper text fails rather than
overflowing the stack, as the JVM's reader would. Whatever the printer
prints from a value Nippy can store reads back. The tags are `#inst`
(as `clojure.instant` reads it, Julian calendar before 1582-10-15
included), `#uuid`, `#datalevin/bytes`, `#datalevin/bigint` and
`#datalevin/Datom`. Text the JVM rejects fails with a syntax error;
text the JVM reads into a value outside the data model, such as
`#datalevin/regex`, fails with the `ValueError` the Nippy conversion
would give.

A corpus of 409 texts, generated on the JVM by
`datalevin.test.codec.edn-support/write-cases!` in `../dtlvtest` and
checked in as `resources/datalevin/edn/jvm-edn.tsv`, pins the reader
to the JVM's results. A string with an unpaired surrogate escape reads
with `?` in its place, as the JVM's every UTF-8 encoding of it,
Nippy's included, stores it. `#datalevin/Datom` takes components as
`(apply datom form)` does: any attribute value, and entity and tx as
unchecked `longValue`s of any number. Characters are classed as
`Character.isDigit` and `Character.isLetter` class one UTF-16 unit, so
`½` and `-½` are symbols and `٣` is an invalid number, and digits in
escapes, `#datalevin/bigint` and `#uuid` are read as
`Character.digit` reads them, any Unicode decimal digit or fullwidth
Latin letter included. `##NaN` is one object to the EDN reader, so
`#{##NaN ##NaN}` has a duplicate. The one known
difference refuses rather than reads differently: `#datalevin/Datom`
of a set with enough numbers to succeed, which the JVM applies in its
hash order. The third-party `clojure-reader` crate was
evaluated against the same corpus and rejected: it read 17 texts
differently from the JVM, including `017` as 17 and `4/2` unreduced.

`write_string` prints a value as Datalevin's dumps do (`pr` with
`*datalevin-print*` bound): `#datalevin/bytes`,
`#inst` in UTC with Julian dates before the cutover, and numbers as
Java's `toString` (JDK 19 and later) prints them. The corpus records
the JVM's text for every value it reads, and the Rust text must match
it wherever the JVM's element order is deterministic and read back as
the same value everywhere. Two differences: a datom prints its tx
unless it is tx0, which the JVM drops, and a `BigInt` prints as `123N`
so that any EDN reader reads it, where the JVM prints a
`java.math.BigInteger` as `#datalevin/bigint "123"`; both read back as
the same value. As on the JVM, a `Float` prints
its own shortest digits and reads back as a `Double`. `write_string`
never fails: everything else prints as the JVM prints it, even where
that text does not read back as the value. A ratio prints as stored
(`2/4`); a keyword or symbol prints its name as it is (`:a b`); an
instant before year 1 prints its year of era without the era, as
`SimpleDateFormat` does (1 BC as 0001); a float array prints as
`#object["[F" 0x… "[F@…"]`, with a content hash for the JVM's identity
hash; and a character outside the Basic Multilingual Plane, which no
JVM `Character` holds, prints as `print-char` would print it. Checks
against `jshell` cover 219,547 random floats and doubles and 200,014
instants across the whole `i64` range.

`From`/`TryFrom` conversions cover Rust primitives, strings, byte
slices, `[u8; 16]` UUID bytes and millisecond instants. Timestamp and
UUID newtypes arrive with the facade. Failed conversions return
`ConvertError`; nothing coerces across kinds.

An optional `serde` Cargo feature maps Rust structs to entity maps for
transactions and pull results back to structs. It lands with the facade
in R1a–R3 and is not part of the R0 codec crate.

## Connection, queries, transactions (sketches)

One `Connection` over embedded or remote storage (plan section 4.1).
The default build supports remote operations. The experimental
[`graal` feature](../src/rust/README.md#embedded-datalog-from-source)
adds embedded Datalog access using a shared native image.

```rust
let conn = Connection::connect_remote_with("localhost:8898", Some("datalevin"), Some("datalevin"), Duration::from_secs(30))?;
let db = conn.db("db")?;
conn.transact(db, tx_data)?;                    // R2+ embedded; R1a remote KV tx
let mut query = db.prepare("[:find ?e :where [?e :user/name ?n]]")?;
let rows: Vec<(i64, String)> = query.execute(&[])?;  // find specs → Rust types
let value: Option<Value> = db.entity(42)?.get(Keyword::from("user/name"));
```

- `PreparedQuery` parses and checks Datalog text once; `execute` binds
  inputs many times. Scalar, collection, tuple and relation find specs
  map to their natural Rust types; `serde` structs convert rows.
- `PreparedPull`, from `db.prepare_pull(pattern)`, does the same for a pull
  pattern; `execute` takes an entity id or lookup ref.
- Index reads on `Database` and `Transaction` take an `Index`, leading
  components in index order, and an optional limit: `db.datoms(Index::Ave,
  &[attr, value], Some(10))`. `Value::Nil` leaves a component open, and
  entities and reference values may be lookup refs. The client resolves
  components against the store's schema, fetched for each call, so a
  remote scan costs an extra round trip. Remote scans return `Vec<Datom>`.
- `db.on_change(callback)` reports commits by any client, on a thread and
  connection of its own, as `DbEvent::Changed` or a final
  `DbEvent::Failed`. The returned `Subscription` ends when it is stopped or
  dropped, or when its connection closes.
- `KvRange::new(low..=high)` takes any Rust range of `Value`s, and
  `.backward()` reads it from the high end. `KvDatabase` and
  `KvTransaction` share the range, rank and list methods. `range` is one
  read; `range_iter` fetches pages, so outside a transaction its pages can
  see different commits.
- DBIs are opened before a KV transaction starts. `KvTransaction::open_dbi`
  always fails with `UnsupportedFeature` and sends nothing, because the
  server opens a DBI under the write slot the transaction already holds.
- `Connection::connect_with_config` takes a `ClientConfig`, for the pool
  size, timeout and wire options, and the HA retry budget and delay.
- A client connected to any member of an HA database reaches its leader,
  as the JVM client does. A refused request goes to the endpoints the
  refusal names, in rounds until one admits it or `ha_retry_timeout` ends
  (by default the JVM's: at most the timeout, at least the failover time).
  The endpoint that admits it gets later requests first. A lost request
  goes to the other members only if sending it again is safe: a read, or
  a write with a client operation id. An explicit transaction stays on the
  endpoint that opened it.
- `explain` returns the server's explain map. It is a description to
  read, so it is the one place where JVM records are accepted: they
  become maps of their fields.
- Explicit transactions are scoped closures or guard values:
  `conn.write_tx(...)` yields a `WriteTx` that commits or aborts once;
  dropping it without commit aborts. Read transactions borrow from the
  connection, so cursors and iterators cannot outlive them.
- Iteration returns borrowed iterators (`impl Iterator<Item =
  Result<Datom>>`), not materialized collections.
- Typed KV access (R2) goes through traits implemented for the storage
  types of `bits.clj`, alongside raw bytes.

## Concurrency and Cargo features

`Connection` is a cheap clone of a shared handle and is `Send + Sync`.
Rust opens every environment with the JVM's default env flags,
`:nordahead :notls`. `MDB_NOTLS` unbinds read transactions from their
thread's reader slot. The JVM needs this for virtual threads; Rust has
no virtual threads, but uses the same flag for the same reason with
async tasks and thread pools. An open or `set_env_flags` call that
removes `:notls` is refused, because the thread rules below depend on
it. The flag is set per open and is not persisted, so it affects no
format.

- **Read transactions** are `Send` but not `Sync`. A read transaction
  can move to another thread, or be held across an `.await` in a
  multi-threaded async runtime, but only one thread uses it at a time.
- **Write transactions** are not `Send`. LMDB's writer lock belongs to
  the thread that took it.
- **Cursors and iterators** borrow `&ReadTxn` and are not `Send`.
  Because `ReadTxn` is not `Sync`, they stay on the thread that holds
  the transaction.

The core API is blocking; any async front end is a separate optional
layer (plan section 3).

The facade features include `client` (default), `graal` and planned
`embedded` storage (R2), `search`
(R8), `vector` and `llama` (R7, forwarding `dtlvnative`'s optional
features), `openai` (the OpenAI-compatible HTTP embedding provider,
R7a), and `serde`.

Host-language functions: query, predicate, transaction and analyzer
UDFs are Rust closures registered under a symbol through the facade
(plan section 6). Stored Clojure transaction functions fail by name
unless a Rust implementation is registered under that name.

## C ABI conventions (`datalevin-ffi`)

`datalevin-ffi` and the native Python/JavaScript backends build on the
facade API, not on lower crates. Conventions, fixed in R0:

- **Naming and version.** Functions are prefixed `datalevin_`.
  `datalevin_abi_version() -> u32` returns `(major << 16) | minor`;
  callers refuse a major they do not support.
- **Handles.** Opaque pointers (`*mut datalevin_connection`). A handle
  is owned by its creator and released exactly once with the matching
  `datalevin_*_free`/`_destroy` call. `NULL` is rejected, never
  dereferenced.
- **Errors.** Every fallible call returns a `datalevin_status` code
  (`OK`, `ERROR`, `UNSUPPORTED`, `INVALID_ARGUMENT`). After a
  non-`OK` return, `datalevin_last_error()` yields a static struct
  `{ code, kind: *const c_char, message: *const c_char }` valid until
  the next call on the same thread; `kind` is the `:error` keyword
  name (for example `txlog/write-protocol-in-use`) and `message` the
  JVM message text. No Rust panic crosses the boundary.
- **Strings and bytes.** Text is UTF-8 `*const c_char` with an explicit
  length where embedded NULs are legal; byte arrays are
  `(ptr, len)` pairs. Borrowed inputs are copied during the call.
- **Outputs.** Allocating calls write `{ ptr, len }` out-parameters
  owned by the caller, released with `datalevin_free_bytes(ptr, len)`.
  The tagged value exchange format is headerless Nippy bytes (the
  codec's `fast_freeze`/`fast_thaw`), so every language binding shares
  the one value model. Values crossing the boundary are decoded into the
  public model under the same normalize-or-refuse rule.
- **Threads.** The same rules as the Rust API: connection handles are
  thread-safe. A read transaction handle may move between threads but
  must not be used by two threads at once. Write transaction and
  iterator handles stay on their creating thread. A
  thread-local error slot means concurrent calls on different threads
  never overwrite each other's errors.

# C API

Datalevin provides a C API for programs written in C, C++ or any language
that can call C functions. It is a shared or static library with one
header, `datalevin.h`, and it needs no JVM.

The C API is a preview at ABI version 1.2. It covers connecting,
opening databases, transactions, queries, pulls and entity reads. More
operations are added in minor versions; see
[what is not available yet](#not-available-yet).

The API has two modes:

* **Remote.** Connect to a Datalevin [server](server.md). This mode is
  ready to use.
* **Embedded.** Open a database directory in your own process. This mode
  is experimental: it needs the Datalevin engine library, `libdatalevin`,
  which is not yet distributed with releases. See
  [embedded mode](#embedded-mode-experimental).

## Build and link

The library is built from the Rust workspace under `src/rust` in the
Datalevin repository. You need a Rust toolchain (1.90 or later) and a C
compiler.

```console
cd src/rust
cargo build --release -p datalevin-ffi
```

This produces, in `src/rust/target/release`:

| Platform | Shared library | Static library |
| --- | --- | --- |
| Linux | `libdatalevin_ffi.so` | `libdatalevin_ffi.a` |
| macOS | `libdatalevin_ffi.dylib` | `libdatalevin_ffi.a` |
| Windows | `datalevin_ffi.dll` | `datalevin_ffi.lib` |

The header is `src/rust/datalevin-ffi/datalevin.h`. To compile and link
a program against the shared library:

```console
cc -std=c11 -I src/rust/datalevin-ffi example.c \
   -L src/rust/target/release -ldatalevin_ffi -o example
```

At run time the system loader must find the shared library, for example
through `LD_LIBRARY_PATH` on Linux or `DYLD_LIBRARY_PATH` on macOS.

To build with embedded mode, add `--features graal`.

## A complete example

This program connects to a server on `localhost:18898`, opens the
database `people` with a schema, adds an entity and queries it. The
password comes from the `DATALEVIN_PASSWORD` environment variable. Keep
credentials out of source code.

```c
#include <stdio.h>
#include <stdlib.h>
#include "datalevin.h"

/* {:name {:db/unique :db.unique/identity}} */
static const uint8_t SCHEMA[] = {
    0x63, 0x81, 0x6a, 0x04, 0x6e, 0x61, 0x6d, 0x65, 0x63, 0x81, 0x6a,
    0x09, 0x64, 0x62, 0x2f, 0x75, 0x6e, 0x69, 0x71, 0x75, 0x65, 0x6a,
    0x12, 0x64, 0x62, 0x2e, 0x75, 0x6e, 0x69, 0x71, 0x75, 0x65, 0x2f,
    0x69, 0x64, 0x65, 0x6e, 0x74, 0x69, 0x74, 0x79};

/* [{:name "Mira" :age 31}] */
static const uint8_t TX[] = {
    0x61, 0x81, 0x63, 0x82, 0x6a, 0x04, 0x6e, 0x61, 0x6d, 0x65, 0x60,
    0x84, 0x4d, 0x69, 0x72, 0x61, 0x6a, 0x03, 0x61, 0x67, 0x65, 0x57,
    0x9f};

static int check(datalevin_status status, const char *what) {
    if (status == DATALEVIN_OK) return 0;
    const datalevin_error *e = datalevin_last_error();
    fprintf(stderr, "%s failed (status %u, %s): %s\n",
            what, e->code, e->kind, e->message);
    return 1;
}

int main(void) {
    if ((datalevin_abi_version() >> 16) != 1) {
        fprintf(stderr, "unsupported Datalevin C ABI\n");
        return 1;
    }

    datalevin_connection *conn = NULL;
    datalevin_database *db = NULL;
    datalevin_bytes out = {0};
    int rc = 1;

    if (check(datalevin_connect_remote("localhost:18898", "datalevin",
                                       getenv("DATALEVIN_PASSWORD"),
                                       30000, &conn),
              "connect"))
        goto done;
    if (check(datalevin_database_open(conn, "people", SCHEMA,
                                      sizeof SCHEMA, &db),
              "open"))
        goto done;

    if (check(datalevin_db_transact(db, TX, sizeof TX, &out),
              "transact"))
        goto done;
    printf("transaction report: %zu bytes\n", out.len);
    datalevin_free_bytes(out.ptr, out.len);
    out = (datalevin_bytes){0};

    if (check(datalevin_db_query(
                  db, "[:find ?e . :where [?e :name \"Mira\"]]", &out),
              "query"))
        goto done;
    printf("query result: %zu bytes\n", out.len);
    datalevin_free_bytes(out.ptr, out.len);
    out = (datalevin_bytes){0};

    rc = 0;
done:
    datalevin_database_free(db);
    datalevin_connection_free(conn);
    return rc;
}
```

Start a server and run it:

```console
$ DATALEVIN_DEFAULT_PASSWORD=secret dtlv -p 18898 -r /tmp/datalevin-c serv
$ DATALEVIN_PASSWORD=secret ./example
transaction report: 185 bytes
query result: 2 bytes
$ DATALEVIN_PASSWORD=wrong ./example
connect failed (status 1, protocol): Authentication failure: Failed to authenticate
```

The query result is the entity id as an encoded long. The next section
explains how values are encoded.

## Values

Queries are passed as UTF-8 Datalog text. Every other value, both
inputs and results, crosses the API as **headerless Nippy bytes**: the
same encoding Datalevin uses for values inside the database. This
includes schemas, transaction data, pull patterns, transaction reports,
query results and pulled entities.

The library does not include a value builder or decoder for C. You can
produce and read these bytes in any of these ways:

* use a Nippy implementation that supports headerless encoding, such as
  Clojure's `taoensso.nippy` (`fast-freeze` and `fast-thaw`) or the Rust
  `datalevin` crate (`datalevin::fast_freeze` and `fast_thaw`, described
  in [nippy.md](nippy.md));
* generate fixed inputs once, as the example does, and embed the bytes;
* treat results as opaque bytes and pass them to code that decodes them.

Datoms in transaction reports use Datalevin's datom extension of
Nippy, which the decoders above understand.

The values follow Datalevin's data model. A value outside it, such as a
JVM object with no Datalevin equivalent, is refused with
`DATALEVIN_UNSUPPORTED`. The error message names the refused class.

A transaction report is a map with these keys:

| Key | Contents |
| --- | --- |
| `:tx-data` | Vector of datoms added or retracted |
| `:tempids` | Map from each temporary id to its entity id, plus `:db/current-tx` |
| `:db-info` | Map with `:max-eid`, `:max-tx`, `:last-modified` and `:schema-revision` |

Reports may also include `:new-attributes` when the transaction creates
attributes. In both modes, `:max-eid` appears only in `:db-info`.

A query returns what its find specification describes: a set of tuples,
a collection, a single tuple or a scalar. A scalar query that matches
nothing returns the encoding of `nil`.

## Conventions

### Versions

`datalevin_abi_version()` returns `(major << 16) | minor`. Refuse to run
when the major version is one you were not written for. A minor version
only adds functions. ABI 1.1 added `datalevin_open_embedded` and
`datalevin_db_pull`. ABI 1.2 adds `datalevin_db_query_with_inputs`.

### Status and errors

Every call that can fail returns a `datalevin_status`:

| Status | Meaning |
| --- | --- |
| `DATALEVIN_OK` | The call succeeded |
| `DATALEVIN_ERROR` | The operation failed |
| `DATALEVIN_UNSUPPORTED` | The operation, feature or value is not supported |
| `DATALEVIN_INVALID_ARGUMENT` | An argument was null, not UTF-8 or otherwise invalid |

After a call that does not return `DATALEVIN_OK`, call
`datalevin_last_error()` on the same thread. It returns a pointer to a
`datalevin_error` with:

* `code`: the status that was returned;
* `kind`: the error kind. For a server or engine error this is the
  `:error` keyword name from Datalevin, such as
  `txlog/write-protocol-in-use`. Kinds produced by the library include
  `invalid-argument`, `unsupported-feature`, `unsupported-value`,
  `transport` and `protocol`;
* `message`: the error message, the same text the JVM API produces.

The pointer is never null. The error and its strings stay valid until
the next API call on the same thread. Copy them if you need them later.
Each call clears the thread's error first, so after a successful call
the error has code 0 and empty strings. Errors on one thread never
overwrite errors on another. Embedded errors expose the engine kind and
message. Additional Clojure exception data does not cross the bridge.

### Handles

`datalevin_connection` and `datalevin_database` are opaque handles.
Each one you receive is yours to release exactly once with its free
function, `datalevin_connection_free` or `datalevin_database_free`.
Passing null to a free function does nothing. Do not use a handle after
freeing it.

Free a connection's database handles before the connection itself. Do
not call operations on a database handle after its connection has been
freed. Free the handle without using it.

### Memory

Inputs are borrowed only for the duration of the call: the library
copies what it keeps. Strings are NUL-terminated UTF-8. Byte inputs are
pointer and length pairs. A null pointer is accepted only with a length
of zero.

Calls that return data fill in a `datalevin_bytes` out-parameter,
`{ptr, len}`, that you own. Release it exactly once with
`datalevin_free_bytes(ptr, len)`, passing back the same pointer and
length. Do not release it with `free`.

### Threads

Connection and database handles can be shared between threads. The
error slot belongs to each thread, so read the error on the thread that
made the failing call.

## Function reference

### `datalevin_abi_version`

```c
uint32_t datalevin_abi_version(void);
```

Returns the ABI version as `(major << 16) | minor`.

### `datalevin_last_error`

```c
const datalevin_error *datalevin_last_error(void);
```

Returns this thread's last error. See [status and errors](#status-and-errors).

### `datalevin_free_bytes`

```c
void datalevin_free_bytes(uint8_t *ptr, size_t len);
```

Releases bytes returned by another call. A null pointer or zero length
does nothing.

### `datalevin_connect_remote`

```c
datalevin_status datalevin_connect_remote(
    const char *addr, const char *username_or_null,
    const char *password_or_null, uint64_t timeout_ms,
    datalevin_connection **out);
```

Connects to the server at `addr`, given as `host:port`. The user name and
password can be null, in which case the server rejects authentication.
`timeout_ms` is the deadline for each request. On success `*out` receives a
connection, which holds a pool of sockets to the server.

### `datalevin_open_embedded`

```c
datalevin_status datalevin_open_embedded(
    const char *dir, datalevin_connection **out);
```

Creates an embedded connection rooted at the local directory `dir`. See
[embedded mode](#embedded-mode-experimental). In a library built
without embedded mode, this returns `DATALEVIN_UNSUPPORTED`.

### `datalevin_connection_free`

```c
void datalevin_connection_free(datalevin_connection *conn);
```

Closes the connection and releases the handle. Closing an embedded
connection stops new operations. Calls already running may finish after
close returns, keeping their database files and locks until then.

### `datalevin_database_open`

```c
datalevin_status datalevin_database_open(
    datalevin_connection *conn, const char *name,
    const uint8_t *schema_nippy_or_null, size_t schema_len,
    datalevin_database **out);
```

Opens the Datalog database `name`, creating it if it does not exist. The
schema is optional: pass encoded schema bytes, or null and 0 for none.
The schema uses the same format as in Clojure; see
[transact.md](transact.md).
On success `*out` receives a database handle.

For an embedded connection, `name` is either `"."`, for the connection's
directory itself, or a single directory name inside it.

### `datalevin_database_free`

```c
void datalevin_database_free(datalevin_database *db);
```

Releases a database handle. An embedded store releases its files and
locks once the last handle and any operations in progress have finished.
Do not free a handle while another thread is using that pointer. The
library reports embedded store close failures on standard error.

### `datalevin_db_transact`

```c
datalevin_status datalevin_db_transact(
    datalevin_database *db, const uint8_t *tx_nippy, size_t tx_len,
    datalevin_bytes *out_report);
```

Transacts encoded transaction data, in any form that `transact!`
accepts in Clojure, and returns the encoded transaction report.

For a remote database, if the connection is lost after the request is
sent, the call can fail with kind `ha/write-indeterminate`. The server
may or may not have committed the write. Recover the operation id with
`datalevin_last_error_client_op_id` and retry with
`datalevin_db_transact_with_op`. Calling `datalevin_db_transact` again
could apply the write twice.

### `datalevin_db_transact_with_op`

```c
datalevin_status datalevin_db_transact_with_op(
    datalevin_database *db, const uint8_t *tx_nippy, size_t tx_len,
    const uint8_t *client_op_id /* 16 bytes */,
    datalevin_bytes *out_report);
```

Transacts with your own 16-byte operation id, a UUID. A server that has
already committed the operation returns its recorded outcome instead of
applying it again. Reusing an id with different transaction data is
rejected. Remote databases only: on an embedded database this returns
`DATALEVIN_UNSUPPORTED`.

### `datalevin_last_error_client_op_id`

```c
datalevin_status datalevin_last_error_client_op_id(uint8_t *out);
```

Copies the operation id carried by this thread's last error into
`out[16]`. Returns `DATALEVIN_OK` only when the last error carries one,
which is the `ha/write-indeterminate` case. Unlike other calls, it does
not clear the thread's error when it succeeds.

### `datalevin_db_query`

```c
datalevin_status datalevin_db_query(
    datalevin_database *db, const char *query, datalevin_bytes *out_result);
```

Runs a Datalog query, given as text, against this database and returns
the encoded result. The database is the only input. See
[query.md](query.md).

### `datalevin_db_query_with_inputs`

```c
datalevin_status datalevin_db_query_with_inputs(
    datalevin_database *db, const char *query,
    const uint8_t *inputs, size_t inputs_len, datalevin_bytes *out_result);
```

Pass a headerless Nippy vector containing the inputs after the database
in `:in` order. For `[:find ?e . :in $ ?name :where [?e :name ?name]]`,
encode `["Mira"]`. Passing `NULL, 0` is equivalent to calling
`datalevin_db_query`. Release the result with `datalevin_free_bytes`.

### `datalevin_db_pull`

```c
datalevin_status datalevin_db_pull(
    datalevin_database *db, const uint8_t *pattern, size_t len,
    int64_t entity, datalevin_bytes *out_result);
```

Pulls the entity with id `entity` using an encoded pull pattern, such as
`[:name :age]` or `[*]`, and returns the encoded result.

### `datalevin_db_entity`

```c
datalevin_status datalevin_db_entity(
    datalevin_database *db, int64_t entity, datalevin_bytes *out_result);
```

Returns all attributes of the entity, as a pull with `[*]` would. An
entity with no attributes returns the encoding of `nil`.

## Embedded mode (experimental)

Embedded mode runs the Datalevin engine inside your process, without a
server or a JVM. The engine is a separate native library,
`libdatalevin`, built from the same Datalevin release with GraalVM
Native Image. Release builds of `libdatalevin` are not published yet.

To use embedded mode:

1. Build `datalevin-ffi` with `--features graal`.
2. Set `DATALEVIN_GRAAL_LIBRARY` to the absolute path of `libdatalevin`.
3. Call `datalevin_open_embedded` with a database directory, then open
   databases on it as usual.

The library is loaded by the first `datalevin_open_embedded` call and
stays loaded until the process exits. The call fails with kind
`protocol` if the variable is unset or if the library's Datalevin
version differs from the version the API was built for. If the path was
missing or the library could not load, correct the path and retry. Once
the engine isolate exists, changing images requires a process restart,
including after a version mismatch.

Embedded mode has these limits:

* **One engine per process.** Each separately linked copy of the Rust
  facade initializes its own isolate. The C library cannot detect a
  second copy in a Python extension or Node addon. Run embedded bindings
  and JVM engines in separate processes. File locks belong to the whole
  process, so two engines in one process can bypass them.
* **No runtime code evaluation.** The engine is compiled ahead of time
  and cannot evaluate Clojure code. Queries can use the built-in
  functions and predicates. Stored transaction functions work only when
  they were defined with `inter-fn` or `definterfn`; see
  [transact.md](transact.md). Custom types that rely on Clojure
  serialization or ordering functions cannot be read or written, and an
  operation that touches one fails with an error naming the type.
* **No query sources.** Queries over external data sources are refused
  with kind `query-source/unsupported`.
* **Performance.** The engine runs without a JIT compiler, so long
  queries can be slower than on the JVM. Startup is much faster.

Other processes can use the same database directory under the usual
rules for embedded databases; see [wal.md](wal.md).

## Not available yet

This version of the C API does not provide:

* `explain` or prepared queries;
* index and datom reads, such as `datoms` and `seek-datoms`;
* key-value databases;
* explicit transactions, transaction listeners and change subscriptions;
* functions written in your own language for queries or transactions;
* helpers to encode or decode values.

These are available in the [Clojure, Java, Python and JavaScript
APIs](language-compatibility.md). The [Rust API](rust-api.md) offers
more of them for remote connections.

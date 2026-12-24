# Transactions in Datalevin

Datalevin offers a rich set of transaction configurations to support
diverse use cases and needs. A description of the performance characteristics of
these different configurations can be found in [write
benchmark](../benchmarks/write-bench).

The foundation of all these transaction modes is a LMDB transaction.

## LMDB Transaction

Datalevin relies on the transaction mechanism of the underlying key-value store,
LMDB (Lightening Memory-Mapped Database), to achieve ACID. A standalone logical
write usually owns one LMDB write transaction. Explicit transaction bodies and
collected writes can combine several logical requests into one LMDB commit.

LMDB implements multiversion concurrency control (MVCC), so read and write are
independent and do not block each other. Read requires a read transaction. Write
requires a read-write transaction. These are normally two different
transactions.

Writes are serialized in LMDB, only one thread can write at a time. When
multiple threads write concurrently to the same key, whoever writes later wins
eventually, because writes are serialized. The first write succeeds, but the
value will then be overwritten by the second write.

Reads can be concurrent. Basically each reader thread reads its own view of the
data created at the moment the read transaction starts. When a read is concurrent
with a write, the newly written values are invisible to the reader, because read
transaction sees a view of the database that is consistent and up to the time
when the read transaction starts, which is before the write transaction commits.

LMDB suggests that:

> Avoid long-lived transactions. Read transactions prevent reuse of pages freed
> by newer write transactions, thus the database can grow quickly. Write
> transactions prevent other write transactions, since writes are serialized.

## Read transactions

An embedded query or pull reads one snapshot per database, including any
nested reads on the same thread. Use `d/with-read-transaction` to extend
that guarantee across several calls, even if another thread commits between
them. The snapshot starts on entry. A connection or DB binds a DB that you
can pass directly to Datalog reads. Application KV tables in the same
database share that snapshot.

Every part of a read must agree with the pinned revision. This includes
the schema, the table catalog, cached results and synchronous index state.
Schema changes invalidate cached results at commit. When a reader predates
a change, it can still read the old data without publishing those results
into the live cache.

Query planning uses the same snapshot as execution. The optimizer can
reuse a join plan for the same input revisions. If a worker cannot open
a matching reader, the calling thread handles that work. To inspect the
evidence and the selected physical plan, run
`(d/explain {:evidence? true :run? true} query db)` inside the body.

Full-text, vector and indexed-document searches use the snapshot with the
default synchronous indexing mode. Domains configured with
`:indexing-mode :async` remain eventually consistent. Their matches can
lag behind the snapshot or reflect a later update. Reading an entity
returned by a search still uses the pinned snapshot.

If the live vector graph has changed, the first synchronous vector search
rebuilds a private graph from the snapshot's checkpoint and later changes.
Subsequent searches in the same transaction can reuse it. Full-text search
can rebuild its document and term tables from the snapshot when the live
tables have changed or the search uses custom callbacks. Indexed-document
searches can also rebuild document references and paths from the snapshot.
Keep transactions short to release these resources and let LMDB reclaim old
pages.

```clojure
;; Open the application table once, before reading.
(d/open-dbi (d/datalog-kv conn) "app-state")

(d/with-read-transaction [db conn]
  {:total (d/q '[:find (sum ?v) . :where [_ :balance ?v]] db)
   :first-account (d/pull db [:balance] 1)
   :revision (d/get-value (d/datalog-kv db) "app-state" :revision)})
```

For a standalone KV store, pass its handle. The binding is then a KV handle.
Previously created tables are available on the first read after reopening
the store. A single `d/sample-kv` call counts entries and reads the selected
positions on one snapshot, even outside an explicit read transaction.

```clojure
(d/with-read-transaction [view kv]
  [(d/get-value view "accounts" 1)
   (d/get-value view "accounts" 2)])
```

For a callback, use `(d/with-read-transaction-fn source f)`. Java offers
`withReadTransaction` on both `Connection` and `KV`, with corresponding
static methods on `Datalevin`. The Java callback receives a borrowed handle
for the calling thread. It closes automatically when the callback exits.
Use the original connection or KV handle for work on another thread.

```java
Object balance = conn.withReadTransaction(view ->
    view.query("[:find ?v . :where [1 :balance ?v]]"));
Object revision = kv.withReadTransaction(view ->
    view.getValue("app-state", "revision"));
```

These examples open separate snapshots. To combine Datalog and KV reads
in one Java callback, use `view.datalogKV()` on the connection view.
The returned KV handle belongs to the callback thread and closes with
the connection view, even if the callback throws.

Nested reads in the same environment reuse the snapshot. The body runs on
the calling thread and releases its reader on return or exception. Create
and access lazy entities inside the body, and finish consuming cursors there.
Use `with-open` to release a `d/range-seq` promptly. Each read scope closes
any remaining ranges opened in its environment, including on exceptions.
Returning a Clojure DB or KV handle does not retain the snapshot.

In Clojure, reads you dispatch to another thread with `future`, `pmap` or
`core.async` do not inherit the snapshot. They can see newer commits without
warning, even if you wait for them inside the body. Remote requests on those
threads borrow a separate pooled connection. To process data in parallel
from one revision, realize the results on the calling thread first, then
pass the values to workers.

Other threads can continue writing. Dropping a DBI requires exclusive access
to the database catalog. Ordinary queries and explicit read transactions in
the same environment can both hold the catalog lock, even when they read a
different DBI. If `d/drop-dbi` fails with `:transaction/active-readers`,
retry after the readers finish.

Run `d/copy` outside the read transaction. A backup opens its own snapshot.
Both regular and compact copies fail with `:transaction/unsupported-copy`
inside a read transaction.

To read staged writes, pass the view from `d/with-transaction` or
`d/with-transaction-kv`. Writes to the same environment fail with
`:transaction/read-only`. This includes buffering documents for a later
commit, submitting asynchronous writes, re-indexing, processing index jobs,
rotating WAL snapshots and deleting WAL segments. In embedded mode a WAL GC
dry run is allowed. Embedded WAL reads, diagnostics and file listings can
reflect changes made after the reader opened.

### Lazy KV ranges

An embedded `d/range-seq` holds one reader until you close the range, so
every page sees the same snapshot. A remote `d/range-seq` fetches pages in
separate requests. Outside a transaction, a commit between requests can
make later pages reflect a newer revision.

For a consistent remote scan, open and consume the range inside the same
`d/with-read-transaction` body. This example returns the realized rows so
you can use them after the transaction ends.

```clojure
(d/with-read-transaction [view kv]
  (with-open [^java.lang.AutoCloseable rows
              (d/range-seq view "accounts" [:all])]
    (vec (seq rows))))
```

### Remote read transactions

The same examples work with a remote connection or KV store. The server
pins its reader before the callback starts. Use the same client and database
throughout the callback. A connection and its `d/datalog-kv` handle share
the snapshot, including prepared reads and successive pages of a range.
An independently opened client has its own view, even for the same URI.
If a query joins multiple databases, open a read transaction for each one
whose revision must remain stable. Each snapshot starts separately.
The client bypasses its ordinary read caches for the duration of the scope.

Read transaction logs, commit markers, watermarks, replica status and
snapshot or retention metadata outside the remote read transaction. These
commands consult live files or server state. The client and server reject
them inside the scope with `:transaction/read-only`. For an HA read with
a minimum LSN, obtain that position before opening the reader.

Each outer read reserves one pooled connection and one server transaction
slot. Nested reads on the same client and database reuse both. Size the pool
for simultaneous callbacks and any other requests they wait for. New clients
can attach to a running database with the default server configuration and
continue reading and writing. Opens that supply a schema or server options,
activate a runtime, or require recovery can wait for active readers. Complete
those opens before entering the callback.

The server releases the reader on close or disconnect. The default maximum
lifetime is 60 seconds, configurable with `:read-transaction-timeout-ms`.

On consensus HA databases, ordinary reads use the leader. Pass a positive
WAL position in `[db conn {:ha-min-lsn n}]` to allow a confirmed snapshot
on the selected endpoint, including a synchronized follower. See
[reading from a follower](ha.md#reading-from-a-follower).

The client can renew an expired session before the callback starts.
After opening, it stays on one server and socket. If the connection breaks
or the reader expires, the transaction fails with
`:transaction/snapshot-lost`. The client never replays the callback. Retry
the whole operation only if its application effects are safe to repeat.
Upgrade the server before using this API. An older server rejects the open
before the callback starts.

## Empty and unchanged Datalog transactions

A successful Datalog transaction consumes a transaction ID even when its report
contains no changed datoms. This includes `[]` and additions of values that are
already present. The consumed ID survives close/reopen according to the store's
configured durability policy, in both WAL and non-WAL mode. The next successful
transaction does not reuse it.

An empty report can skip datom and secondary-index planning, but a standalone
transaction still commits the transaction-counter and last-modified metadata.
Inside an explicit or collected transaction, logical requests can share one
physical commit. Their final metadata is persisted with the enclosing commit;
an abort does not persist the group's reserved IDs. WAL sequence numbers identify
physical WAL records and need not correspond one-to-one with logical transaction
IDs.

Commit-time `:db/ensure` checks and saved client-operation responses still run
for requests with no changed datoms. A replay of a saved client operation returns
the original response without consuming another transaction ID.

## Acknowledgement without a transaction report

Use `transact-ack!` when the caller only needs to know that a Datalog transaction
succeeded:

```clojure
(d/transact-ack! conn [{:user/name "Ivan"}]) ; => :transacted
```

It accepts the same transaction data and optional `tx-meta` as `transact!`,
updates the connection, and throws on failure. Validation, uniqueness checks,
and the configured durability policy still apply. Use `transact!` to obtain
changed datoms or allocated entity IDs.

For standalone remote transactions without transaction listeners, the server
atomically saves a compact acknowledgement for retries and returns it with DB
metadata. The client clears its read cache. This avoids saving and transmitting
the changed datoms a second time and requires a server supporting this API.
With transaction listeners, a full report is fetched for their callbacks.

Local calls and calls inside `with-transaction` use the regular transaction path
and discard its report. Inside `with-transaction`, `:transacted` means the write
has been staged; the enclosing transaction controls commit or abort.

## Additional Transaction Mechanisms

By default, each write transaction in LMDB flushes to disk when it commits,
which is an expensive operation even with today's SSD disks. Datalevin builds
two layers of additional transaction mechanisms on top to achieve higher level
of write throughput: WAL mode and asynchronous transaction functions.

### WAL mode

WAL mode enables Datalevin to escape the single writer limitation of LMDB. It
uses a sync queue to amortize the cost of expensive disk sync operations.
Details of the WAL mode are documented [here](wal.md).

### Asynchronous Transaction

Asynchronous transaction functions automatically batch transactions together to
reduce the number of expensive commit calls: `transact-kv-async` for KV
store, `transact-async` for Datalog store. Both return a future. On success, it
is realized after the data is flushed according to the configured durability
policy. On failure, dereferencing it throws the transaction exception. The
optional callback runs after the future is realized and receives the successful
transaction result or that exception.

Datalog async batches combine queued submissions without waiting for more by
default. To opt into a collection window, set the root value of
`datalevin.constants/*datalog-async-coalesce-ms*` to a positive number of
milliseconds, for example:

```clojure
(alter-var-root #'datalevin.constants/*datalog-async-coalesce-ms* (constantly 10))
```

The default is `0`, which disables waiting. With a positive window, batches
start when the window expires or they reach the 100,000-form cap; arrivals do
not extend the collection deadline. Waiting can reduce durable commit calls
during producer refill, at the cost of up to the configured window's extra
latency for sparse traffic and potentially higher completion latency for
larger batches. Executor threads do not inherit caller bindings. This setting
also affects the blocking `transact` wrapper.

`transact` function is a blocked version of `transact-async`, that will block
until the future is realized. One can call a sequence of `transact-async`,
followed by a `transact` to achieve good batching effect and deterministic commit
at the same time, for the asynchronous transactions are still committed in
order, so the last realized future indicates all the prior calls are
already committed. Or one can `deref` the future of the last asynchronous calls
manually, or put in a callback for the last call.

The batching of asynchronous transactions is adaptive to work load. The higher
the load, the bigger the batch size. Asynchronous transactions is recommended
for heavy write workload as they can increase throughput orders of magnitude
while providing low latency. See [blog
post](https://yyhh.org/blog/2025/02/achieving-high-throughput-and-low-latency-through-adaptive-asynchronous-transaction/).

It is still useful to manually batch transaction data in user code, as the
effect of auto batching and manual batching compounds. The compound batching
effect in KV transaction is more pronounced than in Datalog transaction.

## Non-durable LMDB Environment Flags

Datalevin write transactions by default are guaranteed to be durable, i.e. no
risk of data loss or DB corruption in case of system crash. As mentioned above,
this fully safe durable write condition has some performance implications since
syncing to disk is expensive.

LMDB supports some faster, albeit less durable write conditions. By passing
in some environment flags when opening the DB, or calling `set-env-flags`
function, significant write speed up can be achieved, with some caveats. The
follwing table lists these flags and their implications.

| Flags | Meaning | Speedup in Mixed Read/Write | Implications |
|----|----|----|---|
| `:nometasync` | Only sync data pages when commit, do not sync meta pages | up to 5X | Last transaction may be lost at untimely system crashes, but integrity of DB is retained |
| `:nosync` | Don't msync when commit | up to 20X | OS is responsible for syncing the data. Untimely system crash may render the DB corrupted. |
| `:writemap` + `:mapasync` | Use writable memory map and asynchronous commit | up to 25X | Untimely system crash may render the DB corrupted; Buggy external code may accidentally overwrite DB memory; Some OS fully preallocates the disk to the specified map size. |

Here are some examples of passing the env flags:

```Clojure
(require '[datalevin.core :as d])
(require '[datalevin.constants :as c])

;; Pass :nosync to my-kvdb KV store
(def kv-db (d/open-kv "/tmp/my-kvdb" {:flags (conj c/default-env-flags :nosync)}))

;; Turn off :nosync
(d/set-env-flags kv-db [:nosync] false)

;; Set :temp? true for a KV store automaticaly adds :nosync,
;; this DB will also be deleted on graceful JVM exit.
(d/open-kv "/tmp/tmp-kvdb" {:temp? true})

;; Pass :writemap + :mapasync to testdb Datalog store
(d/get-conn "/tmp/testdb" {}
            {:kv-opts {:flags (-> c/default-env-flags
                                  (conj :writemap)
                                  (conj :mapasync))}})

```

Setting these flags improves write speed signficantly, users can then manually
call `sync` function at appropriate time to force flusing to disk in application
code. Timely backups may also mitigate some potential data loss. Combining these
techniques may achieve desirable write speed and durability trade-off.

## Explicit Synchronous Transaction

In addition to `:db/cas` or `:db.fn/cas` transaction functions, to obtain
features such as compare-and-swap semantics, that is, a group of reads and
writes are treated as a single atomic action, Datalevin exposes explicit
synchronous transaction as another mechanism.

For key-value API, `with-transaction-kv` macro is used for explicit transaction.
`with-transaction` macro is similarly used for Datalog API. Basically, all the
code in the body of the macros run inside a single read/write transaction with a
single thread. These work the same in all modes of Datalevin: embedded,
client/server, or babashka pod. For usage examples, see tests in
`datalevin.withtxn-test` or `datalevin.remote-withtxnkv-test`.

Rollback from within the transaction can be done with `abort-transact-kv` and
`abort-transact`.

In local WAL mode, each outer explicit transaction has its own native commit or
rollback outcome. Aborting or throwing from its body does not cancel unrelated
queued writes, and the collector does not replay the body. Ordinary prepared
writes can still share a batch. Nested explicit transactions join their outer
transaction, so aborting a nested transaction rolls back the outer one.

Explicit transactions can be given a timeout:

```clojure
(d/with-transaction [conn1 conn {:timeout-ms 5000}]
  ...)

(d/with-transaction-kv [kv1 kv {:timeout-ms 5000}]
  ...)
```

The default timeout is unset. It can be changed with
`explicit-transaction-timeout` or `set-explicit-transaction-timeout!`; pass
`nil` to disable it. The timeout interrupts the transaction thread and aborts
the transaction when control returns to the macro. Code that ignores
interruption can still run until it returns.

For remote transactions, the server's socket read timeout does not limit idle
time between transaction requests. Once a request starts arriving, its complete
frame must arrive within `:read-timeout-ms`; stalled copy-in transfers also remain
subject to this limit. Losing the owning socket still aborts the transaction.

Java exposes `withTransaction(timeoutMs, fn)` and
`setExplicitTransactionTimeout(...)`; Python exposes
`with_transaction(fn, timeout_ms=...)` and `set_explicit_transaction_timeout`;
JavaScript exposes KV `withTransaction(fn, { timeoutMs })` and
`setExplicitTransactionTimeout`. JavaScript Datalog transaction callbacks remain
unsupported because the Node JVM bridge can deadlock on callback re-entry.

Small standalone remote `transact!` calls execute and commit on the server in
one request; bulk transactions continue to use streaming. This includes
transaction functions: their reads and resulting writes run under the server's
writer lock. Calls inside `with-transaction` join the existing explicit
transaction and commit when its outer scope finishes.

### Atomic KV updates

`update-kv` reads one value, applies a function, and writes its replacement in
the same transaction. Remote calls execute on the server in one request:

```clojure
(require '[datalevin.interpret :as inter])

(def increment-counter
  (inter/inter-fn [old amount] (+ (long (or old 0)) (long amount))))

(d/update-kv kv "counters" :visits increment-counter :data :long 1)
```

The function receives nil for a missing key. Its result must be a non-nil value
of the specified type; an exception or invalid value aborts the update. The
return value is `:transacted`. This API supports single-valued DBIs, not dupsort
lists. Functions must be free of side effects because a map resize can retry
them. Embedded calls also accept ordinary Clojure functions. Inside
`with-transaction-kv`, the update joins that transaction, including its rollback.

## Transaction Functions in Datalog Store

As mentioned above, in addition to `with-transaction`, transaction functions can
be used in Datalog store for atomic actions. In addition to `:db/cas`, two types
of customized transaction functions can be written.

`:db/fn` allows stored transaction functions. Such functions need to be defined
using `inter-fn` or `definterfn`.  This is necessary in order to support
de-serialization of functions without calling Clojure `eval`. This requirement
is needed to accommodate GraalVM native image. `eval` generates classes at
runtime, so it cannot be used in native image, which has a closed world
assumption.  This way of defining a function is also necessary when a function
needs to be passed over the wire to servers or babashka. The source code of the
function will be interpreted by [sci](https://github.com/babashka/sci) instead,
so there are some limitations. In addition to built-in Datalevin functions and
whitelisted Clojure forms, an `inter-fn` can call public vars from already
loaded application namespaces by fully qualified symbol. Those namespaces and
vars must be available anywhere the stored source is later compiled or thawed,
such as a server process. `clojure.*`, `datalevin.*`, and Java/class-like
namespaces are not auto-exposed this way.

`:db.fn/call` is another way to call a transaction function, which does not
store the function in the database, so this is usable in embedded mode, where
that function is available in user code to call and that function can be a
regular Clojure function.

For non-Clojure runtimes, Datalevin also supports descriptor-backed UDFs with
`:db/udf`. In this mode the database stores data describing the function rather
than executable code. The actual implementation is provided by a transient
runtime registry when the database is opened.

The supported descriptor keys are:

* `:udf/lang`
* `:udf/kind`
* `:udf/id`
* optional `:udf/version`

Descriptors reject unsupported keys. `:udf/version`, when present, must be a
keyword, string, integer, or nil.

Transaction UDFs use `:udf/kind :tx-fn`.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.udf :as udf])

(def descriptor {:udf/lang :java
                 :udf/kind :tx-fn
                 :udf/id   :user/bootstrap})

(def registry
  (doto (udf/create-registry)
    (udf/register! descriptor
      (fn [_db name]
        [{:db/id -1 :user/name name}]))))

(def conn
  (d/create-conn
    "/tmp/testdb"
    {:user/name {:db/valueType :db.type/string
                 :db/unique    :db.unique/identity}}
    {:runtime-opts {:udf-registry registry}}))

;; inline descriptor call
(d/transact! conn [[:db.fn/call descriptor "Ada"]])

;; installed descriptor
(d/transact! conn [{:db/ident :user/bootstrap
                    :db/udf   descriptor}])

;; installed transaction UDFs can be called by their :db/ident
(d/transact! conn [[:user/bootstrap "Bob"]])
```

In embedded mode, `:db.fn/call` can still take a regular Clojure function. In
client/server mode, atomic transaction UDFs execute on the server, so the
server process must have the corresponding runtime registry or resolver
configured. See [server](server.md).

`:db/ensure` can use predicate UDFs for transaction assertions from non-Clojure
runtimes. Use `:udf/kind :predicate`; the transaction engine invokes the
predicate with `db-after` followed by the resolved `:db/ensure` arguments. The
predicate can be an inline descriptor map, a registered UDF id keyword, or an
installed `:db/udf` ident. Any falsey return aborts the transaction.

```clojure
(def open-account? {:udf/lang :java
                    :udf/kind :predicate
                    :udf/id   :account/open?})

(d/transact! conn [{:db/id "acct" :account/status :open}
                   [:db/ensure open-account? "acct"]
                   [:db/ensure :account/open? "acct"]])
```

For usage examples, see tests in `datalevin.test.transact`.

## Bulk Load Data into Datalog Store

### By Transaction

The most straightforward method of transacting data at a time using `transact!`
works quite well for many cases, especially in WAL mode. To have a much higher
throughput, use `transact-async` instead.

In non-WAL mode, a single write thread is effective at a time, parallel
transactions actually slow writes down due to mutex contention and
thread switching overhead. Use WAL mode (opt-in for local Datalog stores) if
concurrent writers are needed.

Transacting Datalog data involves a great number of data transformation and
integrity checks. When initializing a DB with data, it may not be necessary to
pay the price of this transaction overhead.

### By `init-db` and `fill-db`

If it is possible, a much faster way of bulk loading data into an empty DB is to
directly load a collection of prepared datoms using `init-db` function. However,
it is the caller's responsibility to ensure these datoms are correct because data
integrity checks and temporary entity ID resolution are not performed.

Composite attributes declared with `:db/tupleAttrs` are maintained automatically
by both `init-db` and `fill-db`. Each batch derives the affected tuples from its
final source values, replacing stale tuples and removing tuples whose sources
are all absent. Source attributes may arrive in different batches. Composite
datoms supplied in an import are recomputed from their sources, so callers do
not need to generate them or run a separate maintenance pass.

For both local and remote databases, `init-db` commits all datom batches in
one transaction. A failed load rolls back its datom writes, including earlier
batches. Database creation and schema setup happen before loading and are not
rolled back.

Similarly, `fill-db` can be used to bulk load additional collections of prepared
datoms into a DB that is not empty. The same caution on datoms preparation need
to apply.

The manual datoms prepared process is mainly about making up correct entity
IDs, which would not be too difficult if the numbers of entities to load is
known ahead of time. See JOB benchmark to see [an
example](../benchmarks/JOB-bench/src/datalevin_bench/core.clj).

## Transactable Entities in Datalog store

In other Datalog DBs (Datomic®, DataScript, and Datahike) `d/entity` returns a type
that errors on associative updates. This makes sense because Entity represents
a snapshot state of a DB Entity and `d/transact` demarcates transactions.
However, this API leads to a cumbersome developer experience, especially
for the removal of fields where vectors of `[:db/retract <eid> <attr> <optional eid>]`
must be used in transactions because `nil` values are not allowed.

Datalevin ships with a special Entity type that allows for associative updates
while remaining immutable until expanded during transaction time (`d/transact`).
This type works the same in either local or remote mode.

Below are some examples. Look for the `:<STAGED>` keyword in the printed entities

```clojure
(require '[datalevin.core :as d])

(def db
  (-> (d/empty-db nil {:user/handle  #:db{:valueType :db.type/string
                                          :unique    :db.unique/identity}
                       :user/friends #:db{:valueType   :db.type/ref
                                          :cardinality :db.cardinality/many}})
      (d/db-with [{:user/handle  "ava"
                   :user/friends [{:user/handle "fred"}
                                  {:user/handle "jane"}]}])))

(def ava (d/entity db [:user/handle "ava"]))

(d/touch ava)
; => {:user/handle ava, :user/friends #{#:db{:id 3} #:db{:id 2}}, :db/id 1}
(assoc ava :user/age 42)
; => {:user/handle  ava
;     :user/friends #{#:db{:id 3} #:db{:id 2}},
;     :db/id        1,
;     :<STAGED>     #:user{:age [{:op :assoc} 42]}} <-- staged transaction!

(d/touch (d/entity db [:user/handle "ava"]))
; => {:user/handle ava, :user/friends #{#:db{:id 3} #:db{:id 2}}, :db/id 1}
; immutable! – db entity remains unchanged

(def db2 (d/db-with db [(assoc ava :user/age 42)]))

(def ava-with-age (d/entity db2 [:user/handle "ava"]))

(d/touch ava-with-age)
;=> {:user/handle "ava",
;    :user/friends #{#:db{:id 3} #:db{:id 2}},
;    :user/age 42, <-- age was transacted!
;    :db/id 1}

(def db3
  (d/db-with db2 [(-> ava-with-age
                      (update :user/age inc)
                      (d/add :user/friends {:user/handle "eve"}))]))

;; eve exists
(d/touch (d/entity db3 [:user/handle "eve"]))
;; => {:user/handle "eve", :db/id 4}

; eve is a friend of ada
(d/touch (d/entity db3 [:user/handle "ava"]))
;=> {:user/handle "ava",
;    :user/friends #{#:db{:id 4} <-- that's eve!
;                    #:db{:id 3}
;                    #:db{:id 2}},
;    :user/age 43,
;    :db/id 1}

; Oh no! That was a short-lived friendship.
; eve and ava got into an argument 😔

(def db4
  (d/db-with
    db3
    [(d/retract (d/entity db3 [:user/handle "ava"]) :user/friends [{:db/id 4}])]))

(d/touch (d/entity db4 [:user/handle "ava"]))
;=> {:user/handle "ava",
;    :user/friends #{#:db{:id 3} #:db{:id 2}}, ; <-- eve is not a friend anymore
;    :user/age 43,
;    :db/id 1}
```

For more examples have a look at the
[tests](https://github.com/juji-io/datalevin/blob/master/test/datalevin/test/entity.clj#L45-L116).

This Entity API is new and can be improved. For example, it does not currently
resolve lookup refs like `[:user/handle "eve"]`. If you'd like to help, feel
free to reach out to @den1k.

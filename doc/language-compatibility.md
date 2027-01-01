# Language Compatibility Matrix

This matrix tracks the public Datalevin API surface across Clojure, Java,
Python, and JavaScript. It is meant to make parity gaps explicit before 1.0.

Status key:

* Yes: public, idiomatic API exists.
* Partial: usable API exists, but ergonomics or coverage differ.
* No: no public API in that language yet.
* N/A: the Clojure API is already native data or a lower-level implementation
  detail, so a wrapper is not needed.

## Native Python and Node.js packages

The supported targets are Linux x86-64 and ARM64 with glibc 2.28 or newer,
macOS 14 or newer on Apple Silicon, and Windows x86-64. Intel Macs
(`darwin-x64`) and musl-based Linux distributions such as Alpine are
unsupported. Use one embedded binding per process. For applications that
mix Python, Node.js and the C API, connect to a Datalevin server or isolate
the embedded engines in separate processes.

If you build your own engine with the published `dtlvnative` 1.2.10 JARs,
it requires glibc 2.34 on x86-64 or 2.38 on ARM64. Building the outer
library on an older distribution does not lower those requirements.

## Datalog

| Capability | Clojure | Java | Python | JavaScript |
| --- | --- | --- | --- | --- |
| Open local Datalog connection | Yes | Yes | Yes | Yes |
| Query, pull, explain | Yes | Yes | Yes | Yes |
| Prepared query / pull / execution | Yes, `prepare-q` / `prepare-pull` / `execute-prepared` | Yes, `prepareQuery` / `preparePull` / `executePrepared` | Partial, reusable forms | Partial, reusable forms |
| Idiomatic, composable query forms | N/A, native data | Partial, `DatalogQuery` / `QueryClause` | Yes, pure `q` forms | Yes, pure `q` forms |
| Multiple source databases in `q` / `explain` | Yes | Yes, pass `Connection` sources | Yes, local | Yes, local |
| Synchronous transaction | Yes | Yes | Yes | Yes |
| Acknowledgement-only transaction | Yes, `transact-ack!` | Yes, `transactAck` | Yes, `transact_ack` | Yes, `transactAck` |
| Unindexed attributes and index backfill | Yes, `:db/noindex` / `index-attr` | Yes, `noIndex` / `indexAttr` | Yes, local | Yes, local |
| Async transaction | Yes | Yes, `CompletableFuture` | Yes, `Future` | Yes, `Promise` |
| Simulated transaction report from tx data | Yes | Yes | Yes, local | Yes, local |
| Transaction listeners: `listen!` / `unlisten!` | Yes | Yes | Yes, per connection | Yes, per connection |
| Remote database subscriptions: `listen-db!` / `unlisten-db!` | Yes | Yes, `listenDb` / `unlistenDb` | Yes | No |
| Datalog transaction callback | Yes, `with-transaction` | Yes, `withTransaction` | Yes | Yes |
| Datalog transaction callback timeout | Yes | Yes | No | No |
| Transaction entity maps/forms | Yes | Yes, maps and `Tx` builders | Yes, pure `tx` forms plus dictionaries/lists | Yes, pure `tx` forms plus objects/arrays |
| Transactable existing entity objects | Yes | No | No | No |
| Lazy entity reads | Yes | Yes | Partial, materialized | Partial, materialized |
| Eager entity map/touch | Yes | Yes | Yes | Yes |
| Datom/index reads: `datoms`, `seek-datoms`, `index-range`, `count-datoms` | Yes | Yes | Yes, local | Partial, local index range |
| Full-text datom reads | Yes | Yes | Yes, local | No |
| Bulk load: `init-db` / `fill-db` | Yes | Yes | Yes | Yes |
| Datalog-backed KV access | Yes | Yes | Yes | Yes |
| Highest allocated entity id: `max-eid` / `maxEid` / `max_eid` | Yes | Yes | Yes | Yes |
| Datalog index cache limit getter/setter | Yes | Yes | Yes, local | No |
| Re-index Datalog store | Yes | Yes | No | No |

### Datalog notes

Python and Node.js use native libraries. Local and remote transactions
support callbacks and explicit rollback. Prepared forms can be executed repeatedly
but do not guarantee a cached execution plan. Python's remote prepared reads
use the Rust client's prepared operations. Use typed keyword and symbol
objects in composed queries to distinguish them from string data.

## KV

| Capability | Clojure | Java | Python | JavaScript |
| --- | --- | --- | --- | --- |
| Open KV store | Yes | Yes | Yes | Yes |
| Prepared KV point reads | Yes, `prepare-get-value` | Yes, `prepareGetValue` | Partial, reusable forms | Partial, reusable forms |
| Open/list/clear/drop DBIs | Yes | Yes | Partial, clear and drop local | Partial, clear and drop local |
| Entries and basic get/range reads | Yes | Yes | Yes | Yes |
| KV transaction data writes | Yes | Yes | Yes | Yes |
| Atomic KV updates: `update-kv` | Yes | Yes, `KV.update` / `updateKv` | Yes, callable | Yes, callable |
| List DB operations: get, put, delete, count, membership | Yes | Yes | Yes, local | Partial, local |
| List DB range reads: range, first, first N, range counts | Yes | Yes | Yes, local | No |
| List DB functional scans: visit, filter, filter count, keep, some | Yes | Yes | Partial, local | Partial, local keep |
| List DB raw-buffer functional scans | Yes | Yes | No | No |
| Range helpers: range count, key range, key range count | Yes | Yes | Yes, local | No |
| Rank/sample helpers: first, first N, rank, by-rank, entry by-rank, sample | Yes | Yes | Yes, local | Partial, local |
| Stats, copy, sync | Yes | Yes | Yes, local | Yes, local |
| Runtime env flag read/mutation | Yes | Yes | Yes, local | Yes, local |
| KV transaction callback | Yes, `with-transaction-kv` | Yes, `withTransaction` | Yes | Yes |
| KV transaction callback timeout | Yes | Yes | No | No |
| Explicit KV begin/commit/abort | Partial, lower-level storage primitives | Yes, `KVTransaction` | Yes | Yes, local |
| KV re-index | Yes | Yes | No | No |

### KV notes

Native callbacks receive decoded values. Passing Clojure function source
to `update` and raw buffer visitors are unsupported.

## Operational APIs

| Capability | Clojure | Java | Python | JavaScript |
| --- | --- | --- | --- | --- |
| Copy/backup | Yes | Yes | Yes, local | Yes, local |
| Sync | Yes | Yes | Yes, local | Yes, local |
| Default explicit transaction timeout getter/setter | Yes | Yes | No | No |
| Snapshot creation/listing | Yes | Yes | Yes, local | Yes, local |
| Tx log watermarks | Yes | Yes | Yes, local | Yes, local |
| Tx log GC | Yes | Yes | Yes, local | Yes, local |
| Open/inspect tx log | Yes | Yes | Yes, local | Yes, local |
| Remote client open/close | Yes | Yes | Yes | Yes |
| Remote replica status | Yes | Yes | Yes | Yes |
| Remote HA membership admin | Yes | Yes | No | No |

## Search, Vector, and Idoc

| Capability | Clojure | Java | Python | JavaScript |
| --- | --- | --- | --- | --- |
| Full-text search through Datalog schema/options | Yes | Yes | Yes | Yes |
| Full-text search pagination: `:limit`, `:offset`, `:paging-cache-pages` | Yes | Yes | Yes | Yes |
| Full-text custom analyzer/query analyzer through Datalog search-domain UDFs | Yes | Yes | Yes, local | Yes, local |
| Vector search through Datalog schema/options | Yes | Yes | Yes | Yes |
| Idoc schema/options | Yes | Yes | Yes | Yes |
| Search/vector/idoc option builders | N/A, native maps | Yes | Yes | Yes |
| Standalone KV search engine | Yes | Yes | Yes, local | Yes, local |
| Standalone vector index | Yes | Yes | Yes, local | Yes, local |
| Built-in embedding provider option maps, including OpenAI-compatible | Yes, native maps | Yes | Yes | Yes |
| Local llama.cpp embedder/generator handles | Yes, providers | Yes | Yes, local | Yes, local |
| Custom in-process embedding provider objects | Yes | No | No | No |
| Search index writer: create, write, commit | Yes | Yes | Yes, local | Yes, local |
| Search engine re-index | Yes | Yes | Yes, local | Yes, local |

## UDFs and Data Helpers

| Capability | Clojure | Java | Python | JavaScript |
| --- | --- | --- | --- | --- |
| UDF registry creation | Yes | Yes | Yes, local | Yes, local |
| Custom type registration and host class codecs | Yes | Yes | Yes | Yes |
| UDF descriptor helper | Yes | Yes | Yes | Yes |
| Register/unregister UDF | Yes | Yes | Yes, local | Yes, local |
| Query UDF calls | Yes | Yes | Yes, local | Yes, local |
| Predicate UDF calls | Yes | Yes | Yes, local | Yes, local |
| Transaction UDF registration | Yes | Yes | Yes, local | Yes, local |
| Analyzer/query-analyzer UDF registration | Yes | Yes | Yes, local | Yes, local |
| Keyword helper | N/A, native keyword syntax | Yes | Yes | Yes |
| Symbol helper | N/A, native symbol syntax | Yes | Yes | Yes |
| EDN read/write helpers | Yes | Yes | Yes | Yes |
| Schema construction helpers | N/A, native maps | Yes | Yes | Yes |
| Transaction construction helpers | N/A, native maps/vectors | Yes | Yes | Yes |

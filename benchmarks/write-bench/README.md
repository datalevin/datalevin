# Write Benchmark

This benchmark measures end-to-end write throughput and request latency for
Datalevin's Datalog and key-value APIs. It compares Datalog with SQLite through
embedded JDBC where the workloads are equivalent. Transaction parsing, value
encoding, data generation, and result decoding are included.

## Workloads

All workloads use deterministic person records containing a 36-byte UUID
string identity, first name, last name, and age from 18 through 90.

| System | Person representation |
|---|---|
| Datalog | `:person/id`, `:person/first-name`, `:person/last-name`, and `:person/age`; ID is `:db.unique/identity` |
| SQLite | `person_id TEXT PRIMARY KEY NOT NULL`, two `TEXT` name columns, and `age INTEGER`, with separate indexes on `first_name`, `last_name`, and `age` |
| Datalevin KV | UUID string key and a data map containing first name, last name, and age |

SQLite uses an ordinary rowid table. It assigns a signed 64-bit rowid and
maintains a separate unique index for the string primary key, and main index for
other three columns.

### Pure write

Pure write inserts one million people into a fresh database. A batch is one API
transaction containing 1, 10, 100, or 1000 records. The initial records use
even logical key slots mapped deterministically to UUID strings.

SQLite uses one connection-scoped prepared `INSERT`. Each request binds its
records with JDBC `addBatch`, calls `executeBatch`, and commits once with
auto-commit disabled.

### Concurrent

Concurrent mode runs the person-record write workload through multiple callers.
Datalog concurrent writes require WAL. SQLite gives each caller a separate JDBC
connection with a 10-second busy timeout.

### Mixed

Mixed mode starts with one million people and performs one million read/write
pairs. Each pair reads a person by UUID and then upserts a complete person
record containing first name, last name, and age. Read/write operations are 50/50
proportion.

Read and write slots are selected independently from 1 through two million,
giving an initial 50% hit/upsert probability. Sync tasks complete each write
before starting the next read. Async Datalevin tasks keep up to 1000 submitted
writes outstanding; subsequent reads use the latest available connection
snapshot without a read-your-write barrier. SQLite uses connection-scoped
prepared lookup and `INSERT ... ON CONFLICT DO UPDATE` statements, matching
Datalevin identity upsert semantics.

### KV

KV uses the same generated person identities and values. It has no equivalent
row-store task in this benchmark, so it is compared only across its own
durability conditions and is not part of the Datalog/SQLite comparison.

## Running

Run commands from this directory. Use a disk-backed location and a fresh target
for each measurement.

### Pure write

| Task | API |
|---|---|
| `dl-sync` | Datalog `transact!` |
| `dl-async` | Datalog `transact-async` |
| `sql-tx` | SQLite prepared JDBC batch with one commit per request while maintaining the three explicit value indexes |

Append `-wal` to enable WAL, for example `dl-sync-wal`, `dl-async-wal`,
or `sql-tx-wal`.

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-write/dl-sync-b1"' \
  :batch 1 \
  :f dl-sync \
  > dl-sync-b1.csv
```

For a named WAL durability profile:

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-write/dl-async-wal-b10"' \
  :batch 10 \
  :f dl-async-wal \
  :durability-profile :strict \
  > dl-async-wal-b10.csv
```

### Concurrent

Set `:threads` to the number of callers:

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-write/dl-sync-wal-b1-t8"' \
  :batch 1 \
  :f dl-sync-wal \
  :durability-profile :strict \
  :threads 8
```

Strict-mode commit timeouts invalidate the run.

### Mixed

Mixed mode runs against the database target created by a completed pure-write
measurement:

```bash
clj -X:mixed \
  :dir '"/private/tmp/dtlv-write/dl-sync-wal-b1000/dl-sync-wal-1000-relaxed"' \
  :f dl-sync-wal \
  :durability-profile :relaxed
```

A mixed run mutates its input database. Prepare an independent identical
database for each measurement. Published mixed results use clones of the
batch-1000 initial targets.

### KV

Use `kv-sync`, `kv-async`, or their `-wal` variants with the write entry point:

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-write/kv-sync-b1"' \
  :batch 1 \
  :f kv-sync
```

The cache-oriented non-durable study uses only non-WAL `kv-sync`. Select one
of the three named LMDB flag policies with `:kv-non-durable-profile`:

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-kv-nosync-b100"' \
  :batch 100 \
  :f kv-sync \
  :kv-non-durable-profile :nosync
```

Accepted values are `:nometasync`, `:nosync`, and `:writemap-mapasync`.
The benchmark rejects this option for WAL, async, Datalog, and SQLite tasks and
records both the selected profile and effective LMDB flags in `results.edn`.

### Smoke tests and output

Use a smaller total only for smoke testing:

```bash
clj -X:write \
  :base-dir '"/private/tmp/dtlv-write-smoke"' \
  :batch 5 \
  :f dl-async \
  :total 20 \
  :report 0
```

Progress and the manifest path go to stderr; the measurement CSV goes to
stdout. `clj -X:suite` is a compatibility alias for the one-pass protocol. It
accepts `:measurement-writes` as an alias for `:total` and rejects the old
`:warmup-writes` option.

## Methodology

### Measurement protocol

Publishable results use one measurement pass. Pure write starts with a fresh
empty database; mixed starts with an independent clone of its defined
preloaded image. There is no discarded warmup pass: database growth, page
allocation, and sync costs are part of the workload. Use the same dataset,
seed, caller count, and durability settings for every comparison. Run on an
otherwise idle machine.

Data generation is included in end-to-end throughput but excluded from the API
call-latency sample. The default seed is 42. Initial and final record counts are
verified exactly.

The `write` entry point rejects existing targets. With `:base-dir`, it writes a
`results.edn` manifest containing the protocol, database path, durability and
storage configuration, software versions, platform information, and metrics.

Do not use a memory-backed `/tmp` filesystem. On macOS, `/private/tmp` is
normally disk-backed; verify the mount on the benchmark host.

### Durability

| Condition | Datalevin | SQLite |
|---|---|---|
| Default | LMDB default sync | rollback journal, `synchronous=FULL` |
| WAL `:strict` | WAL `fsync` acknowledgment | WAL, `synchronous=FULL` |
| WAL `:relaxed` | bounded group flushing | WAL, `synchronous=NORMAL` |
| WAL `:extra` | extra full sync on supported platforms | WAL, `synchronous=EXTRA`, `fullfsync=ON` |

WAL tasks default to `:strict`. Set `:durability-profile` to `:relaxed` for
batched durability or `:extra` for stronger-than-default OS sync behavior.
Durability profiles are rejected for non-WAL tasks.

The separate non-durable KV study uses the documented non-WAL LMDB policies:

- `:nometasync` omits synchronous metadata-page flushing; the last transaction
  can be lost after a system crash while database integrity is retained.
- `:nosync` leaves data-page flushing to the operating system and can corrupt
  the database after an untimely system crash.
- `:writemap-mapasync` enables a writable memory map with asynchronous map
  flushing and has the additional writable-map safety and allocation caveats.

These profiles are intended to represent cache-like uses, so the benchmark
deliberately measures them only through synchronous, non-WAL KV writes.

The benchmark verifies SQLite's journal, synchronous, and full-sync settings
before measuring. On macOS, `:extra` is a separately labeled stronger
durability condition. SQLite documents `synchronous=EXTRA` and
[`fullfsync`](https://sqlite.org/pragma.html#pragma_fullfsync) separately; this
profile enables both.

### Async batching

Datalevin's async APIs adaptively combine queued API requests into physical
transactions. The request count is therefore not a physical commit count.

The benchmark caps outstanding work at 1000 API requests and 100,000 records.
The effective request cap is 1000 for batches 1, 10, and 100, and 100 for batch
1000. Override these with `:in-flight` and `:in-flight-writes`; `results.edn`
records both limits and the effective cap.

### Physical storage work

Datalevin materializes EAV and AVE entries for all four person attributes.
SQLite writes the row table and string-primary-key index and also maintains
separate indexes on `first_name`, `last_name`, and `age`. These provide
comparable single-column value lookup coverage, but must be declared explicitly
by the developer. The comparison aligns logical records and API transaction
boundaries, not byte-for-byte physical index work.

### Metrics and validation

The measurement CSV reports:

- `Writes` and `Requests`: completed records or mixed pairs, and API
  transactions.
- `Time`: elapsed time through the last completion callback.
- `Throughput`: completed records divided by elapsed time.
- `Call Mean`: time spent in the transaction API call; for async tasks this is
  primarily submission time.
- `Completion Mean/P50/P95/P99`: submission-to-callback latency after commit
  acknowledgment.

Completion latency is per API request. Every async request participates in a
completion barrier. A transaction error, timeout, missing callback, SQLite
configuration mismatch, or final count mismatch fails the run.

Run the correctness suite with:

```bash
clj -M:test
```

The shared async executor is tested in the main project with:

```bash
lein test datalevin.async-test
```

## Datalevin 1.2.12 results

Datalevin reports medians across three trials, each with a fresh database and
25,000 to 100,000 records. Batch size is records per transaction.

| Datalevin API and durability | Batch | Threads | Datalevin writes/s | SQLite writes/s | Datalevin completion p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Datalog sync, strict WAL | 1 | 1 | 16,727 | 8,822 | 0.081 |
| Datalog sync, strict WAL | 1 | 8 | 44,529 | 14,203 | 0.255 |
| Datalog sync, strict WAL | 100 | 1 | 101,096 | 22,840 | 1.471 |
| Datalog async, strict WAL | 1 | 1 | 243,272 | — | 6.977 |
| KV sync, strict WAL | 1 | 1 | 19,725 | — | 0.068 |
| KV sync, strict WAL | 1 | 8 | 83,384 | — | 0.214 |
| Datalog sync, default LMDB | 100 | 1 | 24,800 | 14,171 | 7.102 |
| KV sync, default LMDB | 100 | 1 | 55,605 | — | 2.541 |

SQLite pairs with synchronous Datalog. It used WAL with `synchronous=FULL`
for the strict-WAL rows and the rollback journal for the default row. The
eight-caller case used 40,000 records in both engines. The other SQLite cases
used one million records.

The strict-WAL mixed workload started with 100,000 records and measured
40,000 read/upsert pairs per trial. Median throughput was 7,882 pairs/s for
synchronous Datalog, 39,696 for asynchronous Datalog, and 15,268 for
synchronous KV. SQLite produced 5,041 pairs/s with strict WAL in its
one-million-record run of one million pairs.

<details>
<summary>More SQLite write and mixed-workload results</summary>

These runs inserted one million records each. Rates are records per second.

| Durability | Callers | Batch 1 | Batch 10 | Batch 100 | Batch 1000 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rollback journal, FULL | 1 | 1,814 | 6,233 | 14,171 | 30,722 |
| WAL, FULL | 1 | 8,822 | 17,609 | 22,840 | 32,105 |
| WAL, FULL | 2 | 8,175 | 23,314 | 39,689 | 45,996 |
| WAL, FULL | 4 | 7,557 | 25,003 | 43,305 | 50,735 |
| WAL, NORMAL | 1 | 15,574 | 19,083 | 25,757 | 33,146 |
| WAL, NORMAL | 2 | 22,056 | 32,160 | 39,402 | 60,981 |
| WAL, NORMAL | 4 | 21,997 | 30,671 | 34,425 | 61,764 |

SQLite mixed throughput was 1,515 pairs/s with the default rollback journal
and 6,731 pairs/s with relaxed WAL on the one-million-pair workload.

</details>

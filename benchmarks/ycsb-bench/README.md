# YCSB-style KV and Datalog benchmark

Benchmarks Datalevin's KV and Datalog APIs in embedded and remote modes,
with SQLite and PostgreSQL comparisons. Uses
[YCSB-style](https://github.com/brianfrankcooper/YCSB) A–F workloads.

## Run

From this directory, using the Clojure CLI and the repository's supported JDK:

```sh
# Quick check of all Datalevin workloads and modes.
clojure -M:jvm:bench --api all --mode all --workload all \
  --records 100 --ops 200 --warmup 50 --threads 3

# Run the benchmark with one and eight clients.
clojure -J-Xms4g -J-Xmx4g -M:jvm:bench \
  --system datalevin --api all --mode all --workload all \
  --records 10000 --ops 100000 --warmup 20000 --client-counts 1,8 \
  --seed 17 --durability strict --output /tmp/datalevin-ycsb.edn

clojure -M:jvm:bench --help
```

Select individual cases with `--api kv|datalog`, `--mode embedded|remote`, and
`--workload A|B|C|D|E|F`. Use `--threads N` for a single worker count or
`--repetitions N` for repeated trials. Operation counts are totals across workers.

Each case uses a fresh temporary database, removed afterward. `--keep-db`
retains it. Remote Datalevin runs its server in a separate JVM over loopback TCP.
On macOS, the harness pauses media-analysis processes during the run and resumes
them afterward.

## SQL comparisons

SQLite is paired with embedded Datalevin; PostgreSQL with remote Datalevin.
Use `--system all` to run both members of each pair, or select SQL alone:

```sh
clojure -J-Xms4g -J-Xmx4g -M:jvm:bench \
  --system sqlite --api all --mode embedded --workload all \
  --records 10000 --ops 100000 --warmup 20000 --client-counts 1,8 \
  --seed 17 --durability strict --output /tmp/datalevin-ycsb-sqlite.edn

export YCSB_PG_URL=jdbc:postgresql://127.0.0.1:5432/ycsb
export YCSB_PG_USER=benchmark
# Set YCSB_PG_PASSWORD if needed.
clojure -J-Xms4g -J-Xmx4g -M:jvm:bench \
  --system postgres --api all --mode remote --workload all \
  --records 10000 --ops 100000 --warmup 20000 --client-counts 1,8 \
  --seed 17 --durability strict --output /tmp/datalevin-ycsb-postgres.edn
```

PostgreSQL must already be running, and the role must be able to create schemas.
The harness creates and removes a separate schema for each case.

## Workloads

| Workload | Operation mix | Key distribution |
|---|---|---|
| A | 50% read, 50% update | Zipfian |
| B | 95% read, 5% update | Zipfian |
| C | 100% read | Zipfian |
| D | 95% read, 5% insert | Latest |
| E | 95% scan, 5% insert | Zipfian |
| F | 50% read, 50% read-modify-write | Zipfian |

Records have ten 100-byte fields by default. Reads return all fields; updates
replace one field. E scans return 1–100 records in key order. F performs a read
followed by a separate update, counted together as one operation. All stores
index the application key and leave payload fields unindexed.

## Results

KV and Datalog throughput in thousands of operations per second with strict
durability and 10,000 initial records. Datalevin 1.2.12 used 15,000 measured
operations per trial and an in-process server for loopback TCP. The
eight-client embedded KV results used 60,000 measured operations per trial.
The SQLite and PostgreSQL runs used 100,000 measured operations per trial.

### 1 client

| Workload | API | Datalevin embedded | SQLite | Datalevin loopback TCP | PostgreSQL |
| --- | --- | ---: | ---: | ---: | ---: |
| A | KV | 23.9 | 24.4 | 10.4 | 15.6 |
| A | Datalog | 26.9 | 24.6 | 11.8 | 15.5 |
| B | KV | 199.3 | 88.4 | 28.1 | 28.6 |
| B | Datalog | 126.1 | 93.9 | 27.3 | 28.8 |
| C | KV | 666.8 | 120.3 | 26.4 | 32.7 |
| C | Datalog | 229.2 | 120.3 | 24.8 | 32.2 |
| D | KV | 176.6 | 79.6 | 28.6 | 26.9 |
| D | Datalog | 120.3 | 71.8 | 26.5 | 27.1 |
| E | KV | 23.2 | 4.9 | 8.3 | 6.7 |
| E | Datalog | 8.8 | 5.0 | 5.6 | 6.9 |
| F | KV | 30.9 | 22.5 | 9.5 | 11.6 |
| F | Datalog | 28.3 | 21.5 | 10.7 | 12.4 |

### 8 clients

| Workload | API | Datalevin embedded | SQLite | Datalevin loopback TCP | PostgreSQL |
| --- | --- | ---: | ---: | ---: | ---: |
| A | KV | 80.5 | 27.8 | 48.4 | 71.7 |
| A | Datalog | 103.2 | 24.2 | 40.4 | 71.6 |
| B | KV | 613.2 | 156.5 | 107.1 | 132.0 |
| B | Datalog | 523.5 | 138.8 | 107.2 | 134.5 |
| C | KV | 3,110.6 | 595.4 | 119.7 | 145.2 |
| C | Datalog | 798.1 | 577.6 | 117.8 | 140.3 |
| D | KV | 575.3 | 125.7 | 104.6 | 125.0 |
| D | Datalog | 438.8 | 120.2 | 99.6 | 124.6 |
| E | KV | 122.3 | 20.9 | 40.0 | 27.0 |
| E | Datalog | 42.4 | 20.6 | 30.7 | 26.8 |
| F | KV | 85.8 | 24.1 | 47.3 | 59.2 |
| F | Datalog | 108.2 | 16.5 | 40.7 | 59.4 |

The eight-client embedded KV p99 latencies in µs were 344.7 (A), 260.4 (B),
4.3 (C), 256.3 (D), 367.2 (E), and 319.7 (F).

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

Datalevin 1.2.12 ran these embedded KV workloads with eight clients, strict WAL,
and 10,000 initial records. The table reports medians across three trials of
60,000 operations each, after 15,000 warmup operations per trial.

| Workload | Ops/s | p99 (µs) |
| --- | ---: | ---: |
| A | 80,477 | 344.7 |
| B | 613,164 | 260.4 |
| C | 3,110,581 | 4.3 |
| D | 575,252 | 256.3 |
| E | 122,337 | 367.2 |
| F | 85,791 | 319.7 |

# Benchmarks

Measurements used a 12-core Apple M3 Pro with 36 GB of memory. See each
benchmark for the versions tested and results from earlier runs.

Run each benchmark's Clojure CLI commands from its own directory. Datalevin
aliases load [shared JVM options](datalevin.jvmopts) through Java's
`@../datalevin.jvmopts` argument file. These match the root `:dev` alias
for module access, native access, and direct linking. Each benchmark sets
its own heap options.

The current benchmark suite includes:

* [Write](write-bench) compares Datalevin's Datalog and SQLite write paths in
  pure, concurrent, and mixed read/write workloads. Durability-matched Datalog
  comparisons pair strict Datalevin WAL with SQLite WAL `FULL`; relaxed modes
  are reported separately. It also studies Datalevin's KV writes in various
  settings.
* [Join Order Benchmark](JOB-bench) compares Datalevin, PostgreSQL, and SQLite
  on 113 IMDb queries with complex multiway joins. Datalevin 1.2.13 completed
  the full workload in **13.68 seconds** after one warmup pass.
* [STATS-CEB](stats-ceb) compares Datalevin and PostgreSQL on 146 join-count
  queries over the `stats_simplified` dataset. The correctness check verifies
  every count against the published answers.
* [TPC-C-derived](tpcc-bench) compares Datalevin with SQLite in embedded
  mode and PostgreSQL in client/server mode. All three run the same mix of
  five transaction types with hot-row contention and synchronous WAL commits.
* [TPC-H](tpch-bench) compares Datalevin, PostgreSQL, and SQLite on 22
  analytical queries over the same generated data, with a SQLite correctness
  check and a complete warmup pass followed by a measurement pass.
* [DSB](tpcds-bench) compares Datalevin, PostgreSQL, and SQLite on 15 join
  queries from Microsoft's TPC-DS-derived workload with skewed and correlated
  data. All three engines use the same generated query parameters.
* [LDBC-SNB Benchmark](LDBC-SNB-bench) compares Datalevin and Neo4j on an
  industry-standard graph workload containing interactive short reads and
  complex graph queries over a synthetic social-network data set.
* [LDBC SNB BI](LDBC-SNB-bench#ldbc-snb-bi-sf1) runs 75 analytical query
  bindings at SF1 and checks the answers against the reference SQL.
* [WatDiv](rdf-bench#watdiv) compares Datalog with Apache Jena TDB2 on
  star, linear, snowflake and complex RDF query templates.
* [WDBench](rdf-bench#wdbench) checks Wikidata queries against Jena.
  The [preloaded snapshot](rdf-bench#preloaded-wikidata-snapshot) runs
  20 patterns on 1.25 billion triples. The default fixture is synthetic.
* [Pokec](Pokec-bench) compares Datalevin and Cozo on social graph reads
  and exercises Datalevin rules for friends of friends, aggregation and
  PageRank.
* [Temporel](temporel-bench) compares Datalevin, DuckDB and compiled
  Soufflé on sliding windows and repeated Hadamard products. It also
  compares Datalevin and DuckDB on recursive K-means.
* [OpenRuleBench](openrulebench) compares Datalevin with six alternative
  rule/SQL engines on portable transitive closure, same generation, and Join1
  tasks, important for recursive rule resolutions.
* [iDOC](idoc-bench) compares Datalevin, PostgreSQL, SQLite, and MongoDB on
  YCSB-style A/C/F workloads plus document-query mixes covering nested paths,
  ranges, wildcards, and arrays.
* [YCSB-style](ycsb-bench) runs A–F workloads against Datalevin KV and Datalog
  in embedded and local-server modes, with seeded records, concurrent clients,
  per-operation latency, throughput, and record validation. Datalog comparisons
  pair embedded mode with SQLite and remote mode with PostgreSQL.
* [Wikipedia Full-text Search](search-bench) compares Lucene and Datalevin on
  full-text search performance using a Wikipedia data set and realistic Web
  queries.
* [Math Genealogy](math-bench)  compares Datascript, Datomic and Datalevin on
  Datalog rule processing using a realistic Math Genealogy data set.
* [Datahike](datahike-bench) compares Datalevin and Datahike on 33 in-memory
  Datalog reads. It checks complete answers for queries, reference joins,
  aggregates, and recursive rules before timing each case.
* [Datascript](datascript-bench) is the benchmark inherited from Datascript,
  that compares Datascript, Datomic and Datalevin on Datalog transaction and
  queries, as well as rule processing using a synthetic data set.

See each benchmark for setup, commands, methodology, and results. Run on an
otherwise idle machine with consistent inputs and settings.

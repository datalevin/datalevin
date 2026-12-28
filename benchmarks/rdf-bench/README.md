# WatDiv and WDBench

WatDiv varies query shape and selectivity. WDBench uses patterns from
difficult Wikidata queries. Both suites check complete answers, including
repeated rows, against Apache Jena. Imported graphs use Jena TDB2. The
WDBench server comparison also checks Virtuoso Open Source.

Use JDK 21, Clojure CLI, Python 3.10+, curl and a sort utility with `-T`.
From the repository root run `clojure -T:build compile-java`, then
`cd benchmarks/rdf-bench`.
Preparation downloads pinned inputs into `.cache/` and checks SHA-256.
Use a separate directory for each prepared workload.

## WatDiv

The default graph keeps all triples for subjects numbered 0 through 999
of each type in the [WatDiv 10M data][wat]. Run the development templates
and print the largest latency gaps first.

```sh
python3 prepare.py watdiv /tmp/dtlv-wat
clojure -M:bench /tmp/dtlv-wat /tmp/wat.json 5
python3 report.py /tmp/dtlv-wat /tmp/wat.json
python3 report.py /tmp/dtlv-wat /tmp/wat.json --fresh --ratio
python3 report.py /tmp/dtlv-wat /tmp/wat.json --sequence
```

For the complete 10M graph use `--profile full` with a new directory.
The suite reads the 20 basic templates from WatDiv 0.6. Each parameterized
template uses the least and most frequent observed bindings in A, B, A
order, with lexical tie breaking. Degree counts the triples matching the
parameter's predicate and position. These are Datalevin's binding choices.

The default `study` and `full` profiles also use a temporary Jena store
to find bindings with at least one complete match. When those extremes
differ from the original pair, the manifest adds a `/match/a`, `/match/b`,
`/match/a2` sequence. A single new viable binding runs once as `/match`.
The runner checks the nonempty answers. Preparation reports templates
with no matches or only one matching degree. Equal degrees do not test
selectivity changes. The bounded development study has 51 cases.
Use `--profile release` to reproduce the original 34 cases.

## WDBench

### Preloaded Wikidata snapshot

Use `--profile snapshot` to query all **1,253,567,798 distinct triples**
from the [WDBench direct-property archive][archive]. This profile runs
20 fixed development queries with saved Jena ARQ answers. It measures
embedded queries only. The selection does not represent the entire suite.

From `benchmarks/rdf-bench`, prepare once in an empty directory. Repeat
the remaining commands to rerun the benchmark and collect a separate trace.

```sh
WD=.cache/wd-snapshot
python3 prepare.py wdbench "$WD" --profile snapshot
clojure -M:bench "$WD" "$WD/results.json" 3
python3 report.py "$WD" "$WD/results.json"
clojure -M:bench "$WD" "$WD/trace.json" trace
```

The preloaded bundle defaults to `.cache/wdbench/`. Use `--data DIR` for
another location. It must contain the following files.

* `truthy_direct_properties.nt.bz2` is the original Figshare archive.
* `store/data.mdb` and `store/VERSION` are the closed, bulk-loaded
  Datalevin database. Q numbers identify items and P31 maps to `:rdf/p31`.
  The native import bypassed ordinary transactions. Use it only for reads.
* `term-ids.tsv` maps the other IDs in the answers to serialized RDF terms.
* `results/*-arq.json` holds one array of answer rows per pattern, named
  by upstream ID, for example `results/single-37-arq.json`.

Preparation checks the archive and reference answers against pinned SHA-256
digests and copies the store without its locks. Allow 52 GiB for the copy
on filesystems without copy-on-write cloning. The runner checks both index
sizes before executing queries. If you have only the archive, use the
[N-Triples import](#importing-n-triples) below.

The reference graph contains candidate triples extracted in two passes over
the archive, including the intermediate bindings for `multiple/658` and
all matching predicates for variable-predicate queries. Every warmup,
timed round and trace checks complete decoded rows against ARQ. Since ARQ
ran on a subset, the CSV compares Datalevin with a shared plan cache
(`datalevin_ms`) to a fresh plan cache (`fresh_ms`). A ratio below one
favors reuse. Omit `--fresh` and `--sequence` for this profile.

### Synthetic fixture and Virtuoso

The default command builds a **synthetic correctness fixture** for 90
development patterns. It creates one to four witness assignments per
pattern and includes queries with variable predicates. This small graph
is useful for checking adapters and detecting regressions. Its cardinalities
do not represent Wikidata.

```sh
python3 prepare.py wdbench /tmp/dtlv-wd
clojure -M:bench /tmp/dtlv-wd /tmp/wd.json 5
python3 report.py /tmp/dtlv-wd /tmp/wd.json
```

To compare with Virtuoso, start an isolated local server and allow its
bulk loader to read the prepared directory. In its SQL console, load
the file into an empty graph. Use the absolute path visible to the server.

```sql
ld_dir ('/tmp/dtlv-wd', 'graph.nt', 'urn:wdbench');
rdf_loader_run ();
checkpoint;
select ll_file, ll_state, ll_error from DB.DBA.load_list;
```

Confirm a completed load with no errors. Pass the local SPARQL URL as the
last argument. This starts a temporary Datalevin server on loopback and
compares both client/server paths, including transfer and decoding.

```sh
clojure -M:bench /tmp/dtlv-wd /tmp/servers.json 5 http://127.0.0.1:8890/sparql
python3 report.py /tmp/dtlv-wd /tmp/servers.json
```

### Importing N-Triples

For a new comparison against Jena TDB2, supply an N-Triples file or
a bzip2-compressed `.nt.bz2` archive. The suite uses unlimited
`SELECT *` over the original basic graph patterns. It preserves the
upstream single and multiple IDs. Optional patterns and paths are excluded.

```sh
python3 prepare.py wdbench /tmp/dtlv-wiki --profile full --data /data/wd.nt
clojure -M:bench /tmp/dtlv-wiki /tmp/wiki.json 3
```

For this import, preparation parses the source, normalizes language tags and
uses an external sort to remove duplicate triples across the entire file.
Keep the source in a separate directory. Allow space for the sorted graph
and temporary runs. **Load the prepared `graph.nt` into Virtuoso** using
the SQL above with the corresponding path. All engines must see that file.
The manifest records both source and prepared graph digests.

The `rdf-terms-v1` encoding gives each blank node a stable IRI under
`urn:datalevin:rdf:blank:` and rejects input IRIs in that namespace.
For typed literals other than strings and language-tagged text it prepends
`urn:datalevin:rdf:type:` to the datatype IRI. This keeps lexical forms
such as `+1.65` and `1.65` distinct through numeric storage in the peers.
The supported patterns use term equality with IRI constants. This encoding
is unsuitable for numeric filters, datatype tests or blank-node tests.

A supplied file may also be a smaller snapshot. Record its provenance and
report the subset explicitly. The full profile selects all patterns in
the chosen split. Size the JVM heap for the term dictionary, distinct
answers and both stores' working sets. The default is 8 GiB. Override
with `clojure -J-Xmx32g -M:bench ...` as needed. Large Wikidata snapshots
may require substantially more memory. Allow disk for TDB2 and Datalevin.

## Development results

On the preloaded Wikidata snapshot, all 20 queries matched the 23,433
reference rows. In two runs on an Apple M3 Pro with JDK 21, an 8 GiB heap
and `-J-XX:ActiveProcessorCount=4`, the sums of per-query medians were
195 and 137 ms with a shared plan cache, and 212 and 141 ms with fresh
plans. Each run used one warmup and three measured rounds per mode.
Run-to-run variation exceeded the difference between cache modes.

On an Apple M3 Pro with JDK 21, all 34 original WatDiv executions on the bounded
graph and all 90 WDBench fixture cases matched Jena. The WDBench answers
also matched Virtuoso. Times sum the per-case median of five rounds.

| Fixture | Datalevin | Peer | Datalevin wins | Median latency ratio |
| --- | ---: | ---: | ---: | ---: |
| WatDiv, plan reuse | 45.12 ms | Jena 99.37 ms | 1/34 | 2.12× |
| WatDiv, fresh plans | 111.82 ms | Jena 99.37 ms | 1/34 | 3.47× |
| Synthetic WDBench | 305.77 ms | Virtuoso 3,775.46 ms | 24/90 | 1.30× |

C3 accounts for most of Jena's time. One 130,240-row answer accounts
for most of the Virtuoso time. The server comparison includes transport
and result decoding. See the [individual timings and setup][results]
before interpreting the totals.

On the complete WatDiv 10M graph, all 34 development executions agreed
over three measured rounds. The C3 query returned 434,169 rows and took
574 ms with plan reuse against 7,822 ms in Jena. Jena was faster on the
other 33 executions, which took 228 ms in Datalevin and 59 ms in Jena
combined. The median per-case latency ratio was 3.08×. The [full
results][results] include fresh-plan times. These historical comparisons
warmed each binding independently and predate the added nonempty cases.

## Reading the results

The runners use one reference per RDF predicate and assign positive IDs to
RDF terms. Datalog returns every variable before projection. SPARQL projection
can map several full bindings to the same row.

Each case gets a Jena reference answer. Each engine runs one warmup pass
and then the requested number of measured rounds. Engine order alternates
each round. Every pass runs the entire binding sequence in order.
Timing includes result consumption and decoding.
Graph loading, frequency comparison and diagnostic tracing are separate.
Result caching is disabled. Each engine has a 120-second query timeout.
A failure invalidates the comparison.

The default report uses a shared plan cache across warmup and measurement.
`--fresh` starts each call with an empty plan cache. For parameterized
WatDiv cases, `--sequence` starts each pass with an empty cache and shares
it only across that sequence. A new B binding can miss even when A hit.
Check actual reuse in the trace before drawing conclusions about plans
shared between different bindings.

The CSV reports per-case medians. A ratio of 2 means Datalevin took twice
as long. The last column is Datalevin time minus peer time in milliseconds.
Use `--ratio` to sort by relative slowdown. Check the number of wins as
well as the sum of medians since one large result can dominate the sum.

## Reproducing the query sets

The manifest records input digests, upstream IDs, split assignments,
patterns and parameters. The default split is `dev`. Keep calibration and
reserved cases separate under the [evaluation protocol][study]. Use
`--profile full --split calibration` or `--profile full --split reserved`
only at the corresponding study stage. The WDBench split groups patterns
by variable positions and repetition, ignoring names and constants.

| Suite | Development | Calibration | Reserved |
| --- | ---: | ---: | ---: |
| WatDiv templates | 12 | 4 | 4 |
| WDBench basic graph patterns | 474 | 98 | 389 |

A separate embedded run collects planning and execution times, peak
intermediate rows and DEO evidence counters where available. It verifies
the answers again. Parameterized cases also get a `sequence` replay with
plan cache hits, misses and skips plus planning and execution times in
milliseconds. Evidence collection has its own isolated plan cache.
These instrumented times are for diagnosis.

```sh
clojure -M:bench /tmp/dtlv-wat /tmp/wat-trace.json trace
clojure -M:bench /tmp/dtlv-wd /tmp/wd-trace.json trace
```

Run the offline tests with `python3 -B -m unittest test_prepare` and
`clojure -M:test`. To compare a checkout with an earlier release, run
these commands from the repository root.

```sh
python3 script/release-perf.py 1.2.13 watdiv
python3 script/release-perf.py 1.2.13 wdbench
```

The release check uses the pinned development fixtures and sums the
medians of five fresh-plan executions. WDBench `single/213` and
`multiple/209` require self-loops. Version 1.2.13 returns extra rows on
both. These cases still require correct checkout answers and contribute
no timing to that version comparison.

WatDiv credit goes to G. Aluç, O. Hartig, M. T. Özsu and K. Daudjee,
[Diversified Stress Testing of RDF Data Management Systems][paper], 2014.
WDBench uses the [MillenniumDB query corpus][wd].

[wat]: https://dsg-uwaterloo.github.io/watdiv/
[paper]: https://doi.org/10.1007/978-3-319-11964-9_13
[wd]: https://github.com/MillenniumDB/WDBench
[archive]: https://figshare.com/ndownloader/files/34816081
[study]: ../../doc/conference-submissions/optimizer-research.md
[results]: ../../doc/measurements/rdf-2026-12-26/README.md

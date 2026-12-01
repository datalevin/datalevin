# Calibration of the single-column histogram baseline

The [benchmark](../../../benchmarks/histogram-baseline/README.md) compares the Datalevin histogram estimator with PostgreSQL 18.6 on identical logical rows. PostgreSQL estimated each prefix as a separate SELECT before returning its actual cardinality. Its physical join order can differ. The comparison uses the root row estimate for each prefix, avoiding ambiguity about per-loop estimates in nested plans. Datalevin uses the chosen native plan's estimated output for joined prefixes. Isolated filter controls use the catalog formula directly.

## Paired traversal

A and B each contain 8,192 rows. Of the 8,192 B keys, 256 have 256 children each and the others have one. The two datasets share all single-column distributions. Only the assignment of B rows to A rows changes. Group 1 reaches the hot keys in the original layout and the cold keys in the swapped layout. Group 2 does the reverse. The terminal predicate retains every 64th child per key starting with its first child.

| Prefix or control | Datalevin histogram | PostgreSQL | Actual rows |
|---|---:|---:|---:|
| Uniform integer range | 1,000 | 1,000 | 1,000 |
| A filtered by either binding | 256 | 256 | 256 |
| A joined to B | 256 | 256 | 256 |
| A–B–C, hot / cold binding | 2,296 / 2,296 | 2,296 / 2,296 | 65,536 / 256 |
| After terminal filter, hot / cold | 280 / 280 | 280–282 / 280–282 | 1,024 / 256 |
| Equality on one hot key, target 100 | 256 | 282–299 | 256 |
| Self-join on child FK, target 100 | 6,836,810 | 8,128,872–8,178,912 | 16,785,152 |
| Same self-join, target 1,000 | 16,785,152 | 16,785,152 | 16,785,152 |

At the A–B–C prefix the marginal model predicts 256 × (73,472 / 8,192) = 2,296 rows. The same estimate understates the hot binding by 28.5× and overstates the cold one by 9.0×. Increasing the precision of single-column frequencies cannot reveal the reassignment between A and B.

The self-join isolates a different failure. At target 100 the full-scan collector knows the true 8,192 distinct keys but retains only 100 of 256 hot keys. PostgreSQL's sampled ANALYZE estimated 3,761 distinct keys and retained 100 MCVs. The hot-key control deliberately selects the lowest-ID tied heavy hitter, which Datalevin retains by construction. PostgreSQL also retained it in both recorded samples. At target 1,000 both captured all heavy hitters and the remaining keys each occurred once. The high-target Datalevin check evaluates the same join formula on the larger synopsis. PostgreSQL reruns ANALYZE and EXPLAIN. Sampling can change PostgreSQL's numbers across runs. [All prefixes](paired-postgres.csv) and [PostgreSQL catalog observations](postgres-stats.txt)

For each layout PostgreSQL counts through the indexed B foreign key and the indexed C foreign key agreed with Datalevin's counted index on the integer range and on all 8,192 individual B fanouts. This verifies the semantics of the two operations on conventional secondary indexes. The experiment does not measure the latency of PostgreSQL's counts.

The five Datalevin configurations each ran ten seeds (396 through 405) per binding and layout with fresh plan caches. All 200 measured queries returned the exact expected set of triples. All began at A. The median separately measured planning times for histogram-only and production were respectively 1.18 and 2.43 ms on the original layout, 0.85 and 2.04 ms on the swapped layout. Each median pools the two bindings. These repeated seeds measure planning variability on this fixture. Estimating workload catastrophe rates requires independent plan replay and aggregation by family and binding. [Original trials](original-trials.edn) and [swapped trials](swapped-trials.edn)

Replaying the existing fixed-order paired benchmark at seed 396 gives the consequence of that choice. On the research branch, median A-first and C-first times were 20.90 and 4.22 ms on hot bindings, and 0.94 and 4.26 ms on cold bindings. On the original optimizer checkout the corresponding measurements were 20.86 and 4.56 ms, and 1.08 and 4.89 ms. Each median pools 16 executions across the two layouts after three warm-up rounds. These are fixed-operator count executions, timed separately from planning and tuple-set validation. On this fixture the two orders trade places, while each tested planner configuration still chooses A-first.

## JOB company-to-credit prefix

The IMDb fixture has 234,997 companies, 211,073 nonmissing countries, and 2,609,129 movie-company credits. Missing countries are absent datoms in Datalevin and SQL NULL in PostgreSQL. Both run the country equality and its FK join on the same rows. The baseline has exact counts for retained countries but assumes a selected company's average credit fanout equals the population average.

| Country | Histogram base | PG base | True base | Histogram join | PG join | True join |
|---|---:|---:|---:|---:|---:|---:|
| Germany | 9,775 | 9,721 | 9,775 | 108,531 | 107,930 | 148,132 |
| Netherlands | 2,340 | 2,279 | 2,340 | 25,981 | 25,303 | 56,410 |
| San Marino | 8.31 | 23 | 1 | 100 | 255 | 2 |
| United States | 84,843 | 84,763 | 84,843 | 941,997 | 941,108 | 1,153,798 |

For the Netherlands the histogram gets the base exactly and still understates the join by 2.17×. San Marino illustrates the material discrepancy on rare residual values. The full-scan synopsis assigns 8.31 companies. The native planner rounds up to nine before estimating the join. PostgreSQL estimates 23 companies. Both substantially overstate the two matching credits. These are four bindings of one real join prefix. [JOB results](job-postgres.csv)

## Collection and refresh

Elapsed wall time on one local run. Refresh is a second full collection on the same open, quiescent database, checked for catalog equality. Size is serialized EDN bytes. Peak temporary memory, production write traffic, and staleness between refreshes require separate measurements.

| Source | Datoms scanned | Initial collection | Repeat collection | Catalog bytes |
|---|---:|---:|---:|---:|
| Paired original | 163,328 | 129 ms | 21 ms | 9,793 |
| Paired swapped | 163,328 | 65 ms | 17 ms | 9,793 |
| JOB, three columns | 3,055,199 | 2,104 ms | 942 ms | 21,286 |

[Original collection](original-collection.edn), [swapped collection](swapped-collection.edn), and [JOB collection](job-collection.edn)

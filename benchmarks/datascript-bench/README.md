# Datascript Benchmark

This directory contains the original benchmarks from
[Datascript](https://github.com/tonsky/datascript), with code for Datalevin
added, and related software updated to the latest versions.

The data consists of 20K entities of random person information, each entity has
5 attributes, totaling 100K datoms. The benchmarks load and query the data in a
in-memory setting.

## Run benchmarks

To run the benchmarks, you need to have both [leiningen](https://leiningen.org/) and [Clojure CLI](https://clojure.org/guides/deps_and_cli) installed on your system already. Then run these commands in the project root directory.

```
lein javac
cd bench
./bench.clj
```

For more comparisons with other alternatives, you may also consult [this fork](https://github.com/joinr/datalevinbench).

## Results

Median latency in milliseconds on the in-memory 20,000-person workload.

| Task | Datalevin 1.2.12 | Datascript 1.7.4 | Datomic 1.0.7277 |
| --- | ---: | ---: | ---: |
| `add-1` | 1,273.6 | 500.4 | 1,187.2 |
| `add-5` | 348.2 | 479.9 | 388.5 |
| `add-all` | 188.7 | 469.1 | 168.2 |
| `init` | 49.5 | 13.1 | N/A |
| `retract-5` | 237.4 | 230.4 | 698.1 |
| `q1` | 0.10 | 0.25 | 1.0 |
| `q2` | 0.86 | 1.1 | 2.0 |
| `q2-switch` | 0.85 | 2.2 | 9.6 |
| `q3` | 1.1 | 1.7 | 2.7 |
| `q4` | 1.3 | 2.5 | 3.7 |
| `qpred1` | 0.48 | 3.7 | 5.4 |
| `qpred2` | 0.48 | 6.1 | 6.6 |

## Workloads

The examples use Datalevin syntax.

### Write

Several write conditions are tested.

#### Init

This task loads the pre-prepared 100K `datoms `directly into the databases,
without going through the transaction process. Datomic does not have this
option.

```Clojure
      (d/init-db datoms nil schema {:wal? false
                                    :kv-opts {:inmemory? true :wal? false}})
```

#### Add-1

This transacts one datom at a time.

```Clojure
    (reduce
      (fn [db p]
        (-> db
            (d/db-with [[:db/add (:db/id p) :name      (:name p)]])
            (d/db-with [[:db/add (:db/id p) :last-name (:last-name p)]])
            (d/db-with [[:db/add (:db/id p) :sex       (:sex p)]])
            (d/db-with [[:db/add (:db/id p) :age       (:age p)]])
            (d/db-with [[:db/add (:db/id p) :salary    (:salary p)]])))
      (d/empty-db nil schema {:wal? false
                              :kv-opts {:inmemory? true :wal? false}})
      core/people20k)
```

#### Add-5

This transacts one entity (5 datoms) at a time.

```Clojure
          (reduce (fn [db p] (d/db-with db [p]))
            (d/empty-db nil schema {:wal? false
                                    :kv-opts {:inmemory? true :wal? false}})
            core/people20k)
```

#### Add-all

This transacts all 100K datoms in one go.

```Clojure
    (d/db-with
      (d/empty-db nil schema {:wal? false
                              :kv-opts {:inmemory? true :wal? false}})
      core/people20k)
```

#### Retract-5

This retracts one entity at a time.

```Clojure
(reduce (fn [db eid] (d/db-with db [[:db.fn/retractEntity eid]])) db eids)
```

### Read

This benchmark only involves a few simple Datalog queries.

In order to have a fair comparison, all caching is disabled in Datalevin.

#### q1

This is the simplest query: find entity IDs of a bound attribute value,
returning about 4K IDs.

```Clojure
(d/q '[:find ?e
       :where [?e :name "Ivan"]]
      db100k)
```

#### q2

This adds an unbound attribute to the results.

```Clojure
    (d/q '[:find ?e ?a
           :where [?e :name "Ivan"]
                  [?e :age ?a]]
      db100k)
```

#### q2-switch

This is the same query as q2, just switched the order of the two where clauses.

```Clojure
    (d/q '[:find ?e ?a
           :where [?e :age ?a]
                  [?e :name "Ivan"]]
      db100k)
```

#### q3

This adds a bound attribute, but its selectivity is low (0.5), so it merely cuts
the number of tuples in half.

```Clojure
    (d/q '[:find ?e ?a
           :where
           [?e :name "Ivan"]
           [?e :age ?a]
           [?e :sex :male]]
         db100k)
```

#### q4

This adds one more unbound attribute.

```Clojure
    (d/q '[:find ?e ?l ?a
           :where
           [?e :name "Ivan"]
           [?e :last-name ?l]
           [?e :age ?a]
           [?e :sex :male]]
         db100k)
```

#### qpred1

This is a query with a predicate that limits the values of an attribute to about
half of the value range, returning about 10K tuples.

```Clojure
    (d/q '[:find ?e ?s
           :where [?e :salary ?s]
                  [(> ?s 50000)]]
      db100k)
```

#### qpred2

This is essentially the same query as qpred1, but the lower limit of `:salary`
is passed in as a parameter.

```Clojure
    (d/q '[:find ?e ?s
           :in   $ ?min_s
           :where [?e :salary ?s]
                  [(> ?s ?min_s)]]
      db100k 50000)
```

The queries in this benchmark are fairly simple. To see Datalevin's
ability to handle complex queries and a much larger data size, see
[JOB Benchmark](../JOB-bench). For Datalevin's durable write performance, see
[write benchmark](../write-bench).

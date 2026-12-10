# Datalevin Search Benchmark

To measure the performance of Datalevin search engine, we stacked it up against
the most prominent full-text search library in the Java world, the venerable
Apache Lucene.

## Test Data

The data source is [Wikipedia database backup
dump](https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles.xml.bz2),
over 20GB XML compressed (downloaded 2023-01-10).

For our purpose, we use
[WikiExtractor](https://github.com/attardi/wikiextractor), a python script, to
extract all articles into a JSON file. Furthermore, we use
[jq](https://stedolan.github.io/jq/) to remove articles containing less than 500
characters (e.g. those only refer to other articles, empty articles, etc.) and
strip away unneeded meta data, just leave the article text and the url as the
identifier.

```console
wget https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles.xml.bz2

wikiextractor -o - --json --no-templates enwiki-latest-pages-articles.xml.bz2 |
jq -s '.[] | select((.text | length) > 500) | {url, text}' > data/wiki.json

```
This may take a few of hours to run, depending on your hardware. It produces a JSON
file containing over 4.1 million articles, totaling 15 GB.

## Test Queries

The test queries are downloaded from [TREC 2009 Million Query
Track](https://trec.nist.gov/data/million.query09.html). These are queries
typed by real users on the Web. We remove unnecessary meta content and leaves
query text only:

```console
wget https://trec.nist.gov/data/million.query/09/09.mq.topics.20001-60000.gz
gzip -d 09.mq.topics.20001-60000.gz
mv 09.mq.topics.20001-60000 data/queries40k.txt
sed -i -e 's/\([0-9]\+\)\:[0-9]\://g' data/queries40k.txt
```
This produces a text file containing 40000 queries, totaling 685KB.

## Test Conditions

The same conditions were applied to both Datalevin and Lucene:

* Both run in the default settings.

* A single thread was used to add all documents during indexing.

* Indices were stored on the same disk as input data.

* Punctuation and stop words were removed; the same stop words list was used in
  both Datalevin and Lucene; stemming was not performed, as per the
  default settings of Lucene `ClassicAnalyzer`.

* Query terms were `OR`ed together, per Lucene default. That is, documents matching
  any of the query terms are potential results.

* Top 10 results were returned for each query, only URLs of the articles were returned.

* Concurrent searches were performed by submitting each search query to a thread pool.

Once the data are prepared, to run the benchmarks, first install
[clojure](https://clojure.org/guides/install_clojure), then run these commands:

```
clj -X:datalevin
clj -X:lucene
```

## Datalevin 1.2.12 results

On a sample corpus of 8,398 Wikipedia articles extracted from enwik8, bulk
indexing took **5.83 s**. Searching used the 40,000 TREC queries above.

| Search pool | Total search time (s) | p99 query latency (ms) |
| --- | ---: | ---: |
| One thread | 3.156 | 0.422 |
| Eight threads | 0.452 | 0.479 |
| Work stealing | 0.385 | 0.694 |

## Remarks

Lucene query parser seems to be rather picky. We had to manually fix some
queries for the test to run. E.g. Lucene crashed with the query "\"ground beef
recipes\'" for the mismatched quotes. The parser did not support concurrent
query. A new parser has to be created for each query, otherwise the program
would crash if there were more than one thread searching. Basically, some engineering
effort is required for it to be suitable for end user facing applications.

The design of Lucene and Datalevin search engine differs significantly, lending
to different use cases.

Datalevin is designed as an operational database. Datalevin search engine stores
search indices by transacting them into a LMDB database, and the documents are
immediately searchable. Since LMDB has a single writer, having
multiple indexing threads does little to improve the data ingestion speed. On
the other hand, Lucene writes to multiple independent index segments and support great
concurrency while indexing. Therefore, some use cases that Lucene family of
search engines excels in, such as log ingestion, are not suitable for Datalevin.

Lucene has perhaps hundreds of man-years behind its development and is extremely
configurable, while Datalevin search engine is embedded in a newly developed
database with *simplicity* as its motto, so it does not offer any bells and
whistles other than the core search features.

Datalevin search engine already performs very well, and it will be nicely
integrated with other Datalevin database features to supports our goal of
simplifying data access.

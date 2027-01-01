# Querying Datalevin with Datalog

Use `d/q` to ask a question about a database. A query is Clojure data.
Its `:where` clauses describe which facts must match, `:find` selects the
values to return, and `:in` names the inputs. You can run the examples in
order in a Clojure REPL.

- [Run a query](#run-a-query)
- [Pass inputs and choose a result shape](#inputs-and-result-shapes)
- [Filter rows](#filtering-rows) and [match strings](#string-pattern-predicates)
- [Handle missing values](#missing-and-optional-attributes)
- [Read unindexed attributes](#attributes-without-an-ave-index)
- [Sort and page results](#ordering-and-pagination)
- [Count and aggregate](#grouping-and-aggregation)
- [Combine queries](#nested-queries-and-derived-relations)
- [Repeat a query](#repeating-a-query)
- [Inspect a slow query](#reading-a-query-plan)
- [Set a deadline](#setting-a-deadline)
- [Call a registered function](#runtime-udfs-in-queries)

## Run a query

Suppose you want the order numbers and totals for one customer. Start with
two customers and three orders in an in-memory database. The negative IDs
let each order refer to a customer in the same transaction.

```clojure
(require '[datalevin.core :as d])

(def conn
  (d/create-conn nil
    {:customer/name  {:db/valueType :db.type/string}
     :order/customer {:db/valueType :db.type/ref}
     :order/number   {:db/valueType :db.type/long
                      :db/unique :db.unique/identity}
     :order/total    {:db/valueType :db.type/long}
     :order/note     {:db/valueType :db.type/string :db/noindex true}}))

(d/transact! conn
  [{:db/id -1 :customer/name "Ava"}
   {:db/id -2 :customer/name "Ben"}
   {:order/number 101 :order/customer -1 :order/total 30}
   {:order/number 102 :order/customer -1 :order/total 30
    :order/note "Gift wrap"}
   {:order/number 103 :order/customer -2 :order/total 50}])

(def orders-by-customer
  '[:find ?number ?total
    :in $ ?name
    :where [?customer :customer/name ?name]
           [?order :order/customer ?customer]
           [?order :order/number ?number]
           [?order :order/total ?total]])

(d/q orders-by-customer @conn "Ava")
;; => #{[101 30] [102 30]}
```

Read a pattern like `[?order :order/total ?total]` as “this order has this
total.” Each fact has an entity, an attribute and a value. A symbol starting
with `?` binds a value. Repeating a variable joins the patterns. Here,
`?customer` connects each order to its customer, and `?order` ensures that
the number and total come from the same order. Use `_` for a position whose
value you do not need.

The quote keeps Clojure from evaluating the query. Pass the database value
`@conn` and the customer name in the order shown in `:in`. When you omit
`:in`, the default input is a single database named `$`. For an existing
database, use your own connection and skip the setup above.

When you query one database, all data patterns in a single `d/q` call read
the same snapshot. If another client changes an order's customer and total
in one transaction, the query sees either both old values or both new ones.
A single `d/pull` or `d/pull-many` also keeps one snapshot across lookup
references, nested entities and all requested IDs. Separate calls can see
different commits. Use a [read transaction](transact.md#read-transactions)
to share a snapshot across calls.

## Inputs and result shapes

To look up several orders in one call, use a collection binding. Each value
in the input collection can match `?number`.

```clojure
(d/q '[:find ?number ?total
       :keys number total
       :in $ [?number ...]
       :where [?order :order/number ?number]
              [?order :order/total ?total]
       :order-by ?number]
     @conn [103 101])
;; => ({:number 101 :total 30} {:number 103 :total 50})
```

A scalar input such as `?name` takes one value. A tuple binding such as
`[?low ?high]` takes one pair. A relation binding such as
`[[?number ?discount]]` takes a collection of pairs and preserves the
association between the two columns. Use `%` to pass [rules](rules.md).

Choose the `:find` form that matches how you will use the answer.

| Form | Result |
| --- | --- |
| `:find ?number ?total` | A relation of rows, distinct by default |
| `:find [?number ...]` | A collection of numbers |
| `:find [?number ?total]` | One tuple, or `nil` if there is no match |
| `:find ?total .` | One value, or `nil` if there is no match |

Use the single-result forms when the query identifies one answer. To pick
the largest of several totals, use `(max ?total)`. To return the order that
has the largest total, [sort the rows](#ordering-and-pagination) and take one.

For a relation, `:keys`, `:strs` and `:syms` name the columns with keywords,
strings and symbols respectively. To return an entity as a map, use `pull`.

```clojure
(d/q '[:find (pull ?order [:order/number :order/note]) .
       :in $ ?number
       :where [?order :order/number ?number]]
     @conn 102)
;; => {:order/number 102 :order/note "Gift wrap"}
```

## Filtering rows

Put a predicate in a clause of its own. The query keeps rows for which
the predicate returns a truthy value. For example, to find orders of at
least 40, bind the total and compare it with a scalar input.

```clojure
(d/q '[:find ?number ?total
       :in $ ?minimum
       :where [?order :order/number ?number]
              [?order :order/total ?total]
              [(>= ?total ?minimum)]]
     @conn 40)
;; => #{[103 50]}
```

All clauses in `:where` must match. Use `or` for alternatives, such as
`(or [?order :order/number 101] [?order :order/number 103])`. Each branch
of `or` must bind the same set of variables. Use `or-join` to specify
which variables the branches share with the surrounding query.

### String pattern predicates

Use `like` to match a whole string and `not-like` to exclude matches.
Matching is case-sensitive and compares Unicode code points without
normalization. Both wildcards match newlines.

```clojure
(d/q '[:find [?name ...]
       :in $ ?pattern
       :where [_ :customer/name ?name]
              [(like ?name ?pattern)]]
     @conn "A%")
;; => ["Ava"]
```

| Pattern | Matches |
| --- | --- |
| `"A%"` | `A` followed by zero or more characters |
| `"%va"` | Any string ending in `va` |
| `"_猫"` | Exactly one character, including an emoji, followed by `猫` |
| `"50!%"` | The literal string `50%` |
| `""` | Only the empty string |

The default escape character is `!`. To change it, use a clause such as
`[(like ?label "50|%" {:escape \|})]`. An escape can precede `%`, `_` or
itself. Other escaped characters cause an error. Datalevin ignores a
trailing escape character.

For word search and ranked matches, see [full-text search](search.md).

## Missing and optional attributes

A pattern requires a matching fact. Adding `[?order :order/note ?note]`
would leave only order 102. For an optional, single-valued attribute, use
`get-else` with a non-nil default. The second position in a function clause
binds the return value.

```clojure
(d/q '[:find ?number ?note
       :where [?order :order/number ?number]
              [(get-else $ ?order :order/note "None") ?note]
       :order-by ?number]
     @conn)
;; => ([101 "None"] [102 "Gift wrap"] [103 "None"])
```

To find only orders without a note, use `[(missing? $ ?order :order/note)]`
after binding `?order`. A cardinality-many attribute produces one match
per value. Joining two such attributes on one entity produces all pairs of
their values. Include both variables in `:find` to see the pairs.

## Attributes without an AVE index

The attribute–value–entity (AVE) index lets Datalevin find entities by an
attribute's value. The entity–attribute–value (EAV) index lets it read the
facts of a known entity. Setting `:db/noindex true` omits the attribute
from AVE. The values remain available through EAV, `entity` and `pull`.

The example schema omits notes from AVE. This query works because the order
number identifies the entity first.

```clojure
(d/q '[:find ?note .
       :in $ ?number
       :where [?order :order/number ?number]
              [?order :order/note ?note]]
     @conn 102)
;; => "Gift wrap"
```

A constant entity ID, an input or another pattern can supply the entity.
This also works with `prepare-q`. A query with only the pattern
`[?order :order/note "Gift wrap"]` has no way to find the entity and
raises an error.

If you need to find orders by note, run `(d/index-attr conn :order/note)`.
It scans existing values, adds them to AVE and removes `:db/noindex`
atomically. The operation holds the database write transaction during the
scan and returns the updated schema. Subsequent writes maintain the index.
It works locally and remotely and is safe to repeat. Changing
`:db/noindex` directly requires an empty attribute.

New `:db.type/idoc` and `:db.type/vec` attributes default to
`:db/noindex true` unless they are unique or declare `:db/noindex false`.
Other types default to indexed. Unique and reference attributes require AVE.
Datalevin stores the indexing policy in the schema. Reopening a database
or adding a type to an existing attribute preserves that policy.
[Document](idoc.md), [vector](vector.md) and full-text indexes have
independent settings.

## Ordering and pagination

Without `:order-by`, result order is unspecified. For stable pages, include
a unique final sort key. Orders 101 and 102 have the same total, so sorting
by order number breaks the tie.

```clojure
(def order-page
  '[:find ?number ?total
    :in $ ?size ?skip
    :where [?order :order/number ?number]
           [?order :order/total ?total]
    :order-by [?total :desc ?number :asc]
    :limit ?size
    :offset ?skip])

(d/q order-page @conn 2 0)
;; => [[103 50] [101 30]]

(d/q order-page @conn 2 2)
;; => [[102 30]]
```

Relation and collection results support ordering. Use a projected variable,
a zero-based column number, or a vector of terms. The default direction is
`:asc`. Column numbers are useful for ordering by an aggregate. For a
`pull` expression, ordering by its entity variable sorts by entity ID. To
sort by a pulled attribute, also include the attribute variable in `:find`
and order by that variable.

Both `:limit` and `:offset` accept constants or scalar inputs. If the data
changes between requests, rows can move from one page to another. To keep
the pages consistent, read them in one
[read transaction](transact.md#read-transactions). This works with embedded
and [remote connections](transact.md#remote-read-transactions).

```clojure
(d/with-read-transaction [db conn]
  (into (d/q order-page db 2 0) (d/q order-page db 2 2)))
;; => [[103 50] [101 30] [102 30]]
```

The choice of distinct rows affects pagination. To list one total per
order, keep the order ID in `:with` even though only the total is shown.

```clojure
(d/q '[:find ?total
       :with ?order
       :where [?order :order/total ?total]
       :order-by ?total
       :limit 2]
     @conn)
;; => [[30] [30]]
```

Without `:with ?order`, the two 30s collapse into one row before the
limit applies, so the first page is `[[30] [50]]`.

## Grouping and aggregation

Datalevin removes duplicate combinations of the group keys, aggregate
inputs and `:with` variables before aggregating. This matters when two
orders have the same total. Ava's two orders both contribute 30 only if
the query keeps their identities distinct.

```clojure
(d/q '[:find (sum ?total) .
       :where [?order :order/total ?total]]
     @conn)
;; => 80

(d/q '[:find (sum ?total) .
       :with ?order
       :where [?order :order/total ?total]]
     @conn)
;; => 110
```

The first query sums the distinct totals, 30 and 50. The second sums all
three orders. `:with ?order` keeps the orders distinct without adding
another result column.

Ordinary variables in `:find` define the groups. Use `:where` to filter
individual orders and `:having` to filter completed groups. The following
query returns customers whose orders total at least 60.

```clojure
(d/q '[:find ?name (sum ?total)
       :with ?order
       :where [?order :order/customer ?customer]
              [?customer :customer/name ?name]
              [?order :order/total ?total]
       :having [(>= (sum ?total) 60)]]
     @conn)
;; => (["Ava" 60])
```

Grouping by name combines customers who share a name. Include `?customer`
in `:find` to group by customer ID as well. To count orders use
`(count ?order)`. To count different totals use `(count-distinct ?total)`.
Empty input produces no groups, even for `count`.

Within each group, `(min n ?total)` returns the smallest `n` totals and
`(max n ?total)` returns the largest `n`. Both return a vector in ascending
order. A zero or negative count returns `[]`. If the group has fewer than
`n` values, both return all of them.

### Numeric aggregate contract

All aggregates in a group see the same sequence of contributions after
filtering and deduplication. `:order-by` sorts the final results. It cannot
control the order in which values reach an aggregate. That order can vary
across executions, which matters for floating-point arithmetic and overflow.

- **`sum`** adds values starting at integer zero. Longs use checked 64-bit
  addition. Overflow at any step raises an arithmetic error, even if a later
  term would bring the sum back into range. Float and double inputs produce
  a double. Other numeric types follow Clojure's `+` promotion rules.
- **`avg`** divides the sum by the contribution count and returns a double.
  A long sum can overflow before division. For longs, division happens
  before conversion to double. A fractional result rounds to 16 significant
  decimal digits with ties to even before conversion. For example, the
  average of `[2 -1 1]` is `0.6666666666666667`.
- **`min` and `max`** return an input value with its original type. They keep
  the first value on a tie. A NaN compares as a tie with a number here,
  so a leading NaN wins both extrema and a later NaN wins neither.
- **`variance`** returns the population variance as a double. It computes
  the mean first, then averages the squared deviations. **`stddev`**
  returns the square root of the variance.
- **`median`** sorts the values and returns the middle value or the average
  of the two middle values. The result can be a ratio such as `3/2` for
  `[1 2]`. Adding the two middle values can overflow.

Distinct query rows distinguish `-0.0` and `+0.0` and treat NaNs of the
same floating type as equal. With just the two double zeros, `(count ?x)`
returns two and `(count-distinct ?x)` returns one.

| Double inputs in encounter order | `sum` | `avg` | `min` | `max` |
| --- | --- | --- | --- | --- |
| `[##NaN 1.0]` | NaN | NaN | NaN | NaN |
| `[1.0 ##NaN]` | NaN | NaN | 1.0 | 1.0 |
| `[##Inf ##-Inf]` | NaN | NaN | −∞ | +∞ |
| `[-0.0 0.0]` | +0.0 | +0.0 | −0.0 | −0.0 |

Joins and `:having` compare aggregate results without a rounding tolerance.
Use exact numeric types when rounding would change a decision. For example,
store prices in cents as longs if the totals fit in 64 bits. With extreme
floating-point values, a grouped sum can produce infinity even when adding
the values one at a time gives a finite answer.

The same numeric rules apply to rule heads and external sources. Queries
over external sources report arithmetic errors as `:query-source/arithmetic`.
See [storage limits](limits.md) for the values you can store.

## Nested queries and derived relations

Use the built-in `q` inside `:where` when a second calculation needs the
rows returned by a first query. To find the largest customer subtotal,
first sum each customer's orders, then take the maximum of those sums.

```clojure
(d/q '[:find (max ?subtotal) .
       :where
       [(q [:find ?customer (sum ?total)
            :with ?order
            :where [?order :order/customer ?customer]
                   [?order :order/total ?total]]
           $)
        [[?id ?subtotal]]]]
     @conn)
;; => 60
```

The inner query has its own variables. The binding `[[?id ?subtotal]]`
assigns its two output columns to outer variables by position. You can
use those variables in further patterns, filters and aggregates. Passing
only `$` lets Datalevin evaluate the inner query once. Passing an outer
variable as an input can run it once per input row.

With [external query sources](query-source-spi.md), a grouped subquery
can take source handles as its only arguments. Bind each output column to
a distinct variable. The inner query supports flat fact patterns, scalar
calculations, `:with`, `sum`, `count`, `count-distinct` and `avg`. Put
`:having`, ordering and pagination in the outer query. Both queries share
the source sessions and retained-memory budget. The result quota applies
to the final answer.

## Repeating a query

For repeated lookups, prepare the query once and supply a vector of the
remaining inputs on each call. The database is already bound.

```clojure
(def lookup-orders (d/prepare-q @conn orders-by-customer))

(lookup-orders ["Ben"])
;; => #{[103 50]}
```

Keep the connection open while using a [prepared read](prepared-reads.md).
For a query inside a transaction, prepare it against the transaction's
database value.

To consume results with `reduce`, `transduce` or `into`, use
`d/q-reducible`. Each reduction runs the query. A relation supplies one
tuple at a time to the reducing function. The query may still materialize
its result before reduction.

```clojure
(into #{} (map first) (d/q-reducible orders-by-customer @conn "Ava"))
;; => #{101 102}
```

## Reading a query plan

If a query is slow or returns more rows than you expected, use `d/explain`
with the same query and inputs you passed to `d/q`. The first argument is
an options map. Pass `{}` to see the plan without requesting the results.
Datalevin may still read data to estimate how many rows will match.

```clojure
(def planned (d/explain {} orders-by-customer @conn "Ava"))
(:plan planned)
```

Look for the descriptions under `:steps`. In this example, you can follow
the customer name to the customer ID, then to the orders and their totals.
The steps can vary with the data and inputs.

### Comparing estimates with execution

Pass `{:run? true}` to run the query and include its answer under `:result`.

```clojure
(def report (d/explain {:run? true} orders-by-customer @conn "Ava"))
(:result report)
;; => #{[101 30] [102 30]}

(select-keys report [:prepare-time :execution-time :max-intermediate-size])
```

- **Where did the time go?** Compare `:prepare-time` and `:execution-time`
  in milliseconds. For a repeated query, try a
  [prepared read](#repeating-a-query). To time execution without collecting
  intermediate row counts, pass `{:run? true :intermediate-counts? false}`.
- **Why did a small answer take so much work?** Check
  `:max-intermediate-size` for the largest observed row count. A query can
  match thousands of rows before grouping them or returning one page.
  Use `:result` to check the final answer. The reported `:actual-result-size`
  can describe an earlier stage.
- **Which clause added the rows?** Compare the estimated `:size` and
  observed `:actual-size` alongside the steps in `:plan`, when available.

```clojure
(mapv #(select-keys % [:size :actual-size])
      (get-in report [:plan '$ 0]))
;; => [{:size 1 :actual-size 1} {:size 2 :actual-size 2}]
```

Here `$` names the default database and `0` selects the first group of
joined patterns. One customer matched and she placed two orders. If the
second count looked too large, check that both patterns use the same
`?customer` variable. Using a different variable for the order's customer
would let orders from other customers match too.

For a two-hop reference query starting at one entity, check
`(get-in report [:point-lookup-projection :chain])`. When the planner
chooses direct projection, `:intermediates` counts the first-hop matches
and `:path-bound` bounds the paths before duplicate removal. Other
attributes on intermediate entities can make this bound conservative.
Ordinary and prepared queries can reuse the EAV scans while the schema
stays the same. Each execution checks fanout and compares costs again,
so a later call can switch to a general join as the graph grows.

Queries over external sources have a
[separate explain report](query-source-spi.md#errors-caching-and-explanation).

### Comparing native column kernels with the JVM

Start a fresh JVM with `-Ddatalevin.disableNativeColumnKernels=true` to
use the JVM fallbacks for bitmap membership and intersection. The switch
takes effect when the kernel class loads. It leaves native storage and EAV
projection enabled. Both modes use the same JVM range filters and sums.
Omit the flag to use available native kernels. When comparing runs, use
the same build and data, disable result caching and warm the columns first.

## Setting a deadline

Add `:timeout` to the query to limit how long it can run, in milliseconds.
For example, give the order lookup five seconds.

```clojure
(d/q (into orders-by-customer [:timeout 5000]) @conn "Ava")
;; => #{[101 30] [102 30]}
```

A nested query inherits the outer deadline and can shorten it. If the
deadline expires, the query raises an exception with `:type :query/timeout`.

Close the example connection when you finish.

```clojure
(d/close conn)
```

## Runtime UDFs in queries

Use `udf` to call a user-defined function registered with the database.
The following independent example registers an email normalizer, stores
its descriptor under an ident and calls it from a query.

```clojure
(require '[clojure.string :as str]
         '[datalevin.core :as d]
         '[datalevin.udf :as udf])

(def descriptor {:udf/lang :java
                 :udf/kind :query-fn
                 :udf/id   :normalize-email})

(def registry
  (doto (udf/create-registry)
    (udf/register! descriptor str/lower-case)))

(with-open [users (d/create-conn nil
                    {:user/email {:db/valueType :db.type/string}}
                    {:runtime-opts {:udf-registry registry}})]
  (d/transact! users [{:db/ident :normalize-email :db/udf descriptor}
                      {:user/email "A@B.COM"}])
  (d/q '[:find ?email .
         :where [_ :user/email ?raw]
                [(udf :normalize-email ?raw) ?email]]
       @users))
;; => "a@b.com"
```

You can also pass a descriptor as a query input, for example
`:in $ ?descriptor` with `[(udf ?descriptor ?raw) ?email]`, or use an
unambiguous registered ID keyword. Use `:udf/kind :predicate` for a filter.
Descriptors accept only `:udf/lang`, `:udf/kind`, `:udf/id` and an optional
scalar `:udf/version`.

Only the stored descriptor persists. Supply the runtime registry when
reopening the database. Updating a registration affects subsequent
queries, including cached queries.

On a [remote server](server.md), `q` and `explain` can call built-ins,
registered UDFs and sandboxed `inter-fn` inputs. The server rejects
arbitrary qualified Clojure symbols and reflective dot forms.

If you pass an ordinary Clojure `fn` as a query input, the client raises
`:client/request-encoding` before sending the query. Use
`datalevin.interpret/inter-fn` for a function that can run in the server
sandbox. For example, given a remote connection `conn` with numeric `:n`
values, this query returns each value incremented by one.

```clojure
(require '[datalevin.interpret :as i])

(d/q '[:find ?next :in $ ?f
       :where [_ :n ?v] [(?f ?v) ?next]]
     (d/db conn) (i/inter-fn [x] (inc x)))
```

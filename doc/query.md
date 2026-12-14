# Datalevin Query Engine

Datalevin has an innovative query engine that handles complex Datalog queries on
large data sets with ease. It is an optimizing compiler that compiles query
logic into an efficient sequence of index walks similar to a hand-written
data access program.

## Motivation

One of the main reasons for people to use Datomic flavored Datalog stores is to
use their declarative and composible query language. In the era of generative
AI, this query language is also found to be an ideal target language for natural
language query translation.

The simple and elegant query language is often backed by a flexible triple
store. However, it is a well-know problem that querying a triple store is much
slower than querying RDBMS that stores data in rows (or columns). [1]

Datalevin solves the problem by developing an advanced query engine based on
the latest research findings and some innovations of our own. We leverage some
unique properties of Datomic-like triple stores to achieve the goal of bringing
triple store query performance to a level competitive with RDBMS.

## Difference from RDF Stores

Although Datomic-like stores are heavily inspired by RDF stores, there are
some differences that impact query engine design. Rather than trying to be
maximally general and open, Datomic-like stores are closer to traditional
databases in its design choices.

RDF stores often have a limited number of properties even for huge datasets,
whereas Datomic-like stores normally have many attributes, and they are
often specialized to a class of entities.  Therefore, filtering by
attribute values can be very efficient.

In Datomic-like stores, entities have explicit integer IDs, which makes the
filtering by entity IDs efficient. The entity vs. entity relationship is also
explicitly marked by `:db.type/ref` value type. The cost of resolving entity
relationship becomes lower.

Conversely, in Datomic-like stores, the data values are stored as they are,
rather than being represented by integer IDs, therefore, pushing selection
predicates down to index scan methods brings more benefits.

Datalevin query engine exploits these design choices to maximize query
performance.

## Nested Triple Storage

Literal representation of triples in an index introduces significant redundant
storage. For example, in `:eav` index, there are many repeated values of `e`,
and in `:ave` index, there are many repeated values of `a` and `v`. These
repetitions of head elements increase not just the storage size, but also
processing overhead during query.

Taking advantage of LMDB's DUPSORT capability (i.e. a key can be mapped to a
list of values, and this list of values are also sorted, essentially it is a two
level nested B+ trees of B+ trees), we store the head elements only once, by
treating them as keys. The values are the remaining two elements of the
triple as a list of values mapped to by a key. This nested triple storage
results in about 20% space reduction. In addition, the [underlying KV
storage](https://github.com/huahaiy/dlmdb) implements page based prefix
compression to achieve an additional 10% space reduction.

The main advantage of this list based triple storage is to facilitate counting
of elements, which is the most critical input for query planning. Some list
counts can be immediately read from the index in O(1), without performing actual
range scan to count them. For example, in our storage schema, the number of
datoms matching `[?e :an-attr "bound value"]` pattern can be obtained from the
`:ave` index in constant time, without maintaining specialized statistics
collecting facilities and storage. Other range counts take advantage of the
underlying KV storage's order statistics meta data to have O(log n) counting
time.

## Attributes without an AVE index

New `:db.type/idoc` and `:db.type/vec` attributes default to `:db/noindex true`,
unless they are unique or explicitly declare `:db/noindex false`. Other types
participate in AVE by default. Declare `:db/noindex true` before storing values
to omit an attribute from AVE. Its values remain in EAV and are available
through `entity`, `pull`, and EAV datom reads. Full-text, vector, and document
indexes retain their own schema settings.

The inferred default is stored in the schema. Reopening a database or patching
an existing attribute preserves its indexing policy, including schemas created
before these defaults. Adding a type to an existing attribute does not change
its AVE participation.

Datalog patterns can read an unindexed attribute when the entity is bound by
an input, a constant, or another clause. For example, the indexed name selects
entities before their unindexed bodies are read from EAV:

```clojure
(d/q '[:find ?body
       :in $ ?name
       :where [?e :document/name ?name]
              [?e :document/body ?body]]
     db "notes")
```

This also works with `prepare-q`. Missing attributes produce no matching row,
and cardinality-many attributes produce one match per value. An unindexed
attribute cannot select entities by itself: `[?e :document/body "text"]`
requires an entity binding or throws an error. Unique and reference attributes
cannot have `:db/noindex true`.

To search the attribute without an entity binding, call `(d/index-attr conn :document/body)`.
This scans EAV and atomically adds its existing values to AVE and removes
`:db/noindex` from the schema. Subsequent writes maintain AVE normally. The
operation holds the database write transaction while building the index, works
locally and remotely, and returns the updated schema. Calling it again is safe.
Direct schema changes to `:db/noindex` require an empty attribute.


## String pattern predicates

`like` matches the entire string and is case-sensitive. `%` matches zero or
more Unicode characters; `_` matches exactly one Unicode character, including
supplementary characters such as `😀`. Both wildcards can match newlines.
`not-like` returns the complement of `like`.

```clojure
[(like ?name "%Smith")]                    ; names ending in Smith
[(like ?label "_猫")]                       ; one character followed by 猫
[(not-like ?comment "%special%requests%")] ; exclude the ordered substrings
[(like ?label "50!%")]                     ; the literal string 50%
[(like ?label "50|%" {:escape \|})]         ; a custom escape character
```

The default escape is `!`; `{:escape <character>}` overrides it. An escape
may precede `%`, `_`, or itself; other escaped characters throw an error.
For compatibility, a trailing escape character is ignored. An empty pattern
matches only the empty string, while `%` (including repeated `%`) also matches
the empty string. Matching uses Unicode code points, without normalization or
case folding.

When every arm of an `or` tests `like` on the same indexed string with
a printable ASCII prefix and the default escape, Datalevin can scan the
union of the prefix ranges. For example,
`[(or (like ?title "Champion%") (like ?title "Loser%"))]` needs two
small ranges on the title index. Overlapping ranges are merged, and the
original predicate checks every candidate. An unbounded arm such as
`(like ?title "%Champion%")` prevents this narrowing.

A leading wildcard can still be cheap on a repeated string attribute.
For a large local index with many entities per value, the planner can
test literal `like` and `not-like` predicates once per distinct string,
then read the entity IDs from matching posting lists. This preserves every
matching entity and uses the current read transaction. A selected scan
appears as `filtering distinct values` in the query plan.

Another possible starting point is an indexed equality, such as a person's
gender, followed by a substring check on their name. When that step reads
and returns a single scalar string, the planner charges for checking every
candidate. It uses the existing sample of that equality's rows to estimate
how many names it will pass to the join. The planner reduces the projection
cost only when an upper estimate of the survivor count falls below the
threshold for considering a hash join.

## Query Optimizations

A native query plan answers three questions. Which index supplies the first
rows? In which order should the engine follow links and apply filters? Which
rows or columns does the final result actually need?

| To understand… | Start with |
| --- | --- |
| Why the same reference costs more to follow in one direction | [Directional join estimates](#directional-join-result-size-estimation-new) and [query-specific sampling](#query-specific-sampling-new) |
| Why the planner sometimes spends more index reads on a candidate | [Selective fanout probes](#selective-fanout-probes) |
| How the planner searches a wide join graph | [Join-order search budget](#join-order-search-budget) |
| How several bound keys can avoid a large posting expansion | [Multi-key bound lookup](#multi-key-bound-lookup) |
| Why a hash join reads only part of its target | [Batched hash-target lookups](#batched-hash-target-lookups) |
| How the engine can compute a minimum or count without producing every joined tuple | [Ordered minima](#ordered-minima) and [exact plan counts](#exact-plan-counts) |
| How grouped results preserve `:with` and evaluate arithmetic over aggregates | [Direct grouped reduction](#direct-grouped-reduction) |
| How sums, averages and extrema handle overflow, NaN and signed zero | [Numeric aggregate contract](#numeric-aggregate-contract) |

Use `(d/explain {} query db)` to inspect a plan. Use
`(d/explain {:run? true} query db)` when you also want the result, actual
row counts, and decisions that depend on values seen during execution.

### Predicates push-down

As mentioned above, we take advantage of the opportunities to push selection
predicates down to index scan in order to minimize unnecessary intermediate
results. A predicate is eligible when it contains exactly one free variable,
that variable is an attribute value in the query graph, and the predicate does
not contain a dynamic source form.

Comparisons (`<`, `<=`, `>`, and `>=`) involving constants become open or
closed AVE range boundaries. Equality becomes an exact range, while `in` and
`not-in` become one or more exact or complementary ranges. `like` derives a
safe prefix range when the pattern permits it, or a singleton range for an
unescaped literal pattern. It retains both the value predicate and the query
variable, including for exact matches used in projections and joins. Prefix
bounds use a valid Unicode successor; escapes end the known literal prefix,
and bounds that would require truncated giant keys are not used. `not-like`
remains a value predicate: excluding an entire literal prefix would also
exclude values that fail the rest of the pattern. Multiple range predicates
on the same value are intersected, so a
contradictory intersection can be recognized without scanning. Big-decimal
inequalities and other single-variable predicates that cannot safely become
index bounds are still attached to the value scan instead of being evaluated
after materialization.

These push-downs are implemented while building the query graph. Related input
specialization and early materialization rewrites run before graph planning.

A disjunction can imply a useful scan range even when its arms test different
combinations of attributes. For example, if tag A requires a score in
`[1, 3]` and tag B a score in `[7, 9]`, both arms require a score in
`[1, 9]`. The index scan can use that outer bound. The original predicate
still checks the tag and the gaps. A bounded string prefix such as
`(subs ?name 0 (min 3 (count ?name)))` can likewise supply index ranges
when constrained to a finite set of literal prefixes. The length guard
matters because the expression must also be defined for short strings.

### Input and dead-binding specialization

Datalevin substitutes a safe scalar query input directly into its where
clauses and removes the corresponding one-row input relation. This avoids a
relation join for values that are not returned and do not need to remain as
variables for an `or-join`. Sequential scalar inputs remain intact so query
functions can consume them lazily. An unprojected singleton collection input
used exactly once as a pattern value can likewise become a literal pattern
value.

Repeated patterns with the same source, entity, and attribute receive
schema-aware handling when one pattern contains a constant value. For a
cardinality-one attribute, the constant determines the duplicate variable and
the extra lookup is replaced by a one-value binding. For a cardinality-many or
schema-unknown attribute, that equivalence would be invalid, so Datalevin
materializes the repeated group with its constant pattern first and retains all
matching variable values.

After input, rule, and disjunction rewrites, the optimizer also replaces a
variable that occurs only once and is not needed by `:find`, `:with`, `:in`, an
input relation, or a nested clause with an internal placeholder. For a pattern
such as `[?e :item/name ?unused]`, this preserves the existence test but avoids
reading and carrying an unused value column through scans and joins. Variables
used by predicates, functions, rules, `or`, or `not` forms are protected from
this rewrite.

### Pre-planning pattern materialization

After resolving query inputs, Datalevin materializes a database pattern before
graph planning when exactly one of its entity or value variables is already
represented by a small relation. The pattern must have a constant keyword
attribute and use a searchable database source. Its normal costed lookup is
joined into the current relations, the pattern is removed from the remaining
where clauses, and the process repeats while newly bound variables make another
pattern eligible.

This propagation avoids planning an unconstrained scan when an input relation
already provides the relevant entity IDs or attribute values. The safety limit
also prevents a large input collection from turning pre-planning into an
unbounded series of point lookups.

A related case handles multiple unique constant anchors. Consider a path query
whose two endpoint IDs are projected or otherwise must remain bound:

```clojure
[:find ?start ?middle ?end
 :where
 [?start :node/id 1]
 [?end :node/code "three"]
 [?edge1 :edge/from ?start]
 [?edge1 :edge/to ?middle]
 [?edge2 :edge/from ?middle]
 [?edge2 :edge/to ?end]]
```

If `:node/id` and `:node/code` are declared `:db.unique/identity` or
`:db.unique/value`, and the anchors belong to the same connected query
component, Datalevin resolves both before planning. Their entity relations then
constrain propagation from both ends of the path. A missing unique value
produces an empty relation and short-circuits the query.

The optimizer intentionally leaves a single unique literal with the normal
planner because it is already an ideal selective root. It also leaves unique
anchors in disconnected components alone, avoiding eager work that cannot
constrain the same join component. This special handling applies only when at
least two connected unique entity variables must be preserved by `:find`,
`:with`, or an `or-join`.

Pre-materialization is not limited to attributes declared unique. After the
other pre-planning rewrites, a constant AVE lookup whose entity variable joins
the rest of the query is considered as a possible entity relation, regardless
of the attribute's value type. The first cost gate compares its exact AVE
fanout and one-column materialization cost with the marginal cost of the normal
plan step that first introduces that entity. It also requires that delayed step
to dominate the remaining plan, so borderline alternatives do not materialize
candidate tuples.

For a candidate that passes the gate, Datalevin resolves every entity matching
the value, including all matches of a non-unique attribute, and propagates the
new bindings through the same bounded-pattern machinery described above. It
first performs a tuple-free preflight of the complete propagation chain, using
bounded or sampled cardinality probes for each step. If that projection fits
within the delayed-step cost budget, actual propagation begins and is checked
against the same budget after every lookup. Datalevin charges the lookup
outputs, relation allocation, hash joins, and the estimated residual plan. The
rewrite is accepted only when that complete cost is lower than the unchanged
plan. Consequently, a two-entity value can be pre-materialized when it prevents
a much larger intermediate, while even a one-entity value remains in the graph
when its downstream expansion would make eager propagation more expensive.

With `explain`, evaluated candidates appear in
`:pre-materialization-decisions`. Each decision reports AVE fanout, lookup and
delayed-step costs, materialization and residual costs, both complete plan
costs, any cost-budget guardrail that stopped a trial, and the selected
strategy (`:pre-materialized-value-lookup` or `:planner-value-lookup`).

### Equality-disjunction pattern push-down

A value filter expressed as an `or-join` may otherwise be applied only after a
large attribute relation has been materialized. For example:

```clojure
[?message :message/isLocatedIn ?loc]
(or-join [?loc ?country-x ?country-y ?x-inc ?y-inc]
  (and [(= ?loc ?country-x)]
       [(ground 1) ?x-inc]
       [(ground 0) ?y-inc])
  (and [(= ?loc ?country-y)]
       [(ground 0) ?x-inc]
       [(ground 1) ?y-inc]))
```

When `?loc` is only an internal filter variable, the optimizer distributes the
pattern into the equality branches:

```clojure
(or-join [?message ?country-x ?country-y ?x-inc ?y-inc]
  (and [?message :message/isLocatedIn ?country-x]
       [(ground 1) ?x-inc]
       [(ground 0) ?y-inc])
  (and [?message :message/isLocatedIn ?country-y]
       [(ground 0) ?x-inc]
       [(ground 1) ?y-inc]))
```

This is the relational rewrite `P(e, v) AND OR_i(v = t_i AND B_i)` to
`OR_i(P(e, t_i) AND B_i)`. It exposes each selectively bound target value to
the normal pattern lookup machinery. Runtime lookup costing can then choose
AVE point probes instead of an attribute scan, while retaining entity-bound or
full lookup when either is estimated to be cheaper.

The rewrite is deliberately conservative. It requires:

* a three-element EAV pattern, after an optional source, with variable entity
  and value positions and a constant keyword attribute on a searchable source;
* a flat, explicit `or-join` variable list with at least two branches;
* exactly one equality in every branch between the pattern's value variable and
  a branch target, with no other use of that value variable in the branch;
* branch targets declared by the `or-join` and selectively bound outside it by
  an already materialized relation or a constant-constrained pattern;
* no use of the eliminated value variable by another where clause, `:find`,
  `:with`, `:in`, `:having`, or `:order-by`; and
* no already materialized or selective constant binding for the entity
  variable, since the original pattern can already use a cheap entity probe in
  that case.

If any condition is not met, the query is left unchanged and follows normal
planning and late-clause resolution. The rewrite runs after scalar inputs and
non-recursive rules have been expanded, and before graph construction, so the
rewritten patterns participate in the existing lookup cost decisions.

### Costed bound-pattern lookup

When clause resolution reaches a database pattern, a single bound entity or
value becomes an ordinary EAV or AVE point lookup. If a relation supplies
multiple distinct entities or values, Datalevin compares two complete costs:
performing one indexed probe per bound key and joining the returned tuples, or
scanning the matching attribute range and hash-joining it with the bindings.
The comparison includes probe, retrieval, scan, and join work and uses the
current index count. A large-key safety limit remains a guardrail, but it is not
the normal decision boundary.

Entity-bound patterns whose value is `_` or an optimizer-generated placeholder
take a narrower path. They use an EAV `populated?` probe and emit the entity at
most once instead of retrieving every matching value. This is especially
useful for cardinality-many attributes used only as existence conditions. A
concrete value also emits only the entity binding once after a successful
probe, while a required value variable retains normal multiplicity.

When both the entity and value variables have multi-value bindings, the lookup
intersects them while reading the cheaper physical side. It compares batched
EAV probes, batched AVE probes, and an attribute scan using the current index
counts. Tuples whose opposite endpoint is not in the other bound set are
discarded during the read, before a relation and its hash joins are
materialized.

### Multi-key bound lookup

Several columns of one input relation can constrain the same entity. For
example, each input row below binds a specific part and supplier pair.

```clojure
[:find ?input ?stock
 :in $ [[?input ?part ?supplier]]
 :where [?stock :stock/part ?part]
        [?stock :stock/supplier ?supplier]]
```

When the ordinary first expansion would exceed the input materialization
threshold, the optimizer can compare an alternative that applies both keys
together. It prices the ordinary expansion using posting counts weighted by how
often each key appears in the input. For each eligible alternative it charges
one lookup per distinct starting key, the posting reads, the EAV reads for the
remaining key attributes, and the hash join.

The selected alternative reads postings from one existing AVE index and fetches
the other key values from EAV. A hash join on all bound keys matches the original
input rows. Reading each starting key once reduces scan work, while joining the
original pairs preserves their correlations and multiplicity. The path uses
indexed cardinality-one reference or long attributes and requires no composite
index.

### Bound-value expansion with presence filtering

A bound-value pattern that produces a new entity can be fused with contiguous
presence-only checks on that entity. For example, given bound `?person` rows,
the sequence `[?post :message/hasCreator ?person]` followed by
`[?post :message/isContainedIn _]` first performs the normal costed AVE
expansion in an isolated relation. It applies the presence check to that compact
producer and joins the surviving posts with the wider outer payload only once.
This avoids carrying payload columns through rows that the presence check will
discard.

The specialization accepts one or more immediately following wildcard checks
with the same entity and database source. Each check still uses the ordinary
cost choice between indexed EAV presence probes and an attribute scan; the
rewrite does not create an index or force a particular storage operation.
Default and explicit sources, singleton and multi-value bindings, and duplicate
outer rows preserve their normal semantics. An intervening clause, a different
source or entity, a value-producing EAV pattern, or an already bound entity
falls back to ordinary clause resolution.

### Singleton-owned runtime domains

Two indexed patterns can share a value that is not yet logically bound while
both of their entity variables are already bound. If exactly one entity has a
single distinct value, its pattern can cheaply produce a semi-known runtime
domain for the shared value. For example, given many bound `?post` values but
one bound `?start`, these clauses need not materialize every tag on every post
before discovering the start person's small interest set:

```clojure
[?post :message/hasTag ?tag]
[?start :person/hasInterest ?tag]
```

Datalevin resolves the singleton-owned pattern in isolation and turns its
distinct values into an immutable membership predicate on the other pattern's
EAV scan. Large bound-entity inputs retain the storage layer's CPU-aware
parallel chunk scan because the predicate is safe to share between workers;
smaller inputs use point probes. Only matching entity/value pairs are
materialized and joined with the wider outer payload.

This is an exact join rewrite, not existential join elimination: the owner,
consumer entity, and shared value remain in the compact result, so later uses
of the shared value and duplicate outer payload rows preserve normal query
semantics. The rewrite is independent of `or-join` and is available in both
normal conjunction resolution and late-clause execution. It requires the same
searchable source, keyword attributes, one singleton owner, and an actually
small domain relative to a non-trivial consumer entity set. A structural
prepass lets conjunctions without a compatible shared value bypass domain
planning, while a minimum consumer-size guard avoids turning short property
chains into optimization work. Multiple owners, an already bound shared value,
incompatible sources, oversized domains, or insufficient runtime selectivity
fall back to ordinary clause resolution.

### Costed late indexed-producer scheduling

Some dependencies expressed by rules or disjunctions are deliberately left
outside the graph plan and resolved after its planned components. At that
boundary, Datalevin can choose among a bound database pattern and compatible
indexed producers later in the clause sequence. The supported alternatives are
an indexed `or-join` or a bounded scalar AVE scan that produces the pattern's
entity variable. For the rewritten country example above, this means comparing
three ways to obtain candidate messages: expand the messages for the currently
bound people, form the union of message IDs in the two bound countries, or scan
the requested creation-date interval.

The decision uses exact index counts for the values present in the runtime
relations. It charges an indexed union for its probes and retrievals and its
isolated projection. A range alternative is charged for the AVE scan and the
one-column relation it materializes; open endpoints are removed from the
inclusive range count. Both alternatives also include the subsequent two-sided
pattern lookup. The lowest complete switch cost wins only when it is lower than
the original bound-pattern cost. This avoids relying on a fixed cardinality
ratio and allows the same query shape to choose a different order for different
input parameters.

Union eligibility is intentionally narrow: a flat explicit `or-join` must have
at least two branches, each branch must contain one pattern with the same
source and attribute, the entity must be declared by the `or-join`, and every
currently bound declared variable must have exactly one value. The remaining
branch clauses may only be constant `ground` bindings. The union is evaluated
in an isolated context and projected to its newly produced variables before it
is joined with the outer relations. This prevents unrelated singleton seed
columns from creating a Cartesian product during materialization.

Range eligibility is similarly conservative. The attribute must be
cardinality-one, its AVE ordering must implement the Datalog inequality exactly,
and exactly one simple scalar lower bound and one simple scalar upper bound must
constrain its value variable. This covers the scalar types accepted by normal
inequality range pushdown; BigDecimal remains excluded because its index prefix
uses an inexact double approximation. A bound operand may come from a runtime
relation only when it has one distinct value. The value variable may occur only
in the attribute pattern and those two inequalities, and it cannot be used by
`:find`, `:with`, or `:having`. Datalevin then consumes all three clauses
together and materializes only their entity IDs. Otherwise the clauses retain
their normal order and semantics.

With `{:run? true}`, `explain` reports these runtime choices in
`:late-clause-decisions`, including the bound-pattern fanout and cost, the
winning alternative's fanout and producer cost, its complete switch cost, and
the selected strategy (`:bound-pattern-first`, `:indexed-union-first`, or
`:indexed-range-first`).

### Ordered limit push-down

An ordered query with a small `:limit` should not have to materialize and sort
every matching tuple. For all finite ordered relation queries, Datalevin uses a
bounded priority queue of `:offset + :limit` tuples. This reduces sorting space
from the full result size to the size of the requested window even when index
push-down is not possible.

Datalevin can avoid producing the full result for conservative access shapes.
For an AVE path, the leading order term must be the value variable of a simple
default-source EAV pattern, and an inequality predicate must provide a scalar
or constant range boundary in the scan direction. A single-domain `fulltext`
clause using `:display :refs+scores` can provide the same descending property
when the score variable is the leading order term. A single-domain
`vec-neighbors` or `embedding-neighbors` clause using
`:display :refs+dists` similarly provides ascending distance order. Aggregates,
`:with`, `:having`, result maps, and other unsafe batching shapes use complete
or normal execution. AVE access also supports `pull` projections with literal
or scalar-input patterns when every order term refers to an ordinary projected
variable. It selects the entity/value
tuples first, then pulls only the selected page; distinct entities with identical
pulled values remain separate results. Fulltext and vector access still exclude
pull projections.

For a query consisting of one attribute pattern and its one-sided inequality,
the AVE planning sample and scan batch are bounded by `:offset + :limit`, up to
the normal batch size. The storage operation is a count-limited `seek-datoms`
(or `rseek-datoms` for descending order), implemented by `list-range-first-n`.
The cursor reads an extra entry to check the boundary and can request further
batches when ties, an exclusive bound, or distinct projection require them.
Queries with additional joins or filters retain larger samples to estimate
how many candidates will survive.

The optimized path walks the AVE index, fixed fulltext result stream, or fixed
approximate vector result stream in candidate batches. It replaces the covered
source clause with a relation of candidate tuples, then executes the rest of the
original query against that relation. Distinct result tuples are accumulated
until the scan has passed the primary order value of the last tuple in the
requested window. All candidates at the boundary value are evaluated before
stopping, so secondary order terms are handled correctly.

The adaptive controller derives a maximum candidate budget from
`:offset + :limit` and the sampled or estimated yield of the residual joins and
filters, capped by the available access range. A retained planning-sample
prefix counts toward that budget, and execution resumes from its opaque access
frontier instead of reading the prefix again. If the budget is exhausted before
the requested window is proven complete, execution uses the already planned
conventional root. The older 32-batch limit remains only as a safety guard for
an access path without an explicit candidate budget. `explain` reports the
access and conventional alternatives, the candidate budget, and sample reuse;
with `{:run? true}` it executes the selected root. When an access root is
selected, `:plan` reports its access method, mode, physical operators, actual
candidate and fragment counts, and the residual plan for each batch. If the
adaptive controller falls back, the same plan also reports the attempted
access work and the conventional fallback reason and plan.

The query result cache stores the exact ordered `:offset`/`:limit` window. Its
key includes the complete parsed query, including the ordering and window, so
different pages are cached separately. Transaction invalidation remains based
on the attributes used by the query. Unbounded queries continue to cache their
full result, and the plan cache remains independent of result-window caching.

### Post-top-k property enrichment

An ordered limit can still do unnecessary work when a late function fetches
properties used only by the final projection. Datalevin can defer a total
`get-some-else` enrichment until after the result window is selected. It first
collects and orders the candidate keys, applies `:offset` and `:limit`, and then
reads the optional properties only for the selected rows. The fallback argument
to `get-some-else` makes the operation cardinality preserving even when none of
the requested properties exists.

This rewrite requires a proof that moving the function cannot affect filtering,
ordering, or distinctness. Every enrichment output must be introduced only by
that clause and used only by `:find`; it cannot occur in `:in`, `:with`,
`:having`, `:order-by`, or another where clause. A retained projected entity ID
or unique attribute value must also provide a stable distinct key. Queries with
aggregates, pull expressions, result maps, or other non-relational result
shapes retain their original evaluation order.

`explain` reports an accepted rewrite under `:post-top-k-enrichment`. With
`{:run? true}`, it includes both the number of candidates and the number of
rows enriched, together with the cardinality-preserving, projection-only, and
stable-distinct-key proof obligations.

### Late enrichment of grouped results

An ordered, limited aggregate can also defer attributes that serve only as
output labels. For example, when grouping order revenue by customer ID and name,
the customer's cardinality-one name is determined by the ID. If the query
orders by revenue, the engine can group by ID, select the result window, and
fetch the names for those rows. It still checks that the name exists before
grouping, so orders from a customer with no name remain excluded.

The planner proves the dependency from schema cardinality and uniqueness.
Values used for ordering, filtering, aggregate inputs, `:with`, or `:having`
remain available at their point of use.

### Triangle counts over a shared relation

When three clauses use the same binary relation, Datalevin can count
matching triples directly. For example, this query counts a path from
`?a` through `?b` to `?c` when the direct edge from `?a` to `?c` exists.

```clojure
[:find (count ?a) :with ?b ?c
 :in $edges
 :where
 [$edges ?a ?b]
 [$edges ?b ?c]
 [$edges ?a ?c]]
```

For each distinct edge `(a,b)`, the executor intersects the outgoing
neighbors of `a` and `b`. Reversing the last edge gives a directed
cycle. In that case it intersects the outgoing neighbors of `b` with
the incoming neighbors of `a`. It probes the smaller set against the
larger one and adds the match count without constructing path tuples.

Every assignment of the three variables counts once. Duplicate edges
add no witnesses. A directed three-cycle with three distinct nodes
contributes three assignments, one for each starting node. Self-loops
can bind different variables to the same value. The two `:with` variables
are essential here. Omitting one changes the identity of a contribution.

The planner considers this reduction for a materialized collection of
at least 256 integer pairs, including a shared result of repeated
independent native subqueries. It requires a single `count`, the other
two variables in `:with`, all three pairs and no additional clauses.
Unsupported rows and inputs exceeding the estimated memory budget use
ordinary joins. An executed `explain` reports `:triangle-count` under
`:fused-aggregation`, with orientation, input rows, distinct edges and
matching triples.

### Counting pairs of many-valued attributes

This query counts interest and language pairs for each person.

```clojure
[:find ?p (count ?interest) :with ?language
 :where [?p :person/hasInterest ?interest]
        [?p :person/speaks ?language]]
```

A person with three interests and two languages contributes six pairs.
Datalevin can count the values on each side and multiply the counts
without building those pairs. A person missing either attribute contributes
no row. Using the same attribute twice with independent variables counts
ordered pairs, including a value paired with itself.

The planner accepts two or more indexed, many-valued patterns on one
local entity variable. Each must bind a separate value variable. The
group, aggregate inputs and `:with` must together retain the entity
and every value variable. For a global count,
`:find (count ?p) . :with ?interest ?language` also qualifies.
Dropping `?p` from the aggregate input would merge identical pairs across
people. Such queries use ordinary execution.

Another indexed attribute can restrict the people by equality, such as
`[?p :person/browserUsed "Safari"]`, or by a range of longs or instants.
For example, add these clauses to count pairs for people born in 1980
or 1981.

```clojure
[?p :person/birthday ?day]
[(<= #inst "1980-01-01" ?day)]
[(< ?day #inst "1982-01-01")]
```

The range can have one or two bounds, supplied as literals or scalar
`:in` arguments. A prepared query uses the bounds from each call. Each
person qualifies once even if several values match. Including the filter
variable in `:with` makes those values part of the count and uses ordinary
execution.

Datalevin reads the matching entity IDs first. It can look up all counts in
one EAV walk per person or scan each AVE index and count only selected
people. It estimates the cost of lookups from the number of people and
the width of up to eight sample entities, including unrelated attributes.

An executed `explain` reports `:factored-count` under `:fused-aggregation`,
with the branch sizes, matching entities and logical input tuple count.
For filtered counts, `:filter-size` counts matching index entries,
`:selected` counts distinct qualifying entities and `:access` reports
`:probe` or `:scan`. A range filter also reports its bounds in `:filter-range`.

### Summing pairs of many-valued attributes

The same optimization applies to `sum` when the aggregate input
retains the entity and both values. For example, this query sums each
order's adjustments once per tag, within a date range.

```clojure
[:find ?e (sum ?amount) :with ?tag
 :in $ ?lo ?hi
 :where [?e :order/adjustment ?amount]
        [?e :order/tag ?tag]
        [?e :order/date ?date]
        [(<= ?lo ?date)]
        [(< ?date ?hi)]]
```

For adjustments of −2 and 5 and three tags, Datalevin computes
`(-2 + 5) × 3 = 9` without constructing six pairs. An order missing
either attribute contributes no row. For a global sum across orders,
use `:find (sum ?amount) . :with ?e ?tag`.

Datalevin can sum long values, reference IDs or the entity ID this way.
It checks positive and negative subtotals separately, including the
repetitions contributed by the other attribute. If any addition order
could overflow a signed long, Datalevin runs the ordinary aggregate to
preserve its overflow behavior. Floating-point and decimal sums use
ordinary execution.

An executed `explain` reports `:operator :factored-sum` and the
`:sum-attribute` under `:fused-aggregation`. If the overflow check
requires ordinary execution, `:fused-aggregation-fallback` reports
`:sum-overflow-risk`.

### Combining aggregates over independent branches

One query can compute several aggregates over the same combinations.
For example, an order with two adjustments, three tags and four regions
contributes 24 tuples to this query.

```clojure
[:find ?e (count ?tag) (sum ?amount) (avg ?amount)
       (min ?amount) (max ?amount) (count-distinct ?region)
 :where [?e :order/adjustment ?amount]
        [?e :order/tag ?tag]
        [?e :order/region ?region]]
```

For adjustments of −2 and 5, the result is `[?e 24 36 1.5 -2 5 4]`
with the order ID in the first position. Each adjustment contributes
12 times. A missing branch excludes the order. Reusing an attribute
with a fresh variable contributes another factor but requires only one
index scan for that attribute.

The planner supports unary `count`, `sum`, `avg`, `min` and `max`, grouped
by entity or across all matching entities. The last four require long
values, reference IDs or the entity ID. A global average divides the
weighted sum by the total number of combinations. It follows the same
overflow rules as `sum`. A grouped `count-distinct` reads the branch count
directly. A global `count-distinct` qualifies only for the entity ID,
since the same branch value can occur on different entities.

For multiple aggregates, an executed `explain` reports
`:operator :factored-aggregate` and `:aggregates` under
`:fused-aggregation`. Single aggregates use the corresponding operator,
such as `:factored-avg`. See the
[measurements](measurements/factored-count/branches.md) for examples.

### Terminal keyed grouped reduction

A high-fanout terminal fragment need not join all of its payload rows back into
the wide outer relation before a grouped aggregate. Datalevin can instead feed
the fragment into a keyed reduction sink at the last-use frontier of its
identity variables. The first physical implementation covers a direct `sum`
whose final late clause is a simple `or-join`: all result-group variables must
already be bound, and the clause may produce only its correlation key, the sum
input, and the variables named by `:with`.

The resolver exposes each projected, branch-distinct `or-join` producer to the
sink separately. On the selected path, those producers feed the reduction
directly, so execution never constructs their combined union. The sink still
preserves Datalevin's set-before-aggregate semantics by deduplicating the
complete physical identity across producers before adding a contribution.
When the observed correlation-to-group mapping is not one-to-one, it instead
deduplicates the complete logical identity—group variables, `:with` variables,
and the sum input.

A terminal branch may also end in a nested simple `or-join` after a shared
conjunctive prefix. When an inner branch only binds new payload variables with
the exact built-in `ground`, the resolver scans the prefix once and represents
those bindings as virtual constant columns while feeding the prefix tuples to
the sink. It does not allocate the constant-expanded relation, the nested
union, or their final outer projection. Residual inner branches still use the
ordinary resolver and join back to the prefix. A constant binding that overlaps
an already-bound column is not eligible, because that binding is a unification
constraint rather than a new column.

This feed starts at the output boundary of the existing bulk storage scan. The
scan remains CPU-aware, chunked, and relation-producing when another inner
branch needs its rows; replacing that scan with tuple-at-a-time index probes
would discard its sorted merge-scan advantage. Virtual and materialized
producers nevertheless share the same reducer, including exact local and
cross-producer identity deduplication.

For a one-to-one correlation, one producer is already unique. Multiple
producers normally use a compact cross-producer seen set. A generic proof can
remove that set when some identity variable has pairwise-disjoint finite
constant domains in the branches; for example, branches contributing `0` and
`#{-1 2}` cannot emit the same aggregate identity. Execution then sums on the
narrower correlation key and maps it back to the projected group only when
emitting results. The reduction sink remains forkable and merges by logical
identity, allowing later scan-level integrations to reduce worker-local state
without changing results.

Selection remains runtime costed. The fragment must contain at least 4,096
rows and at least four rows per outer row. A second gate checks the exact
distinct identity count after reduction. If either gate rejects the rewrite,
the already-resolved branches are unioned and joined through the ordinary path;
no branch scan is rerun. `explain` reports the proof, producer/input/group
cardinalities, `:direct-feed?`, `:union-materialized?`, and whether identity
handling used `:producer-unique`, `:producer-disjoint`,
`:cross-producer-seen-set`, or `:seen-set` under
`:keyed-group-reduction`. A nested constant feed additionally reports
`:virtual-producer-feed?`, `:virtual-producer-count`, and the expanded
`:stream-producer-domains` used for its disjointness proof.

### Ordered minima

Consider a query for the lowest indexed rank of a person with an active
credit. For a local database with a cardinality-one long rank, a scalar
reference from credit to person, and a scalar long active flag, the planner
can try the following query in rank order.

```clojure
(def lowest-active-rank
  '[:find (min ?rank) .
    :where [?person :person/rank ?rank]
           [?credit :credit/person ?person]
           [?credit :credit/active 1]])

(d/explain {:run? true} lowest-active-rank db)
```

An AVE entry supplies a candidate rank and person. The engine follows the
reference backwards and checks the active flag. The first rank with a
complete match answers the query. A person with a smaller rank and no active
credit cannot set the minimum. If the query asks for two minima, each needs
its own complete match and the two answers may come from different rows.

This path covers eligible conjunctions of scalar patterns with indexed long
or string minima. The engine bounds the index prefix, seeks and postings it
will inspect. If it reaches a bound or cannot certify the value ordering, it
runs the ordinary query. In `explain`, `:ordered-minimum` reports the
outcome and, on execution, the probe work. A reason such as `:posting-limit`
explains why execution continued with the ordinary plan.

### Grouped aggregates over clustered data

For an eligible fused aggregate with one long or reference group key and a
numeric `:having` comparison, a sample of AVE positions can show that entity
IDs increase with the group key. The planner can then try an entity-range
scan that finishes each group as it goes. Each worker checks the order of
qualifying rows and the key bounds of its partition. A violation triggers a
fallback, so a sample that misses disorder cannot split a group and change
its sum or count. A successful run reports `:aggregation :ordered` under
`:fused-aggregation`.

Eligible comparisons and boolean bindings can run in the ordered scan's scalar
row program before the row reaches the accumulator. A query can use the same
pass to sum eligible quantities for `:having` and total quantities for the
result. The runtime order and partition checks still cover the contributing rows.

### Direct grouped reduction

The grouped reducer can accumulate built-in `sum`, `avg`, and `count` in one
pass when a retained key proves that the complete `:find` and `:with`
projection is already distinct. For a large input, the reducer can also verify
a retained integer `:with` variable as a witness. Repeated witnesses or
unsupported values use ordinary result collection when there is no other
uniqueness proof. Equal measures on different identities contribute separately.

The same reducer can handle arithmetic over aggregates. In
`(/ (sum ?domestic-volume) (sum ?total-volume))`, it accumulates both sums
in the same pass, then divides once per completed group. Repeated occurrences of
the same aggregate share an accumulator. The completed result expressions are
available to `:having` in their original output positions.

Large distinct inputs with one group key and a single count can use a primitive
long-to-int map. If the reducer sees a key of another type, it carries the
existing counts into the general group map and resumes at that row.

### Columnar projections for repeated scans

Datalevin can retain columns from broad EAV scans in memory. Each open
database has a **256 MiB** budget shared by its workers and queries. Memory
is allocated on demand. Set `:columnar-memory-mib` to a nonnegative whole
number when opening the database. Zero disables projections.

```clojure
(def conn (d/get-conn "/tmp/datalevin-analytics" nil
                      {:columnar-memory-mib 128}))
```

An eligible grouped aggregate first scans EAV normally. A repeat on the
same LMDB snapshot can build columns while executing the query. Both hash
and ordered aggregation can build columns. Ordered aggregation still
checks group order and partition boundaries on every scan.

Later scans can use different filters, expressions or aggregates. A narrower
scan can reuse a wider projection if an exact attribute count proves that
the wider scan omitted no required entities. A query result cache hit can
avoid the scan altogether.

For a scalar `sum` or `avg` of a computed double, the planner considers
reusing columns in a compiled JVM scan when the query retains entity
identity, the index range is broad and the projection covers most of
the rows. Selective queries keep the index plan.

A compiled aggregate scan can check leading range comparisons on two
or more columns before assembling rows. Each partition compares strings
once per dictionary entry and keeps matching row positions in block
order. The original row program runs on the survivors. A build still
records every complete entity, so later queries can change the bounds.

An ordinary hash join can borrow a complete, unfiltered scalar input
from the same columns. It reads a single long, reference or entity key
directly on either the build or probe side and fetches payload values
only for matches. Entity IDs must be stored or consecutive within each
partition. A partial input, unsupported key or incompatible scan order
keeps the ordinary row path. The join never builds a projection itself.

Joins can read scalar attributes from existing columns in sorted batches.
Each batch requires consecutive entity IDs and all requested attributes
throughout its range. Otherwise the batch reads from EAV.

Repeated joins can also build columns on their own. After at least 65,536
lookups across multiple queries on the same snapshot, the planner compares
the expected savings on eight more visits with the cost of scanning the
observed ID range. Two joins with overlapping attributes and similar
ranges can share one build. Sparse lookups across a wide range usually
stay on EAV.

The triggering query pays for the build before it returns. A join uses
only free space in the shared budget. It skips a build near the query
deadline and abandons a scan that falls behind its cost estimate or
encounters missing values. Only complete, dense ranges are published.

For grouped aggregates the planner considers native scans estimated at
65,536 or more rows over cardinality-one longs, references, doubles and
short strings with bounded dictionaries. The budget charges column blocks,
unused capacity and an allowance for dictionaries and metadata. Other
query workspace and JVM overhead can use additional memory. When only
part of a range fits, an aggregate scan reads its stored prefix and
continues in EAV at the next entity.

[Bounded recursive rules](rules.md#bounded-recursive-aggregation) can use
free capacity for numeric samples shared across rounds. The planner weighs
the expected number of row visits and arithmetic operations. A query reserves
room for the sample rows and their primitive columns, then releases it on
completion or failure.
If the samples do not fit, the evaluator resolves them each round.

Projections are never written to disk. A new LMDB snapshot cannot use an
older projection. Readers already using it can finish, and new scans use
EAV until the old readers release their budget. Write transactions bypass
projections.

In `(d/explain {:run? true} query db)`, look under
`[:fused-aggregation :columnar]` for `:mode` (`:observe`, `:build`, `:reuse`
or `:bypass`). For a built or reused group, `:rows` counts stored entities,
`:total` counts complete entities before filtering, and `:bytes` reports
the group's charge against the budget. On reuse, `:filters` counts the
comparisons applied to column blocks before row assembly.

### Numeric aggregate contract

This contract covers native JVM execution, federated queries and the planned
Rust query engine. The reference is the
[native batch reducer](../src/datalevin/built_ins.clj#L1229) on the
**ordered contributions to one group**. These rules also apply when
an aggregate feeds a rule, a join or a `:having` predicate.

First deduplicate the complete `:find` and `:with` projection, then drop
`:with` and reduce each group. Empty input produces no groups. Query keys
distinguish `-0.0` from `+0.0` and equate NaNs of the same floating type.
Predicates and `count-distinct` retain their own equivalence rules. For
example, given just the two double zeros, `(count ?x)` sees two distinct
input tuples and `(count-distinct ?x)` returns one. No tolerance applies to
these decisions or to comparisons of aggregate outputs inside a query.

**Encounter order.** Use the sequence of surviving tuples as they reach
the local group reducer, after joins, filters and deduplication. For a
direct source scan this follows cursor delivery wherever those operations
preserve order. All aggregates in a group see the same tuple sequence.
The result's `:order-by` cannot establish that sequence. Unordered scans
may deliver different sequences on different executions.

To delegate an order-sensitive operation, establish a common input order
for local and delegated reduction or prove the same outcome for every
admissible order. Finding a permutation that explains a returned value
after the fact is insufficient. For example, over `[1.0 ##NaN 0.5]` no
single order yields both `min = 0.5` and `max = NaN`. A leading NaN wins
both extrema and a later NaN wins neither.

**Sums and averages.** Fold from integer zero with native `+`. For `avg`,
divide the resulting sum by the contribution count and return a double.

- For `:long` inputs, use checked signed 64-bit addition. The sum is a
  `:long`. Adding `1` to `9007199254740992` must give `9007199254740993`.
  Overflow at any step is an arithmetic error, including in `avg`, even if a
  later term would bring the total back into range. A final cast such as
  `::int8` cannot restore lost precision or detect every intermediate overflow.
- For `avg` over longs, divide the checked sum by the count exactly before
  converting the quotient to a double. Convert an integral quotient directly.
  For a ratio, match JVM `Ratio.doubleValue` by rounding to 16 significant
  decimal digits with ties to even (`DECIMAL64`), then converting to binary64.
  Thus `[9007199254740992 1 0]` averages to `3002399751580331.0`. Converting
  the sum first gives `3002399751580330.5`. The average of `[2 -1 1]` is
  `0.6666666666666667`.
- For `:float` or `:double` inputs, both results are `:double`. A NaN
  contribution or adding opposite infinities yields NaN. An infinity plus
  finite values preserves its sign. Finite additions can overflow to the
  corresponding infinity. Because the fold starts at zero, a single
  `-0.0` gives `+0.0` for both operations.
- Preserve native promotion, precision, result type and errors for other
  numeric domains. An engine must never route an integer or decimal sum
  through a double merely to implement aggregation.

**Scalar min and max.** Keep the first value and replace it only on a
strictly smaller or larger native `compare` result, respectively. Return
the selected input with its original type and zero sign. Both zero signs
tie. A floating NaN compares as a tie with a number in this reducer.

| Ordered double inputs | `sum` | `avg` | `min` | `max` |
| --- | --- | --- | --- | --- |
| `[##NaN 1.0]` | NaN | NaN | NaN | NaN |
| `[1.0 ##NaN]` | NaN | NaN | 1.0 | 1.0 |
| `[##Inf ##-Inf]` | NaN | NaN | −∞ | +∞ |
| `[-0.0 0.0]` | +0.0 | +0.0 | −0.0 | −0.0 |
| `[0.0 -0.0]` | +0.0 | +0.0 | +0.0 | +0.0 |

**Variance, standard deviation and median.** These are local batch
operations. The Rust core must match the JVM reference before claiming
support. Keep them out of delegated fragments and partial aggregation.

- `variance` returns the population variance as a double. Compute `avg`
  first, then revisit the same contributions in encounter order. Sum the
  squared deviations from that mean and divide by the count, including
  for a singleton. `stddev` takes the square root of that result. Preserve
  both passes, including overflow in the mean and NaN propagation.
- `median` sorts with native `compare`. Return the middle value for odd
  counts. For even counts add the two middle values with native `+` and
  divide by two, preserving the result type and any arithmetic errors.
  For example, `[1 2]` yields the ratio `3/2`.

**Conformance.** For the same ordered fold, require the same type and
value or the same error. A query that uses an external source reports an
arithmetic error as `:query-source/arithmetic`, whether core or the
provider computed the aggregate. Compare floating results by bits after
canonicalizing NaNs. NaN payloads are immaterial. Infinity signs and zero
signs must match. When comparing different reduction orders, a workload
may declare a tolerance only for `sum` and `avg` over floating inputs and
only when both results are finite and nonzero. There is no universal error
bound. Counts, extrema and reductions over exact inputs stay exact.

Tolerance is for comparing independent numerical runs. It never authorizes
a rewrite, a partial merge or delegation. Each must preserve the reference
result for the established order or prove order independence.
For example, let `M` be the largest finite double. The left fold of
`[M -M -M]` gives `-M`, while summing the last two values first produces
negative infinity. This change fails conformance. Use the reference fold
when a plan cannot preserve the required behavior. The JVM parallel grouped
reducer currently merges rounded subtotals and can fail this overflow case.

The [shared test vectors](../test/data/numeric-aggregates.edn) specify
ordered inputs and typed results for all three implementations. The
[JVM tests](../test/datalevin/query/numeric_aggregate_test.clj) use query
inputs so they can cover NaNs despite the [storage limits](limits.md).

### Compiled row expressions

For a large fused hash aggregate, the JVM can compile the filters and
arithmetic bindings into one function shared by the scan workers. In
`(d/explain {:run? true} query db)`, look for `:row-execution :jvm`
under `:fused-aggregation`. Grouping and aggregation use the same reducers
as the ordinary scan.

When the plan also reports `:direct-updates true`, the compiled function
passes double values directly to the group's sums and averages. This
requires at least one computed aggregate input, double inputs for every
sum and average, and group keys already present in the scan row. The
function runs all filters before looking up or changing the group.

For these plans, `:primitive-inputs` counts projected double columns
decoded into reusable cells private to each worker. Group keys keep
their ordinary representation so that later rows cannot change them.
An unexpected encoding goes through the ordinary value decoder.

This path supports binary `+`, `-` and `*` on longs and doubles, including
nested expressions, and `<`, `<=`, `>` and `>=` on two longs, two doubles
or two strings. Unsupported expressions keep the ordinary evaluator.
If a row has an unexpected input type, the evaluator handles that row
before the aggregate sees it.

### Native EAV materialization

Eligible fused aggregate scans automatically choose full or selective native
materialization once per execution. Both collect the required EAV attributes
with one JNI advance per entity. Selective mode reconstructs only matching
values and uses a reusable native handle with fewer JNI arguments.

The planner estimates the entity population's row width from at most eight
entities spread across the scan's anchor population. It counts their stored EAV
values without materializing all their payloads and uses the smallest observed
width as a conservative estimate. This counts cardinality-many values too,
because they contribute to full materialization cost. Unrelated or unused
schema attributes do not inflate the estimate.

The cost rule chooses selective mode when the estimate is at least
12 stored values and the query requests fewer than half of them. Denser
projections use full mode. The estimate is recomputed for each execution,
including prepared queries.

`explain` reports the decision under `:fused-aggregation :eav-materialization`,
including `:mode`, `:requested-attributes`, `:estimated-row-values`, and
`:sampled-entities`. Native availability and DBI codecs can retain the ordinary
reader instead.

For diagnostic comparisons, bind `datalevin.storage.scan/*selective-materialization?*`
to `true` or `false` to force selective or full mode. The startup property
`-Ddatalevin.eav.selective-materialization=auto` is the default; `true` and
`false` force either mode. It is read when the storage scan namespace loads.
For remote databases, configure the server JVM; a client's binding does not
cross the network. Disable the query result cache and consume complete results
when comparing timings so that both runs execute the scan.

Projected fused scans also reuse decoded values for eligible string columns.
The planner admits a column when its distinct AVE key count is at most 4,096
and its first encoded value is a short inline string. The complete encoded
key must fit in 24 bytes, allowing up to 17 UTF-8 payload bytes in the normal
EAV encoding. Eligibility metadata uses the existing attribute-invalidated
index cache; decoded strings belong to a fresh dictionary for each scan.

Each dictionary owns copies of the complete encoded keys as primitive words,
so borrowed native buffers can be reused safely. A miss uses the ordinary
decoder. An unsupported, long, or giant value retires that column's dictionary;
growth beyond the estimated cardinality remains bounded and repeated overflow
misses retire it too. When all dictionaries retire, the scan resumes its
ordinary projected decoding loop. These checks preserve decoding, predicate,
and grouping semantics when the advisory metadata does not describe every row.

`explain` reports eligible columns and capacities under
`:fused-aggregation :string-value-cache`. For diagnostic comparisons, bind
`datalevin.storage.scan/*cache-string-values?*` to `false`. This binding applies
where the query executes, including the server JVM for remote queries.

### Adaptive unordered limits

A finite unordered relation query can also avoid producing every source match
when its driving operation exposes a resumable access path, such as an
optimizer-selected `idoc-match`, `fulltext`, `vec-neighbors`, or
`embedding-neighbors`. Unlike ordered limit push-down, this execution mode does
not require or provide an ordering property.

The root query retains `:offset + :limit` as its required output count while
the access source is read in bounded batches. The remaining joins and filters
run on each batch, and offset is applied only after enough distinct final
tuples survive. The optimizer estimates how many source candidates those
clauses may discard and can resume the source to fetch more.

This path competes with the conventional plan in the cost model. Queries
without a finite limit and query shapes that cannot safely preserve their
semantics under batching continue to use conventional execution. Adaptive
execution also retains the conventional plan as a fallback if candidate work
reaches its safety budget.

The general access-method contract, property propagation rules, correlated
access scheduling, and bounded alternative search are described in
[Property-Aware Access Planning](access-planning.md).

### Bounded access-path sampling

Sampling an access alternative must not cost more than the plan choice could
save. When the conventional root has a complete cost estimate, that cost is a
shared planning-sample budget across all access alternatives. Before opening an
access cursor, the optimizer projects the work of the reachable indexed joins
from catalog counts. It rejects an over-budget alternative without reading its
speculative tuples. During sampling, the same budget is checked before each
materialized expansion; rejected work is reported as
`:unavailable-reason :sample-work-budget` and under
`:estimate :sampling-abort` in `explain`.

A terminal EAV expansion sometimes needs no sample relation at all. If the
entity and value are both projected, their pair proves distinct result rows,
there are no later indexed joins, and the remaining residual predicates are
safe to sample, Datalevin sums the actual sample's indexed fanouts instead of
materializing the expanded values. Duplicate input sample rows retain their
weight, and the count is capped by the remaining work budget. The corresponding
join stage appears in `explain` with `:sampling :counted`.

### Merge scan

For star-like attributes, we utilize an idea similar to pivot scan [2], which
returns multiple attribute values with a single index scan using `:eav` index.
This single scan takes a list of entity IDs, an ordered list of attributes
needed, and corresponding predicates for each attribute, to produce a relation.
This avoids performing joins within the same entity class to obtain the same
relation. The bulk of query execution time is spent on this operation.

The input list of entity IDs may come from a search on `:ave` index that returns
an entity ID list, a set of linking references from a relation produced
in the previous step, or the reverse references from the previous step, and so
on.

The implementation sorts the input entity IDs and requested attributes, then
uses one EAV cursor to obtain all requested values for each entity. Attribute
prefix setup, cursor positioning, and predicate dispatch are shared by the
fused operation. Consequently, the cost model charges the first output value at
full price and, by default, each additional output value at only 15 percent of
that price. Residual value predicates and equality checks against columns
already in the input tuple are evaluated during the scan, before rejected rows
are materialized.

Within a chunk, adjacent tuples for the same entity can share the result
of a constant or index range check on one scalar attribute. This includes
missing values and failed checks, even for disjoint ranges. Every matching
input tuple still contributes a row. A residual predicate or comparison
against another input column prevents reuse of a failed check.

Presence-only EAV checks and exact AVE membership checks have narrower native
loops. Their invariant key portion is encoded once per chunk, and repeated
adjacent entity IDs, values, or value/entity pairs reuse the preceding probe
result. These paths preserve every matching input tuple, including duplicate
payload rows, while avoiding retrieval of values that the query does not need.

### Reference membership during projection

An eligible scalar merge scan can combine an equality filter on a referenced
entity with a comparison of strings on the source entity. For example, a
query can compare a line item's receipt and commit dates and require the
order to be finalized. If the estimated candidate count exceeds the size of
the equality filter's posting list, the optimizer can build a bitmap of
matching orders from AVE.

As the EAV cursor reads each candidate, it buffers the encoded strings, checks
the reference against the bitmap, then decodes and compares the strings for
matching references. The bitmap and projection use the same read snapshot.
Execution rechecks the posting count and schema revision before using this
path and runs the ordinary steps if the check fails.

### Provenance-aware EAV gathering

An indexed expansion can already prove one of the facts that a following merge
scan would otherwise read again. For example, after expanding memberships by a
bound person through AVE, gathering the membership's other properties does not
need to verify the person attribute a second time. Reverse-reference and
value-equality link steps, as well as compatible fused `or-join` expansions,
therefore attach provenance that identifies the produced entity column, the
proven attribute, and the input value column.

When the immediately following base scan is fused into that expansion, the
planner removes the redundant EAV attribute only if all three parts of the
proof match. An attribute with a residual predicate is never removed. The
proof is deliberately local to the preceding operator, so it cannot survive an
intervening operation that might change either column. If every attribute in a
degenerate duplicate-pattern scan would be removed, one physical check is
retained because a merge scan must still have an attribute to scan.

The same physical rewrite avoids carrying values needed only by a local range
or predicate. The planner first determines which variables must survive for
the result, a downstream join or clause, an entity or link binding, or another
occurrence of the variable. A value outside that set is still read and tested
inside the fused EAV scan, but it is not appended to every output tuple. Base
samples continue to materialize all logical values, and the cost model retains
the original attributes and variable count. Consequently, this narrower
runtime tuple does not perturb sampling, join enumeration, or existing plan
selection.

Removing a tuple-dependent equality check could otherwise enable the
repeated-entity output cache. The planner explicitly keeps that cache disabled,
preserving the previous no-cache execution mode. Duplicate entity IDs are
safely rescanned rather than incorrectly reusing a result produced for a
different input tuple. This optimization uses the existing AVE expansion and
EAV cursor; it neither creates nor requires a composite index or schema change.

### Deferred EAV attribute groups

Fusing attributes is usually cheaper than issuing independent EAV scans, but it
can be wasteful when a large entity relation is about to be reduced by a hash
join. The optimizer therefore builds a guarded alternative in which eligible
attributes become dependency nodes in the component plan. It groups them by
owning entity and by role: projection-only attributes form one group and local
filters form another. An attribute is movable only when it is not
cardinality-many, has a non-placeholder binding variable, has no literal
value, and that variable is not a connection key between entity nodes.

The eager plan is built first. Deferred placement is considered only when that
plan contains a hash join, and attributes already placed after a hash join are
removed from consideration. To keep the additional state space bounded, the
alternative preserves the eager plan's entity join order and searches only the
legal positions of at most four attribute groups in a component of at most ten
entity-plus-group nodes. Thus the search answers a global question--whether the
smaller downstream scan repays the loss of fusion--without reopening the much
larger join-order search.

Before expanding those states, Datalevin computes an optimistic upper bound on
savings by pretending that every deferred scan is free. If even that bound is
less than five percent of the complete eager-plan cost, the eager plan wins
without further enumeration. Otherwise, the complete eager and deferred costs
are compared, and a deferred plan is selected only when a group actually lands
after a hash join and clears the same improvement margin.

`explain` exposes the decision under `:attribute-group-planning`, including
each group's owner, role, attributes, variables, estimated selectivity, the
evaluated alternative costs, and the selected strategy. A search rejected by
the early guard instead reports `:reason :insufficient-potential-savings` and
its optimistic savings bound.

### Query graph simplification

Since star-like attributes are already handled by merge scan, the optimizer
works mainly on the simplified graph that consists of stars and the links
between them [4] [11] [13], this significantly reduces the size of optimizer
search space.

### Cost based query optimizer

We built a Selinger style cost-based query optimizer that uses dynamic
programming for query planning [14]. Instead of considering all possible
combinations of join orders, the plan enumeration is based on connected
components of the query graph. Each connected component has its own plan and its
own execution sequence. Multiple connected components are processed
concurrently. The resulting relations are joined afterwards, and the order of
which is based on result size.

### Left-deep join tree

Our planner generates left-deep join trees, which may not be optimal, but
work well for our simplified query graph, since stars are already turned into
meta nodes and mostly chains remain. This also reduces the cost of cost
estimation, which dominates the cost of planning. The impact of the loss of
search space is relatively small, compared with the impact of inaccuracy in
cardinality estimation. [7]

We do not consider bushy join trees, as our join methods are mainly based on
scanning indices, so a base relation is needed for each join. Since we
also count in base relations, the size estimation obtained there is quite
accurate, so we want to leverage that accuracy by keeping at least one base
relation in each join.

### Join methods (new)

Currently, we consider seven join methods. For two sets of where clauses
involving two classes of entities respectively, e.g. `?e` and `?f`, we currently
consider the following cases.

#### Forward references `:ref`

Given `[?e :a/ref ?f]`, a forward reference supplies the target entity ID
`?f` directly. The engine can then merge scan the attributes needed from
those entities.

#### Reverse references `:_ref`

Starting from `?f`, the reverse reference looks up `(:a/ref, ?f)` in the
AVE index to find each entity `?e` that points to it.

#### Value equality join `:val-eq`

When `?e` and `?f` share an attribute value, the engine can look up that
value under the target attribute in the AVE index to find matching entity IDs.

The above two methods are essentially nested loop joins using `AVE` index. They
scan for a list of entity IDs, and other attribute values then need to be merge
scanned to obtain a full relation.

#### Hash join `:hash-join`

An alternative to reverse references and value equality joins is hash join. Our
hash join operator chooses build side vs. probe side based on actual input
relation sizes, so it is more flexible and handles size estimation inaccuracy
more robustly.

The graph planner uses a minimum-input guard before considering a hash join,
then compares it with the indexed-link alternative by cost. Hash-join costing
uses the larger of its input-work estimate and an output-materialization
estimate based on predicted result cardinality and tuple width. This makes a
high-fanout join expensive when allocating and copying its output dominates,
without double-charging ordinary output already covered by the historical
input coefficient.

For access-source fragments, the property memo can retain both an ordered
index-join alternative and an unordered hash-join alternative for the same
logical subset. Index joins preserve outer order when their operator contract
says so; hash joins discard ordering and resumability. An alternative is
removed only when another has no greater cost and size while providing a
superset of its physical properties.

For reverse reference type of hash join, we implement a form of sideway
information passing (SIP) using a bitmap [15] to pre-filter target relation.

##### Batched hash-target lookups

Suppose the left input supplies a few movie IDs and the target selects cast
rows with a particular role. Scanning all cast rows with that role can cost
more than reading the postings for those movies and checking the role on the
matching entities. For eligible shared scalar reference or long keys, the
planner makes the posting lookup available. Execution examines the actual
input keys and prices their posting lengths. A few keys with very long
postings can still make the filtered target scan cheaper.

Only the lookup keys are deduplicated. The hash join uses the original input
rows and checks the shared columns, preserving duplicate matches and any
additional equality conditions. For the batched target path, a running
`explain` records `:used?`, input and target row counts, and fallback reasons
such as `:dense-domain` or `:input-limit` under `:batched-hash-targets`.

##### Reusable-domain SIP

The ordinary reverse-reference SIP bitmap is built from the hash join's full
left input. That may be too late when an earlier `or-join` produced a small
domain and an intervening AVE expansion multiplied it into a much larger
relation. For a later value-equality hash join, the optimizer can connect that
earlier domain directly to the target scan instead.

The producer must be a fused `or-join` whose first free variable is a reference
value used by the later hash-join input. The target must scan a reference
attribute for the same value, and both hash-join inputs must clear the normal
minimum-size guard. The `or-join` records the distinct integer domain in a
bitmap before beginning its AVE expansion. This allows the target scan to start
with the domain filter while the expanded input is still flowing through the
pipeline.

At runtime, SIP is used only when the actual domain is non-empty and is
sufficiently smaller than both estimated hash-join inputs. A small domain
on the target's initial scan becomes exact single-value index ranges; a larger
one becomes a bounded range plus a bitmap predicate. If the target attribute is
already part of a fused merge scan, the bitmap predicate is attached directly
to that attribute. If the runtime guard fails, execution uses the normal hash
join. One captured domain is assigned to at most one later consumer. `explain`
identifies the annotated operators as `reusable-domain SIP` and reports the
domain variable, primary join variable, target attribute, actual domain size,
input sizes, and decision under `:reusable-sip-domains`.

#### Indexed semi-join `:semi-join`

When the target of an indexed join is used only to test existence, producing
all of its bindings can multiply the left relation without changing the query
result. For example:

```clojure
[:find ?title
 :where
 [?t :title/name ?title]
 [?credit :credit/title ?t]
 [?credit :credit/role :actor]]
```

If `?credit` has no other graph connection and is not otherwise required, the
last two patterns mean "a matching credit exists." An indexed semi-join emits
each matching input tuple once instead of emitting one tuple per credit.

The optimizer recognizes this conservatively. The target must be a degree-one
leaf connected by `:ref`, `:_ref`, or `:val-eq`, with exactly one incoming graph
link. None of the columns introduced by the target may be required by `:find`,
`:with`, input relations, late clauses, planned `not-join` clauses, or another
database source. The estimated ordinary join result must also be larger than
the input, otherwise avoiding fanout is not expected to pay for the seen-set
work. Projecting `?credit` in the example therefore selects a normal join.

Execution runs the normal indexed link and merge-scan steps into a set of
matching left prefixes, then filters the original left tuples through that set.
The right-side bindings and duplicate matches are never materialized as output.
`explain` identifies this step as `Semi-join by indexed link scan.` The variables
required outside each source graph are included in the plan-cache key, so a
plan for an existence-only query cannot be reused for a query that projects the
same target.

The leaf check is available during join enumeration. After ordering, the
planner can also collapse a terminal indexed link and its scalar filters
when the new bindings are private and expansion would multiply the input.

For a scalar extrema query, a private chain can serve as an existence test.
For example, a title contributes to a minimum only if it has a credit whose
referenced person passes a filter. One such credit suffices. The planner can
compare testing that chain late, testing it earlier once the correlation key
is bound, or scanning the qualifying keys. The selected site and alternatives
appear under `:witness-semijoin`. When the late site wins, the engine still uses a
semijoin there, so each matching input tuple is emitted once.

Another way to avoid repeated postings in a `min` or `max` query is to
project and deduplicate the live columns before a reverse expansion. If the
rest of the query uses both movie and owner, the distinct key must include
both. A bounded sample estimates how much repeated posting work this would
save. An admitted projection appears under `:live-projection`.

#### Or-join `:or-join`

When an `or-join` clause connects a bound variable to a free variable, one or
more join links can be created: the free variable may be a value
in some triple patterns, the entities of these patterns can now be joined with
the entity of the bound variable. We first perform the `or-join` operation
to get a relation, then join with these pattern relations. This join also
benefits from a form of SIP by passing in bound values to `or-join` operation.
Value-filtering shapes may first undergo the
[equality-disjunction pattern push-down](#equality-disjunction-pattern-push-down),
which exposes branch target values directly to indexed pattern lookup.

The choice of these join methods in the query plan and their ordering is
determined by the optimizer based on its cost estimation.

#### Not-join `:not-join` (easy cases)

For a restricted class of `not-join` clauses, we can plan an anti-join step
instead of always deferring evaluation to the late clause stage. The currently
optimized shape is conservative: explicit `not-join` join variables, pattern
bodies only, and a single source. When those join variables become bound in a
single plan component, the planner inserts an anti-join filter step directly in
that component.

This allows negative filtering to happen earlier than full late-clause
evaluation in common cases and can reduce intermediate relation sizes before
subsequent work. Clauses outside these conditions (e.g. nested complex clauses,
cross-source shapes, or ambiguous binding points) still fall back to late
resolution.

Both planned and late `not-join` execution physically project the outer input
to the declared join keys and deduplicate those keys before resolving the
negative body. The negative result is projected and deduplicated the same way
before subtraction. Subtraction builds a set of the rejected keys and retains
every surviving outer tuple, including duplicates.

For eligible read-only plans, the planner compares sites where all join keys
are available. A bounded sample estimates the work of the existence check and
the fraction of rows that survive it. The planner adds the estimated work
before the check, the check itself, and the remaining work for the survivors.
If the sample is too thin or the budget runs out, the check stays late.

##### Reusable indexed prefix

A correlated `not-join` may declare several join variables even though the
first part of its body depends on only a much smaller anchor key. Resolving the
whole negative body for every distinct full key then repeats the same indexed
walk. Datalevin can decorrelate a contiguous prefix of at least two connected
EAV patterns, evaluate it once per distinct anchor, and join the prefix result
back to the complete outer keys before resolving the residual clauses.

Eligibility is conservative. The prefix must start from a non-empty strict
subset of the declared join variables, produce at least one other declared
join variable, and leave a residual clause whose semantics still depend on the
complete key. It requires the searchable implicit source and is disabled for
incremental delta evaluation. The specialization runs only when there are at
least 16 distinct full outer keys per distinct anchor key; otherwise ordinary
`not-join` resolution is cheaper and remains the fallback. Both paths finally
project and deduplicate the declared keys before subtracting them from the
original outer relation.

For a correlated inequality, many outer threshold values can share the same
work. Suppose a `not-join` rejects an offer when a cheaper offer exists for
the same part and market. Computing the minimum qualifying price once per
(part, market) lets execution test each outer price against that minimum.
The strictness of the inequality and the complete outer key are preserved.
This requires the threshold to be used only in the recognized comparison.
A running `explain` reports `:strategy :grouped-extremum` under
`:existence-witness-plans` when this path is used.

### Directional join result size estimation (new)

Consider `[?credit :credit/movie ?movie]`. Starting with a credit and a
scalar reference gives at most one movie to check. Starting with a movie
can expand to thousands of credits before a role filter removes any.
The final matching pairs are the same, but the index work and intermediate
row counts depend on direction. The planner prices the expansion and the
filters separately.

For a scalar reference into a range-filtered entity, the fraction of target
entities in the range may differ from the fraction of incoming references
that reach them. On eligible base or one-link prefixes, the planner counts
postings for qualifying target IDs. A complete enumeration gives their
posting mass directly. A partial sample is scaled only when several sampled
IDs have hits. A bounded prefix sample can also justify moving a scalar
filter earlier once all of its inputs are bound. For independent reverse
expansions from the same parent, the planner can reprice moving a final
point-filtered branch first, where it may reduce the work of its siblings.

When two join inputs share more equality variables than the graph link chosen
to connect them, estimating from that primary link alone can greatly
overestimate the result. Datalevin recognizes the additional common keys from
the two input schemas and reduces the estimate for each one. It deliberately
uses the square root of the key attribute's observed domain cardinality rather
than the full independence formula: graph attributes are often correlated, so
the damped correction captures the extra equality constraint without assuming
independent distributions. The corrected output estimate is also used when
comparing an indexed link with its hash-join alternative.

### Direct counting for result size estimation (new)

The same AVE index answers two planning questions. Counting the entries in
an attribute range gives the number of rows available to a base scan before
residual predicates. Counting the postings for one attribute and one bound
value gives the exact fanout for that key. The B+tree maintains subtree
counts during writes, so range counts take O(log n) time. During join
planning, the individual posting counts are exact for the keys examined.
The uncertainty comes from how well those keys represent the join input.

For an `or-join` link sample, the planner resolves the `or-join` relation but
does not materialize the final AVE join just to measure its size. It sums the
exact target-attribute fanout for each matched free-variable value instead,
caching fanout within the estimate. This preserves the multiplicity of both
input and `or-join` tuples while avoiding potentially large estimate-only tuple
products. A planning component also reuses the resolved `or-join` build across
outgoing target attributes. The short-lived cache uses input-list identity, not
the mutable list's content hash, together with an immutable link description.

A zero returned by counted-index metadata is verified against the actual EAV
or AVE range before it is allowed to short-circuit the query. If the range is
populated, the optimizer substitutes a conservative non-empty size and stays on
the sampled planning path. This keeps a fast but stale metadata zero from being
treated as a correctness proof that the result is empty.

### Query specific sampling (new)

We use sampling to estimate join result size. To ensure samples are specific to
the query and data distribution, sampling executes the same base scans,
predicates, and directional links being considered by the planner. Similar to
counting, online sampling takes advantage of rank operations on the counted KV
indexes.

For a single predicate on a candidate root, let `N` be the index count before
filtering and let `k` of the `n` sampled inputs survive. When the sample
covers only part of the population, the planner estimates
`ceil(N × (k + 0.5) / (n + 1))`. For example, zero survivors among 1,000
inputs sampled from 200,000 yields an estimate of 100. This estimate prices
the root scan. Query execution still evaluates the predicate for every
candidate row.

For a reverse-reference or equal-value link, the planner counts the target
rows reached by each sampled input. The same lookups give both the mean
fanout across all inputs and the fraction of inputs with a match. For an
ordinary full pass over the sample, the planner takes the larger of the
observed mean and the attribute-wide mean fanout per matching key multiplied
by a one-sided 95% Wilson upper bound on the match fraction. This gives rare
matches some weight even when the sample misses them.

The same edge can see different key distributions in different join orders.
The planner records which step supplied the key column and retains earlier
measurements when a different producer supplies a new one. A known producer
can recover its own ratio. When a new or unknown producer would inherit a
discount based on someone else's sample, the planner uses the guarded ratio
(the largest of the observed mean, storage default and fallback floor).
Repeated keys in a sample retain their multiplicity, even when they share
one posting lookup.

A sampled root with a merge filter also has a work limit. The planner
shuffles a large input sample, tests it in batches of 64, and stops after a
batch brings the number of surviving rows to 256 or exhausts the input.
The yield uses the number of rows actually inspected as its denominator.

A unique target attribute has at most one matching entity per value, so the
fanout floor determines its guarded estimate without probing the source sample.
For a local database, a caller that already knows a non-unique attribute's
maximum degree can supply it in the connection's runtime options. For example,
given a verified bound of four matches per value of `:credit/movie` at
transaction 149 in the database being opened, pass:

```clojure
{:runtime-opts {:sample-fanout-bounds {:max-tx 149
                                     :attributes {:credit/movie 4}}}}
```

Use a proven upper bound or an exact maximum from that database revision.
A maximum seen in a sample can underestimate the true maximum. On fresh plans
the planner uses supplied integer bounds from zero to four after checking the
committed revision. If the entire degree range lies below or at the floor,
the estimate is exact immediately. Otherwise, at 32 and 128 distinct sample
positions it can stop when the finite-population confidence interval for the
guarded mean fits within 10% of the current estimate (5% error budget per
summary). The fallback counts all available positions. Writes expire supplied
bounds, and fully materialized inputs retain their exact fanout counts.

Sampling itself is also subject to dominance checks. If a connected component
already contains an exact one-row anchor, an unbound, cardinality-one node whose
attributes are used only for projection cannot provide a better root. Datalevin
therefore defers that node's speculative global value sample while retaining
its catalog count and its normal place in join enumeration. An attribute used
by a predicate, join, or late clause is not eligible, because its sample can
still change selectivity or ordering decisions. Deferred roots are listed by
source under `:deferred-base-samples` in `explain`.

### Selective fanout probes

Most join candidates need only one-hop evidence. Two local checks address
cases where that evidence can miss expensive work.

* **A chain of three entities.** A selective root may reach children whose
  own children are unusually numerous. If the leading plan ends in two
  reverse-reference expansions and a retained order finishes with a forward
  reference, the planner can compare them with up to eight two-hop walks.
  Each walk selects a root and one of its children, then weights the final
  posting count by the root population and the first fanout. All eight must
  clear the cost threshold, including the probe allowance, to switch orders.
  A missing match or a failed check keeps the incumbent. The query shares a
  single probe budget of at most 33 index operations across branches.
  The local runtime option `:terminal-join-probe?` defaults to true.
* **Two expansions from the same parent.** Two child relations can share a
  parent and a second join key. A single popular parent can generate many
  candidate pairs before the second equality filters them. For an eligible
  sampled parent filter, the planner inspects evenly spaced posting ranks
  from each child index. It checks distinct parent IDs against the filter
  and counts both posting lists. If the observed pair work is expensive
  enough to warrant more reads, the separate posting totals give lower
  bounds for the first expansions. The pair count prices the work done
  before the second equality is tested. The local runtime
  option `:fanout-overlap-probe?` defaults to true.

There is also a case where the planner can skip a probe entirely. In a
two-entity component joined by a single reference, starting from the child
gives a complete forward order. If even the cheapest possible reverse
expansion and any eligible hash alternative cost strictly more, measuring
reverse fanout cannot change the winner. A cost tie keeps both orders.

### Join-order search budget

The planner extends connected prefixes one node at a time. It prepares each
target's scan costs, the links for each directed pair, and the target-side
conditions for a leaf semi-join once per component. Whether the current prefix
already supplies a required column is still checked for that prefix.

For components with at most 64 nodes and 64 directed edges, each node has
an incoming and an outgoing edge mask. The planner takes the union of the
prefix's outgoing edges and removes all edges whose targets are already in
the prefix. It visits the set bits in the original edge order. Larger graphs
use explicit membership checks. Both paths enforce the same prerequisites.

Parallel links from the same source in the same prefix have identical
recency. The planner compares their costs, then estimated sizes, and keeps
the later link on a full tie. If a prefix already costs more than the best
candidate for the same extended search key, the planner skips pricing its
extension. Extending a prefix adds nonnegative cost. An equal-cost prefix
still gets considered because it can produce a smaller result.

The planner can also price a hash join without merging
the column layouts when the cost at the narrowest possible output (the input
width) equals the cost at the widest (the sum of both widths).

For a component with `n` nodes, once the number of orders in a layer exceeds
the smaller of `n × (n − 1)` and `plan-search-max`, the planner keeps the
lowest-cost order per set of joined nodes. If more than 128 remain after
this check, the next layer starts from the 32 cheapest.
Regular indexed, hash and semi-join choices get physical
steps and key provenance after this selection. If a pruned search has no
legal completion, the planner retries without the 128-to-32 reduction.

### Reusing a physical plan

For supported pushed predicates, the plan-cache key contains the expression
and its literal values. Repeated uses of the same `like` pattern can share
a plan, while a different pattern gets its own key. Callables whose behavior
depends on mutable state or dynamic bindings require fresh planning.
A cached plan retains the scan layout and sample sizes. Executable sample
and result rows belong to the read view that produced them and are cleared
before caching.

### Exact plan counts

`datalevin.query/count-plan` measures the actual number of tuples produced
by an optimizable native where-clause plan for offline experiments. For
example, if one person has two active credits, the following plan counts
both tuples. Projecting only `?person` with `d/q` would return that person
once. For a count in an application query, a Datalog `(count ?person)`
aggregate follows the usual `:find` and `:with` semantics.

```clojure
(datalevin.query/count-plan
  '[:find ?person ?credit
    :where [?credit :credit/person ?person]
           [?credit :credit/active 1]]
  db)
```

For an eligible terminal posting lookup, the engine can add its number of
qualifying matches to the count without emitting all the joined tuples.
A terminal hash join can count matches on the full shared key. If several
terminal branches depend only on keys already bound in the prefix, their
match counts can be multiplied per prefix row and summed. A zero on any
branch contributes zero, and repeated prefix rows keep their multiplicity.

The count planner compares probing the bound keys with scanning the target
and tabulating counts by key. For eligible branches the first execution
batch supplies actual distinct keys and sampled posting lengths to refine
that choice. These samples select the access method. The returned count
comes from executing it. [Count planner](../src/datalevin/query/optimizer/count.clj)

### Terminal projected-distinct collection

For a single planned component whose final answer consists only of ordinary
find variables, execution can feed the last operator directly into a
projection-aware distinct sink. Hidden proof columns are discarded as rows are
emitted, and reusable array lookups suppress duplicate projections before an
answer vector is allocated. The final spillable set is then created with the
exact distinct cardinality as its initial capacity.

This avoids retaining a complete proof relation and walking it again during
result collection. It is especially useful when a rule body has many proofs
for each head tuple. Queries with input relations, late clauses, aggregates,
pull or find expressions, `:with`, result maps, or multiple plan components
retain the ordinary materialize-and-collect path. Components that select
morsel-partitioned execution also retain that path until their worker-local
result sinks can be merged safely.

When selected, `explain` reports `:terminal-result-collection` with the
projected symbols, the number of rows emitted by the final operator, and the
number of distinct result rows.

A high-fanout two-step EAV composition receives a stronger compiler
specialization. For a shape equivalent to `[?x :left ?z]`, `[?z :right ?y]`
with terminal distinct projection `?x ?y`, the hidden join variable no longer
has to be carried through every proof tuple. The compiler materializes the two
binary relations and invokes the fused projected binary-composition operator.
It unions complete `?y` domains per `?x` and transfers its already-distinct
arrays directly to the terminal sink. A row-dependent equality (`:fidx`), more
than one merge attribute, a projected join key, or a non-terminal query retains
the normal EAV pipeline.

Admission uses retained planning-sample cardinalities when available and the
analyzed storage fanout otherwise. Materialization then supplies exact input,
domain, proof-pair, and memory costs before the dense operator is selected. The
target side uses one sequential full AVE scan when its complete attribute is
small relative to the materialized input; otherwise it scans only the distinct
bound entity IDs. Compact domains use dense machine-word bitmaps. Domains large
enough to benefit from compression use Roaring bitmaps, under the same bounded
memory guard.

For this specialization, `:terminal-result-collection` additionally contains
`:physical-operator`. It reports the target scan mode, bitmap representation,
source and target cardinalities, estimated and exact candidate-pair counts, and
the bitmap memory upper bound. `:input-tuples` remains the logical number of
proof candidates elided by the fused operator rather than the smaller number
of arrays delivered to the sink.

### Parallel processing

Our counting and sampling based query planning method does more work than
traditional statistics based methods at query time. Independent component
counts, samples, and plans are evaluated concurrently when the database is
read-only. Plans that cannot be partitioned use a bounded tuple pipeline, so
different steps can have tuples in flight at the same time.

The most expensive list-based storage operations additionally parallelize
inside an individual scan batch. This currently covers fused EAV merge scans,
EAV presence filtering, AVE filtering by a bound entity, and AVE filtering by
a value/entity pair. Inputs are divided into contiguous chunks and outputs are
concatenated in chunk order, preserving the serial result order. The calling
thread performs one chunk while the remaining chunks use the common fork-join
pool.

Participation is adaptive rather than a fixed worker count. It is bounded by
the number of available processors, currently available executor slots, and
the amount of useful work at a target of roughly 4,000 probes per participant.
Nested calls from a fork-join worker discount the occupied pool slot. A
single-core machine, a small input, an exhausted executor, or a write
transaction therefore remains serial.

A predicate used by a parallel EAV scan must also be safe to invoke
concurrently. Generated predicates carry a factory from which each chunk gets
an independent instance; immutable predicates may explicitly be marked
shareable. Predicate composition retains these factories when every child is
forkable. An opaque user predicate has no such proof, so its scan remains
serial. This makes storage-level parallelism available to normal Datalog plans
without introducing shared mutable predicate state.

Long linear scan segments use a single layer of parallelism instead. Within a
read-only component, the executor finds each maximal run of link and merge
steps. Every merge predicate in the run must be forkable, and no merge may
depend on a precomputed relation. A hash, semi-join, branch, access, or other
coordinating operator ends the run, but does not disqualify safe runs before or
after it. The intervening nonlinear spans retain bounded pipeline execution and
provide materialized inputs to the neighboring safe segments.

Once an input within a safe segment reaches 8,000 tuples with at least three
index steps remaining in that segment, the executor chooses a participant count
using a target of roughly 2,000 input tuples per participant, bounded by the
processor count and fork-join pool capacity. With multiple participants it
splits the input into 16 contiguous ranges per participant, up to the number of
input tuples. The caller and pool workers each claim the next available range
after finishing the previous one. This lets idle workers pick up more input
when ranges produce different numbers of join matches.

Each range traverses the remaining steps on one worker. List operators still
sort the range for the index order needed by each step. Storage-level chunking
is disabled during range execution to prevent nested parallelism. Results are
concatenated in input-range order, and per-step row counts are summed for
`explain`. A single participant uses the serial path.

Each selected boundary is reported under `:partitioned-execution` with the
segment bounds and step types, the runtime split point, input row count,
participant count (`:partitions`), range count (`:ranges`), and adjacent
nonlinear step types.
Non-forkable predicates and writes retain their existing serial or pipelined
execution path.

### Multiple stage clause resolution

In addition to patterns and single variable predicates, Datalevin supports
complex clauses, such as `and`, `or`, `not`, `not-join`, multi-variable
predicates, function bindings, as well as rules. We are gradually expanding the
coverage of the optimizer to handle more clause types. Right now, `or-join`
and easy-case `not-join` are optimized into the query plan. Other complex
clauses are deferred as late clauses until the index access plan has produced
intermediate results.

Late clauses are ordered during planning by variable dependencies. The planner
starts with variables bound by query inputs and by the planned index access
components, then repeatedly chooses the earliest late clause whose required
variables are available. Deferred patterns and function bindings can make new
variables available to later late clauses, which avoids running predicates or
dependent clauses before their inputs are bound. The ordering is stable among
clauses that are ready at the same time, and clauses whose dependencies cannot
be satisfied are left in their original order so normal validation errors remain
clear. The planned order is visible in `explain` under `:late-clauses`.

Direct `and` branches of a late `or-join` receive an additional dynamic ordering
step. Within each contiguous run of ready, fixed-attribute data patterns, the
resolver chooses the cheapest indexed pattern using the bindings produced so
far. Very small bound sets use exact index fanout counts; larger sets use a
bounded probe-count estimate so planning does not repeat the scan's work.
Predicates, functions, and other clause forms remain ordering barriers. When a
branch pattern moves ahead of source order, `explain` records the alternatives
and selected pattern under `:late-or-join-branch-decisions`.

Late work also participates in physical-plan costing. Predicates and function
bindings are charged per estimated input row. Patterns, `or` clauses, and rules
may expand cardinality rather than merely filter it; when a non-correlated
access path has a real planning sample with positive residual output, Datalevin
extrapolates that observed yield to the complete access range. The conventional
alternative is then costed with the larger of its own planned cardinality and
the sampled expansion. Heuristic estimates and zero-output samples are not
used for this upward correction. `explain` reports the correction as a
`:sampled-late-expansion` stage in the conventional alternative's cost
breakdown.

Rules are resolved by the rule engine when their rule clauses are reached; see
[rules](rules.md) for details of the rule engine.

## Runtime UDFs in Queries

Datalevin query supports a `udf` function for runtime-resolved user-defined
functions. Query UDFs are resolved against the runtime registry attached to the
current DB value.

`udf` accepts:

* an installed ident whose entity stores `:db/udf`
* an inline descriptor map
* a registered id keyword when that id is unambiguous in the registry

Query UDF descriptors use `:udf/kind :query-fn`. Predicate UDFs use
`:udf/kind :predicate`. Descriptor maps support only `:udf/lang`, `:udf/kind`,
`:udf/id`, and optional scalar `:udf/version`; unsupported keys are rejected.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.udf :as udf])

(def descriptor {:udf/lang :java
                 :udf/kind :query-fn
                 :udf/id   :normalize-email})

(def registry
  (doto (udf/create-registry)
    (udf/register! descriptor clojure.string/lower-case)))

(def conn
  (d/create-conn
    "/tmp/query-udf"
    {:user/email {:db/valueType :db.type/string}}
    {:runtime-opts {:udf-registry registry}}))

(d/transact! conn [{:db/ident :normalize-email
                    :db/udf   descriptor}
                   {:db/id 1 :user/email "A@B.COM"}])

;; installed ident
(d/q '[:find ?email .
       :in $
       :where
       [?e :user/email ?raw]
       [(udf :normalize-email ?raw) ?email]]
     @conn)

;; inline descriptor
(d/q '[:find ?email .
       :in $ ?descriptor
       :where
       [?e :user/email ?raw]
       [(udf ?descriptor ?raw) ?email]]
     @conn
     descriptor)
```

The runtime registry is transient; only `:db/udf` descriptors are persisted.
Query result caching tracks the registry generation, so updating a registered
UDF takes effect on subsequent queries.

In client/server mode, remote `:q` and `:explain` requests use a server-safe
resolver. They can call built-in query functions, registered/installed UDFs, and
sandboxed `inter-fn` values supplied as query inputs, but they do not resolve
arbitrary fully qualified Clojure symbols, reflective dot forms, or raw function
values supplied by the client.

## Nested Queries and Derived Relations

The built-in `q` function runs a nested Datalog query. When its result is bound
with a relation binding, the result becomes a derived relation whose columns
can be joined and aggregated by the containing query:

```clojure
(d/q '[:find (sum ?w) .
       :where
       [(q [:find ?key (count ?left-row)
            :where [?left-row :left/key ?key]]
           $)
        [[?key ?wl]]]
       [(q [:find ?key (count ?right-row)
            :where [?right-row :right/key ?key]]
           $)
        [[?key ?wr]]]
       [(* ?wl ?wr) ?w]]
     db)
```

Variables inside a nested query are locally scoped. The output binding maps
the nested query's result columns positionally to variables in the containing
query. An uncorrelated nested query, whose inputs contain no outer logic
variables, is evaluated once and materialized before it is joined with other
relations. A nested query that receives outer logic variables is correlated and
may be evaluated once per input tuple.

Federated queries can bind a grouped subquery as a relation in the outer
`:where` clause. Pass the source handles as the subquery's only arguments and
bind each output column to a distinct variable. The inner query can group
flat fact patterns and scalar calculations with `sum`, `count`,
`count-distinct`, or `avg`. Its `:with` variables participate in aggregate
multiplicity. The grouped rows and the outer joins share the source sessions
and retained-memory budget. The public result quota applies to the final
answer. This form currently requires an inner query without `:having`,
ordering or a result window.

## Benchmarks

We conducted several benchmarks to test Datalevin query engine.

### Datascript Benchmark

A benchmark developed in Datascript is performed. The speedup compared
with the original Datascript engine is substantial. The details can be found
[here](../benchmarks/datascript-bench). Queries in this benchmarks are simple
and often do not involve more than one relation.

### Join Order Benchmark (JOB)

The join order benchmark (JOB) [8] for SQL contains 113 complex queries that
stresses the optimizer. We ported these queries to Datalog and compared with
PostgreSQL and SQLite [here](../benchmarks/JOB-bench). The query execution time
of Datalevin are more consistent and much better (2X and more) on average than
PostgreSQL and SQLite, due to better query plans produced in Datalevin.

### LDBC SNB Benchmark

[LDBC SNB](../benchmarks/LDBC-SNB-bench) is an industry standard benchmark for graph
databases [3], where Datalevin compares favorably with neo4j. For Short
Interactive queries, Datalevin is orders of magnitude faster, while often faster
in Complex Interactive queries, with a couple of exceptions.

### Math Genealogy Benchmark

This [Datalog benchmark](../benchmarks/math-bench) [10] tests Datalog rules
evaluation performance. We compared with Datascript and Datomic, where Datalevin
is much faster. For recursive rules in particular, Datalevin is several orders
of magnitude faster, due to start of the art Datalog [rule engine
implementation](rules.md).

## Remark

The more granular and redundant storage format of triple stores brings some
challenges to query processing due to its greater demand on storage access, but
it also offer some opportunities to help with query processing.

We found that the opportunities lie precisely in the "Achilles Heel" of RDBMS
optimizer: cardinality estimation [6]. It is hard to have good cardinality
estimation in RDBMS because the data are stored in rows, so it becomes rather
expensive and complicated trying to unpack them to get attribute value
counts or to sample by rows [4]. On the other hand, it is cheap and
straightforward to count or sample elements directly in the already unpacked
indices of triple stores.

## Conclusion

Datalevin query engine stands on the shoulder of a half century of database
research to bring a new hope to triple stores. We have chosen to implement
simple and effective techniques that are consists with our goal of simplifying
data access, and we are also open for the future, e.g. explore learning based
techniques.

## Reference

[1] Aluç, G., Hartig, O., Özsu, M. T. and Daudjee, K. "Diversified Stress
Testing of RDF Data Management Systems". ISWC. 2014.

[2] Brodt, A., Schiller, O. and Mitschang, B. "Efficient resource attribute
retrieval in RDF triple stores." CIKM. 2011.

[3] Erling, O., et al. The LDBC Social Network Benchmark: Interactive Workload.
SIGMOD, 2015.

[4] Gubichev, A., and Neumann, T. "Exploiting the query structure for efficient
join ordering in SPARQL queries." EDBT. Vol. 14. 2014.

[5] Haas, P., and Swami, A. N. "Sampling-based selectivity estimation for joins
using augmented frequent value statistics." ICDE, 1995.

[6] Heimel, M., Markl V., and Murthy, K.. "A bayesian approach to estimating the
selectivity of conjunctive predicates." DBIS. 2009.

[7] Lan, H., Bao, Z. and Peng, Y.. "A survey on advancing the DBMS query
optimizer: cardinality estimation, cost model, and plan enumeration." Data
Science and Engineering, 2021

[8] Leis, V., et al. "How good are query optimizers, really?." VLDB Endowment
2015.

[9] Leis, V., et al. "Cardinality Estimation Done Right: Index-Based Join
Sampling." CIDR. 2017.

[10] D. Maier, et al. "Datalog: concepts, history, and outlook." In Declarative
Logic Programming: Theory, Systems, and Applications. 2018. 3-100.

[11] Meimaris, M., et al. "Extended characteristic sets: graph indexing for
SPARQL query optimization." ICDE. 2017.

[12] Moerkotte, G., and Neumann, T. "Dynamic programming strikes back."
SIGMOD. 2008.

[13] Neumann, T., and Moerkotte, G. "Characteristic sets: Accurate cardinality
estimation for RDF queries with multiple joins." ICDE. 2011.

[14] Selinger, P. Griffiths, et al. "Access path selection in a relational
database management system." SIGMOD. 1979.

[15] Zhao, H., et al. "I Can’t Believe It’s Not Yannakakis: Pragmatic Bitmap
Filters in Microsoft SQL Server.", CIDR, 2026.

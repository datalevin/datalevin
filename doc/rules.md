# Writing Datalog rules in Datalevin

A rule gives a name to a group of `:where` clauses. You can call it in a
[query](query.md), use it inside another rule, or let it call itself to
follow a chain of relationships.

- [Define and call a rule](#define-and-call-a-rule)
- [Combine rules](#combine-rules)
- [Follow a chain of dependencies](#recursive-rules)
- [Require an input from the caller](#required-inputs)
- [Group and count results](#aggregates-in-rule-heads)
- [Select one round or the whole history](#selecting-recursive-rounds)
- [Compute a running total](#running-totals)
- [Use an aggregate in the next round](#bounded-recursive-aggregation)

## Define and call a rule

Which tasks must finish before we can publish a release? Try these
examples in order in a Clojure REPL. We'll use a vector of facts as the
data source.

```clojure
(require '[datalevin.core :as d])

(def tasks
  [[1 :task/name "Publish"]
   [1 :task/needs 2]
   [1 :task/needs 3]
   [2 :task/name "Package"]
   [2 :task/needs 4]
   [2 :task/hours 4]
   [3 :task/name "Test"]
   [3 :task/needs 4]
   [3 :task/hours 4]
   [4 :task/name "Compile"]
   [4 :task/hours 1]])

(def direct
  '[[(needs ?task ?other)
     [?task :task/needs ?other]]])

(d/q '[:find ?name
       :in $ % ?id
       :where (needs ?id ?prerequisite)
              [?prerequisite :task/name ?name]]
     tasks direct 1)
;; => #{["Package"] ["Test"]}
```

- The **head**, `(needs ?task ?other)`, names the rule and declares its
  arguments. The **body**, `[?task :task/needs ?other]`, describes when
  the relationship holds. All clauses in a body must match.
- The query passes three inputs in the order given by `:in`. The source
  `$` gets `tasks`, the rules input `%` gets `direct`, and `?id` gets `1`.
  Quote the query and the rule definitions so Clojure treats them as data.
- The call `(needs ?id ?prerequisite)` matches arguments by position.
  It supplies `1` for `?task` and binds `?prerequisite` to each matching
  `?other`. The next pattern looks up the name of that task.

You can also supply a literal, leave either argument free, or use `_`
to ignore a value. To find everything that directly needs task 4, bind
the second argument.

```clojure
(d/q '[:find ?task :in $ % :where (needs ?task 4)] tasks direct)
;; => #{[2] [3]}
```

To use these rules with a database, pass `@conn` in place of `tasks`
and use your own entity IDs. Define `:task/needs` in your schema with
`{:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}`
so a task can depend on several others.

## Combine rules

If several queries need the task names, put the name lookup in a second
rule. Pass both definitions together as one vector through `%`.

```clojure
(def named
  (conj direct
        '[(prerequisite ?task ?name)
          (needs ?task ?other)
          [?other :task/name ?name]]))

(def prerequisites
  '[:find ?name
    :in $ % ?task
    :where (prerequisite ?task ?name)])

(d/q prerequisites tasks named 1)
;; => #{["Package"] ["Test"]}
```

The variable `?other` connects the two clauses inside `prerequisite`.
It stays local to that branch because it doesn't appear in the head.
You can use the same name in the calling query for a different value.

## Recursive rules

Packaging and testing both require compilation. To find prerequisites
at any depth, add a second **branch** to `needs`. Branches are alternative
ways to establish the same relationship.

```clojure
(def dependencies
  (conj named
        '[(needs ?task ?other)
          [?task :task/needs ?via]
          (needs ?via ?other)]))

(d/q prerequisites tasks dependencies 1)
;; => #{["Package"] ["Test"] ["Compile"]}

(d/q '[:find ?task :in $ % :where (needs ?task 4)]
     tasks dependencies)
;; => #{[1] [2] [3]}
```

The original branch handles a direct dependency. The new branch follows
one link to `?via`, then asks what `?via` needs. Both branches have the
same name and number of arguments. Each branch can use its own variable
names.

A rule returns each distinct combination of head values once. There
are two paths from Publish to Compile, but `(needs 1 4)` holds just once.
You can count the three distinct prerequisites in `:find` or use the
result [inside another rule](#aggregates-in-rule-heads).

```clojure
(d/q '[:find (count ?other) . :in $ % :where (needs 1 ?other)]
     tasks dependencies)
;; => 3
```

A cycle can make a task reachable from itself. Add a dependency from
Compile back to Publish to see this.

```clojure
(d/q '[:find ?other :in $ % :where (needs 1 ?other)]
     (conj tasks [4 :task/needs 1]) dependencies)
;; => #{[1] [2] [3] [4]}
```

This search stops when there are no new pairs of tasks. A recursive
rule that creates new values, such as an increasing counter, needs a
[stopping condition](#selecting-recursive-rounds).

## Required inputs

Sometimes a rule needs a value that its own patterns cannot supply.
For example, a caller decides what counts as a long task. Put the
required arguments in a vector immediately after the rule name.

```clojure
(def estimates
  (conj dependencies
        '[(long-task [?minimum] ?task)
          [?task :task/hours ?hours]
          [(>= ?hours ?minimum)]]))

(d/q '[:find ?name
       :in $ % ?minimum
       :where (needs 1 ?task)
              (long-task ?minimum ?task)
              [?task :task/name ?name]]
     tasks estimates 4)
;; => #{["Package"] ["Test"]}
```

Use brackets in the definition only. A call such as `(long-task 4 ?task)`
can supply the threshold directly. A query input or another clause can
also bind it. Passing `_` or leaving a required variable unbound causes
an `Insufficient bindings` error. All branches of a rule must agree on
the number of required arguments.

## Aggregates in rule heads

How many hours of work does each task depend on? In a local query you
can put `sum`, `count` and `avg` in the head of a rule. Each takes one
variable and supplies one result to the caller. The ordinary variables
in the head define the groups.

```clojure
(def workload
  (conj dependencies
        '[(work ?task (sum ?h) (count ?h) (avg ?h) :with ?other)
          (needs ?task ?other)
          [?other :task/hours ?h]]))

(d/q '[:find ?name ?total ?n ?mean
       :in $ %
       :where (work ?task ?total ?n ?mean)
              [?task :task/name ?name]]
     tasks workload)
;; => #{["Publish" 9 3 3.0] ["Package" 1 1 1.0] ["Test" 1 1 1.0]}

(d/q '[:find ?task :in $ % :where (work ?task 9 _ _)]
     tasks workload)
;; => #{[1]}
```

### When to use `:with`

Publish needs Package (4 hours), Test (4 hours) and Compile (1 hour).

- Without `:with ?other`, the two 4-hour tasks contribute the same
  `[?task ?h]` pair. The total is **5 hours**.
- With `:with ?other`, the two task IDs distinguish those contributions.
  Compile still counts once, even though two paths lead to it. The
  total is **9 hours**.

The caller supplies no argument for `?other`. Datalevin uses the group
keys, all aggregate inputs together and the `:with` variables to identify
each contribution. It removes duplicates across all branches before
computing the aggregates. Each branch must bind these variables and
agree on grouping positions, aggregate operators, required inputs and
the number of `:with` variables.

### Reading aggregate results

The second query uses `9` to filter completed totals. Repeating a variable
in two output positions requires the two results to be equal. Required
inputs also act as group keys. A head with no group keys, such as
`(size (count ?id))`, counts across all matches. Empty input yields no
rows, even for `count`. That's why Compile has no row in the first query.

See [numeric aggregate behavior](query.md#numeric-aggregate-contract) for
result types and overflow. Federated query sources do not yet support
aggregate rule heads.

## Selecting recursive rounds

To follow a calculation over time, include a round number in the rule
head. Here we start at 1 and double the value three times. This example
needs only the rules input `%` because it reads no stored facts.

```clojure
(def steps
  '[[(step ?t ?v) [(ground 0) ?t] [(ground 1) ?v]]
    [(step ?next ?value)
     (step ?t ?v)
     [(< ?t 3)]
     [(inc ?t) ?next]
     [(* ?v 2) ?value]]])

(d/q '[:find ?t ?v :in % :where (step ?t ?v)] steps)
;; => #{[0 1] [1 2] [2 4] [3 8]}

(d/q '[:find ?v :in % :where (step 3 ?v)] steps)
;; => #{[8]}
```

The first branch supplies the starting value at round zero. The second
can advance from round `?t` only while `(< ?t 3)` holds. The call
`(step ?t ?v)` returns the whole history. Supply the round explicitly
to get just that result. Round 0 returns the seed, round 3 returns the
final value, and round 4 has no matches.

## Running totals

A missing fact can also stop a calculation. This rule sums amounts at
consecutive IDs, starting at 1. Try removing the amount at ID 2.

```clojure
(def amounts [[1 :amount 7] [2 :amount 5] [3 :amount 9]])

(def totals
  '[[(total ?i ?sum) [(ground 0) ?i] [(ground 0) ?sum]]
    [(total ?next ?new)
     (total ?i ?sum)
     [(inc ?i) ?next]
     [?next :amount ?x]
     [(+ ?sum ?x) ?new]]])

(d/q '[:find ?i ?sum :in $ % :where (total ?i ?sum)] amounts totals)
;; => #{[0 0] [1 7] [2 12] [3 21]}
```

With a gap at ID 2 the only results are `[0 0]` and `[1 7]`. For a
database whose entity IDs have gaps, use a separate consecutive position
attribute to identify the next item.

## Bounded recursive aggregation

The `work` rule above aggregates the completed result of a recursive
search. What if the aggregate itself determines the next round? Give
each round an integer number and set an upper bound on the updates.

For example, fit a line through the origin by gradient descent. We want
a slope `?p` that predicts mass from time. In each round, `gradient`
averages the contributions of all five samples. The next `model` subtracts
a small step in that direction from the current slope. The sample ID
keeps equal gradients from different observations distinct.

```clojure
(def samples
  [[1 :time 5]  [1 :mass 40]
   [2 :time 7]  [2 :mass 120]
   [3 :time 12] [3 :mass 180]
   [4 :time 16] [4 :mass 210]
   [5 :time 20] [5 :mass 240]])

(def fit
  '[[(model ?t ?p)
     [(ground 0) ?t]
     [(ground 0.01) ?p]]
    [(gradient ?t (avg ?g) :with ?id)
     (model ?t ?p)
     [?id :time ?x]
     [?id :mass ?y]
     [(* ?x ?p) ?prediction]
     [(- ?prediction ?y) ?error]
     [(* 2.0 ?error ?x) ?g]]
    [(model ?next ?updated)
     (model ?t ?p)
     (gradient ?t ?g)
     [(< ?t 100)]
     [(inc ?t) ?next]
     [(* 0.001 ?g) ?step]
     [(- ?p ?step) ?updated]]])

(d/q '[:find ?p . :in $ % :where (model 100 ?p)] samples fit)
;; => approximately 12.99771167048

(count (d/q '[:find ?t ?p :in $ % :where (model ?t ?p)] samples fit))
;; => 101
```

The first query asks for the slope after 100 updates. The second counts
the initial model and all 100 updates. Equal successive slopes still
belong to different rounds.

When writing your own rules that feed an aggregate back into a calculation,
follow these conventions.

- Start at round zero with `[(ground 0) ?t]`. Use the same argument
  position for the round in all branches of each rule.
- Guard each advance with `[(< ?t N)]` and use `[(inc ?t) ?next]` or
  `[(+ ?t 1) ?next]`. Use the same nonnegative integer bound throughout
  the cycle. Every cycle must advance to a new round.
- To pass the bound at query time, put `[?n]` first in every participating
  head, pass `?n` first in each call and use `[(< ?t ?n)]`. Supply one fixed
  value per required input and keep those inputs in the same positions.
- Within a round, each aggregate must be complete before another rule
  uses its value. Write recursive calls directly in the rule body.
  Calls inside logical clauses and source-qualified calls within the
  cycle are unsupported.

## Benchmarks

See [Math Genealogy](../benchmarks/math-bench) for recursive queries,
[OpenRuleBench](../benchmarks/openrulebench) for joins and graph traversal,
[Pokec](../benchmarks/Pokec-bench) for PageRank and
[Temporel](../benchmarks/temporel-bench) for K-means.

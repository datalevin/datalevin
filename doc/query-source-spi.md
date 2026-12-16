# Query-source SPI: adapter reference

Implement this interface to query an external data source with Datalevin's
embedded JVM `d/q` and `d/explain`. An adapter exposes typed entity–attribute–value
(EAV) facts and access paths for retrieving them. Datalevin handles joins,
residual predicates, supported rules, aggregation, and query results.

This reference targets **Datalevin 1.2.11** and **SPI revision 2**. The SPI was
introduced in Datalevin 1.2.8; version 1.2.9 adds same-entity fusion and fixes
boxed-integer interoperability. Revision 2 is the only accepted revision. Fresh cardinalities and bounded
complete-path lookahead guide fact accesses. Time and transfer estimates remain
advisory. Version 1.2.11 adds
eligible scalar-predicate export and the optional relational protocols described
below, plus cost-budgeted estimate preparation and optional dependent regional
join planning and explicitly requested native text extrema. Existing EAV adapters
need not implement these protocols.

The public namespace is [`datalevin.query.source`](../src/datalevin/query/source.clj).
For mapping compilation, provider packaging, and implementation examples, see
[Developing federation adapters](../../federation/doc/adapter-development.md)
in the `datalevin-federation` project. Links to that project assume sibling
checkouts. Historical envelopes and core development reports are preserved in
[design and implementation notes](query-source-design-notes.md).

- [Version compatibility](#version-compatibility)
- [Implementation order](#implementation-order)
- [Protocols and ownership](#protocols-and-ownership)
- [Source descriptor](#source-descriptor)
- [Logical values and identity](#logical-values-and-identity)
- [Query options](#query-options)
- [Session acquisition and read guarantees](#session-acquisition-and-read-guarantees)
- [Planning requests and alternatives](#planning-requests-and-alternatives)
- [Optional relational delegation](#optional-relational-delegation)
- [Dependent access](#dependent-access)
- [Cursor batches](#cursor-batches)
- [Resource limits and cancellation](#resource-limits-and-cancellation)
- [Errors, caching, and explanation](#errors-caching-and-explanation)
- [Testing an adapter](#testing-an-adapter)

Map examples below describe data envelopes. Symbols such as `?item`, `$items`,
`control`, and `plan-handle` represent query variables or runtime placeholders;
quote variable symbols when constructing these maps in Clojure code. Fields
shown in a complete envelope are required unless stated otherwise. Unknown
unqualified fields are invalid. Namespaced envelope annotations are allowed
but do not grant capabilities. Logical type parameters and namespaced fields
inside a type descriptor are part of that type's identity.

## Version compatibility

The [1.2.8 release](../CHANGELOG.md#128-2026-10-26) includes the external-source
protocols, EAV scans and dependent lookups, shared resource controls, and
embedded `d/q`/`d/explain` entry points. Starting with 1.2.11, adapter artifacts
in the federation project share Datalevin's release version. Use matching
versions of Datalevin, federation core, and the adapters in an application.

| Capability | Datalevin 1.2.8 | Datalevin 1.2.9 |
|---|---|---|
| SPI v2 descriptors, single-pattern accesses, dependent bindings | Available | Available |
| Same-entity multi-pattern fusion and `:eav-fusion-v1` selection | Unavailable | Available |
| `Integer`, `Short`, and `Byte` values in `:long` columns and native joins | Affected by the integer coercion regression; use `Long` values | Fixed, with shared integer key equality and hashing |
| Cost-based ranking of external accesses | Unavailable | Unavailable; estimates remain advisory |

Adapters using fusion or boxed-integer interoperability require Datalevin
**1.2.9**. A provided dependency on `1.2.8` does not supply these changes. The
SPI revision remains `2`, so checking `:spi-versions` alone does not establish
compatibility with capabilities added in 1.2.9. Declare and test the minimum
Datalevin version with your adapter. The
[PostgreSQL adapter](../../federation/postgres/README.md) uses same-entity fusion.
See the [changelog](../CHANGELOG.md) for the release changes.

The optional `IRelationalQuerySource` and `IRelationalQuerySession` protocols
and parameterized fragment protocols require Datalevin 1.2.11. SPI revision 2
by itself does not advertise their availability.

<a id="1-project-boundary"></a>
<a id="11-four-shape-revision-target"></a>
<a id="10-spi-v2-revised-four-shape-contract"></a>

## Implementation order

1. Define the logical facts: stable entity identity, exposed attributes, types,
   cardinality, references, absence, and accepted data scope.
2. Implement a descriptor and one complete access path. An input-free scan is
   useful when the backend permits one; a lookup-only adapter is also valid.
3. Acquire an authorized session with an honest read guarantee. Implement
   resource accounting, cancellation, and cleanup before adding backend I/O.
4. Return validated alternatives from planning without reading source data.
   Open only the selected handle and return bounded, owned batches.
5. Compare queries against complete eager EAV fixtures. Add dependent lookups,
   predicate translation, and fusion only after validating their semantics.

Applications bind the source explicitly:

```clojure
(require '[datalevin.core :as d]
         '[datalevin.query.source :as source])

;; items-source is your IQuerySource implementation.
(d/q '[:find ?item ?name
       :in $items
       :where [$items ?item :item/name ?name]]
     items-source)

(d/explain {:run? false}
           '[:find ?item ?name
             :in $items
             :where [$items ?item :item/name ?name]]
           items-source)
```

<a id="architectural-layers"></a>

| Adapter owns | Datalevin owns |
|---|---|
| Accepted mapping, external identity, conversions, and schema discovery | Query parsing, logical semantics, and typed validation |
| Drivers, credentials, connection pools, and external read contexts | Session grouping and query lifecycle |
| Access translation, pagination, decoding, and backend cancellation | Dependency scheduling, joins, residual evaluation, and result semantics |
| Accurate capability, completion, and resource declarations | Enforcement of shared query limits and redacted diagnostics |

Production adapters and their provider dependencies belong in
`datalevin-federation` or another adapter project. Core does not load them
automatically. The SPI is a trusted in-process interface, not a wire protocol
or provider sandbox. Remote-server adapter execution, transport of live source
objects, native-image execution of adapters, and language-binding entry points
are outside this contract. Combining a live source with a remote database is
rejected before provider acquisition. There is no external write or distributed
transaction interface.

<a id="13-native-execution-isolation-and-performance"></a>

Existing native databases and collection inputs keep their own interfaces;
do not wrap them in `IQuerySource`. Queries containing no external source keep
the native optimizer, execution path, and caches. External sources can join
with local native data through ordinary query source bindings.

<a id="2-public-protocols"></a>

## Protocols and ownership

Implement these protocols from `datalevin.query.source`:

```clojure
(defprotocol IQuerySource
  (-source-info [source])
  (-open-session [source request])
  (-plan-source [source session request]))

(defprotocol IQuerySourceSession
  (-session-info [session])
  (-open-cursor [session request])
  (-cancel-session! [session reason])
  (-close-session! [session]))

(defprotocol IQuerySourceCursor
  (-next-batch! [cursor request])
  (-cursor-metrics [cursor])
  (-close-cursor! [cursor]))
```

| Method | Required behavior |
|---|---|
| `-source-info` | Return immutable metadata without provider I/O. |
| `-open-session` | Authorize every grouped logical view and acquire the requested read context. Return a session; clean up partial acquisition on failure. |
| `-session-info` | Return metadata describing the acquired session without reading source data. |
| `-plan-source` | Return alternatives for the supplied source/region using captured metadata and constants. No scans, counts, samples, backend `EXPLAIN`, or discovery I/O. |
| `-open-cursor` | Validate and open a selected session-owned handle. Clean up partial resources if open fails. |
| `-next-batch!` | Return one bounded, owned batch, or throw. |
| `-cursor-metrics` | Return non-blocking cumulative metrics, including after close. |
| `-cancel-session!` | Promptly signal all pending work, including blocked I/O. Safe to call concurrently and repeatedly; return `nil`. |
| Close methods | Release owned resources idempotently and return `nil`. Session close also closes any remaining child cursors. |

The caller owns the source and any reusable pool. Datalevin owns each returned
session and cursor for one query invocation. Closing a session must not close
a caller-owned source or pool. Calls on an individual session/cursor are
serialized except cancellation; thread affinity is not promised. Marshal calls
internally if the backend requires it.

```text
capture descriptors -> validate -> acquire and authorize sessions
  -> price and optionally prepare estimates -> plan sources and regional joins
  -> compare complete typed paths -> validate complete plan
  -> open selected cursors -> consume batches -> close cursors -> close sessions
```

All source sessions are acquired and validated before any source is planned.
All regions are planned before any execution cursor opens. On failure,
Datalevin signals cancellation and closes acquired resources. Cleanup failures
do not replace the primary error. Providers must clean up acquisitions that
throw before returning a session or cursor. Work after close is invalid;
session metadata and final cursor metrics remain readable.

<a id="version-negotiation-and-source-information"></a>
<a id="101-revision-and-descriptor"></a>
<a id="eav-descriptor-contract"></a>

## Source descriptor

`-source-info` returns a complete descriptor such as:

```edn
{:spi-versions #{2}
 :features #{}
 :required-features #{}
 :source-instance-id :example/catalogue
 :compute-context-id :catalogue/read-profile
 :definition-id :catalogue/items
 :definition-fingerprint "sha256:<definition-digest>"
 :pattern-contract
 {:kind :eav
  :attributes {:item/name {:entity-type :long :value-type :string}
               :item/tag  {:entity-type :long :value-type :string}}}
 :logical-schema
 {:domains {:catalogue/item {:entity-type :long}}
  :attributes
  {:item/name {:entity-domain :catalogue/item :cardinality :one
               :absence :no-fact :reference-domain nil}
   :item/tag  {:entity-domain :catalogue/item :cardinality :many
               :absence :no-fact :reference-domain nil}}}
 :read-capabilities #{:snapshot}
 :scope {:id "catalogue:all-items" :kind :full :parameters {}}
 :completion {:domain :finite :extent :all-matches}}
```

This small example uses scalar entity keys. Production mappings often need
nominal external entity-reference types to distinguish unrelated identity
domains; see [logical values and identity](#logical-values-and-identity).

Use `(source/validate-source-info! descriptor)` during adapter development.
Validation returns the descriptor unchanged or throws. Every top-level field
shown above is required.

| Field | Meaning |
|---|---|
| `:spi-versions` | Exactly `#{2}`. Other revisions fail with `:query-source/version`. |
| `:features`, `:required-features` | Sets of keywords; required features must be advertised. Core currently negotiates no optional features, so use empty sets for this contract. An unsupported required feature fails before acquisition. |
| `:source-instance-id` | Non-secret portable identity of the physical data source, stable across logical aliases that share it. |
| `:compute-context-id` | Non-secret portable identity of the execution/read profile used with that source. Together with source identity, determines session grouping. |
| `:definition-id` | Non-secret portable identity of the accepted logical definition. |
| `:definition-fingerprint` | Nonempty string identifying the accepted definition's semantics, not its current data. |
| `:pattern-contract` | `:eav` and the complete finite map of exposed keyword attributes with their entity/value types. |
| `:logical-schema` | Accepted domain, cardinality, reference, and absence guarantees. |
| `:read-capabilities` | Nonempty subset of `#{:snapshot :statement :best-effort}`. A stronger guarantee can satisfy a weaker requested minimum. |
| `:scope`, `:completion` | Accepted data population and completion contract, described below. |

Descriptors are immutable portable metadata, not holders for connections,
functions, credentials, or runtime buffers. Core captures a descriptor once per
source object per invocation. Planning and execution must use that accepted
metadata or fail with `:query-source/stale-definition`. Refreshes affect future
invocations and cannot change the meaning of an existing handle.

### Definition fingerprint

Compute the fingerprint from the accepted mapping/query and dependencies,
complete pattern and logical schemas, identity/conversion rules, scope, and
completion semantics. Cardinality, reference-domain, or absence changes require
a new fingerprint. Statistics and ordinary source-data changes do not.
Object identity, session IDs, and random tokens are not substitutes.

Use the [shared fingerprint contract](schema-definitions.md#3-revisions-fingerprints-and-data-versions)
and, for companion mappings, its
[fingerprint computation](../../federation/federation.md#44-fingerprint-computation).
Other adapters own their versioned digest scheme. Core compares the supplied
string as a whole and forwards it unchanged on open; the provider must check it
against the definition that owns the selected plan.

### Logical schema guarantees

`:logical-schema` has exactly `:domains` and `:attributes`, apart from inert
namespaced annotations. `:domains` is a nonempty map of non-nil portable IDs to
`{:entity-type type}`. It may include reference targets whose attributes are not
exposed by this source. The attribute map must contain exactly the attributes
in `:pattern-contract`.

Each attribute declares all four fields:

| Field | Guarantee |
|---|---|
| `:entity-domain` | Existing domain ID whose entity type equals the pattern's entity type. |
| `:cardinality` | `:one`, `:many`, or `:unknown`. `:one` means at most one distinct logical value per entity, not guaranteed presence. |
| `:absence` | Exactly `:no-fact`: missing or null values contribute no fact. |
| `:reference-domain` | `nil`, or an existing domain whose entity type equals the attribute's value type. It identifies the reference target domain. |

Domain compatibility requires both the ID and the complete entity type.
Matching scalar types or attribute names alone do not establish a shared
identity domain. Reference declarations do not promise target existence or
inverse uniqueness. Cardinality does not prove attribute presence, physical
row count, or permission to change query multiplicity. Combining mappings
requires guarantees valid for their combined facts.

Core validates structure and type agreement. The adapter must establish the
claimed guarantees from accepted constraints, policies, or data validation.
A known violation fails execution with `:query-source/invalid`; do not silently
weaken a guarantee during a query. Physical proofs and provider schema details
stay in the adapter.

<a id="102-accepted-scope-and-completion"></a>

### Accepted scope and completion

| Field | Contract |
|---|---|
| `:scope :id` | Nonempty, non-secret string identifying this accepted scope. One ID cannot denote conflicting accepted parameters. |
| `:scope :kind` | `:full` or `:restricted`, relative to the declared logical relation. Neither bypasses authorization. |
| `:scope :parameters` | Immutable portable map of accepted tenant, repository, partition, or other scope parameters. Must be `{}` for `:full`. |
| `:completion :domain` | Exactly `:finite`. Unbounded subscriptions are outside this contract. |
| `:completion :extent` | `:all-matches`, or `:declared-view` for an explicitly defined bounded/search/capped relation. |

A declared view includes its membership rule, cap, and relevant ordering/tie or
window semantics in the accepted definition and fingerprint. It cannot disguise
an incomplete read of a broader relation. Runtime bindings narrow an access
within its accepted scope; they do not redefine that scope.

Every alternative promises `:completion :all-bindings`. Successful exhaustion
means all matching rows for its exact coverage and supplied bindings have been
returned, including bindings with no matches. Input-free access completes all
matches within the scope and planning constants. Read consistency is a separate
promise; completion alone does not imply a snapshot.

Pagination and retries are provider-owned. A known backend result cap, missing
continuation, omitted page, or partial response fails with
`:query-source/incomplete`, unless the narrower relation itself is the accepted
declared view. Budget, deadline, and cancellation failures retain their own
categories. Never report these conditions as successful exhaustion.

<a id="3-logical-values-and-clause-envelopes"></a>

## Logical values and identity

Use these representations for values returned in typed columns:

| Logical type | Accepted JVM representation |
|---|---|
| `:boolean` | `Boolean` |
| `:long` | `Byte`, `Short`, `Integer`, or `Long`; see the version table above |
| `:bigint` | `java.math.BigInteger` or `clojure.lang.BigInt` |
| `:double`, `:float` | `Double` and `Float`, respectively |
| `:bigdec` | `java.math.BigDecimal` |
| `:string`, `:keyword`, `:symbol` | String, Clojure keyword, and Clojure symbol, respectively |
| `:uuid` | `java.util.UUID` |
| `:instant` | Exactly `java.util.Date`, with millisecond precision; subclasses such as `java.sql.Timestamp` are not accepted |
| `:bytes` | JVM byte array (`byte[]`) |
| `:data` | Supported portable values without a narrower type promise, including immutable `java.time.Instant`, `Duration`, `Period`, `LocalDate`, `LocalTime`, `LocalDateTime`, and `OffsetTime` |

Calendar values supplied by adapters retain their local fields and offsets.
This value contract does not enable Java-serialized temporal payloads in the
bounded native decoder; native storage compatibility is a separate contract.

`:long` follows native `:db.type/long` validation. It preserves the boxed
representation; it does not convert every value to `Long`. An arbitrary-precision
integer is a `:bigint`, even when its value fits in a long. Unsupported or lossy
conversions must be rejected or defined explicitly in the accepted mapping.

Columns have a variable, type, and Boolean nullability:

```edn
{:variable ?item :type :long :nullable? false}
```

A fixed tuple type is `{:kind :tuple :elements [type ...]}` with a nonempty
ordered vector of element types. A custom type is:

```edn
{:kind :custom :name :example/entity-ref :version 1
 :fingerprint "sha256:<type-definition-digest>"
 :parameters {:domain :catalogue/item}}
```

`:parameters` is optional. The complete custom descriptor participates in type
compatibility, including version, fingerprint, parameters, and namespaced
fields. Descriptive annotations should live outside the type map. Validate
types with `(source/validate-type! type)`.

Custom values implement `datalevin.query.source.value/IQuerySourceValue`:

```clojure
(-logical-type [value])   ; complete custom type descriptor
(-retained-bytes [value]) ; conservative positive retained-memory charge
```

Both methods are pure and perform no I/O. The value must be immutable and its
charge must include retained backing storage. This interface does not register
a storage codec or change equality. A value stored in a native database also
needs the database's custom-type registration; planning cannot install one.

Use shared query equality, not SQL collation or an adapter-specific key
comparison. [`QueryKey`](../src/java/datalevin/utl/QueryKey.java) supplies binding
key equality/hash and predicate equivalence. Byte arrays compare by content,
including inside supported collections; metadata does not change query keys.
Fixed-width boxed integers compare by their long value and share the same
key hash, including for negative values. Arbitrary-precision integers and
decimals retain their separate binding-key representations.
Pattern constants are predicate operands: a different numeric representation
can compare equal to a fact even when it is not a valid representation for a
returned typed column. Do not infer no matches merely from that mismatch.

For example, Datalevin 1.2.9 distinguishes binding-key identity from numeric
predicate equivalence:

```clojure
(import '[datalevin.utl QueryKey])

(QueryKey/equals (int -1) (long -1))                 ; true
(= (QueryKey/hash (int -1)) (QueryKey/hash (long -1))) ; true
(QueryKey/equals 1 1N)                              ; false
(QueryKey/equiv 1 1N)                               ; true
(QueryKey/equals 1.0M 1.00M)                         ; false
(QueryKey/equiv 1.0M 1.00M)                          ; true
```

EAV entities and values are non-null. A missing attribute contributes no fact,
even for `_` or an unprojected value. There is no missing-value sentinel.
Many-valued mappings expose distinct non-null facts: duplicate collection
elements do not create extra facts, and empty collections create none.
Independent many-valued patterns form their ordinary join product, including
two occurrences of the same attribute. Shared variables constrain that product.
Keep identity and `:with` bindings needed to preserve observable multiplicity.

External entity references follow the companion's
[nominal identity contract](../../federation/federation.md#51-entity-identity).
They are not native database entity IDs. Scalar natural-key joins remain
ordinary scalar joins. If an export has no stable key, an accepted snapshot
identity can include the export namespace and row locator; reusing an offset in
a different export must not imply the same entity.

## Query options

The query-map `:query-source` value accepts these options:

| Option | Meaning |
|---|---|
| `:authorization` | Invocation-specific authorization context; defaults to `{:principal-id :application}`. |
| `:consistency` | Default requested read minimum; defaults to `:snapshot`. |
| `:sources` | Source-symbol map of `{:consistency ...}` overrides for declared external aliases. |
| `:limits` | Overrides for the shared resource limits shown below. |
| `:native-extrema` | Optional map from an aggregate input variable to `{:source $alias :attribute :mapped/text}`. Explicitly requests that source column's native text ordering for `min`/`max`; ordinary Datalog extrema retain their usual semantics. Requires the optional session protocol below. |
| `:planning` | `:max-alternatives` (default `32`), `:estimate-max-age-ms` (default `300000`), `:estimate-budget-ms` (default `100`), `:estimate-max-requests` (default `8`), `:cost-model` (default `:elapsed`, also `:cardinality`), `:local-row-ns` (default `1000`), `:local-column-ns` (default `250`), `:pre-aggregate?` (default `true`; see [Aggregation before cross-source joins](#aggregation-before-cross-source-joins)), and `:prefer-joins?` (default `false`; when true, a region's plain read or access that shares no variable with what is already bound waits while one that does is ready, unless it shares none with any other, so reads that a later join connects do not multiply first). Local cost coefficients are nonnegative integers. Estimate age limits ranking; either preparation cap set to zero disables optional probes. |

For example, put limits inside `:limits`, rather than directly under
`:query-source`:

```clojure
(d/q '{:find [?item ?name]
       :in [$items]
       :where [[$items ?item :item/name ?name]]
       :query-source {:limits {:batch-rows 256 :external-requests 32}
                      :planning {:max-alternatives 16}}}
     items-source)
```

The ordinary query `:timeout` supplies the deadline; it is not a
`:query-source` option. Unknown unqualified options are rejected.

<a id="4-query-context-and-session-lifecycle"></a>
<a id="103-per-source-read-requirements-and-actual-guarantees"></a>

## Session acquisition and read guarantees

The common context appears unchanged in acquisition, planning, and cursor-open
requests for a group:

```edn
{:spi-version 2
 :features #{}
 :query-id #uuid "22222222-2222-4222-8222-222222222222"
 :authorization {:principal-id :application}
 :consistency :snapshot
 :control control
 :limits limits}
```

`control` is a core-owned runtime object. `:limits` contains the effective query
limits. `:consistency` is the group's requested minimum, not necessarily its
actual guarantee. Authorization is invocation-specific; a descriptor or saved
mapping never grants access by itself.

Acquisition adds `:source-descriptors`, a vector of all captured logical views
sharing the session, and `:read-requirements`, a map of source aliases to their
requested minima. Authorize every view and scope. Core groups aliases with the
same `:source-instance-id` and `:compute-context-id` and requests their strongest
minimum. Do not invent different identities to evade this grouping or open
separate weaker views for aliases that should share one session.

Callers can request different minima for independent sources:

```clojure
(d/q '{:find [?item ?name]
       :in [$items]
       :where [[$items ?item :item/name ?name]]
       :query-source {:consistency :snapshot
                      :sources {$items {:consistency :best-effort}}}}
     items-source)
```

The default minimum is `:snapshot`. The ordering is
`:best-effort < :statement < :snapshot`. Unsupported group requirements fail
before acquisition. Actual session guarantees must meet the effective minimum
and be supported by every grouped descriptor.

| Actual guarantee | Adapter promise |
|---|---|
| `:snapshot` | All accesses, bindings, pages, and permitted repeated reads observe one pinned logical view. Losing it fails the query. |
| `:statement` | One cursor invocation, including every binding, request, and page, observes one logical view. Separate opens may differ. |
| `:best-effort` | The complete declared access is returned without a stable-view promise, even within one cursor. |

A snapshot for each HTTP request does not establish statement consistency for
a paginated cursor. Caching observed rows does not upgrade the backend's read
guarantee. Independent sources do not acquire a global distributed snapshot.

A complete session-information response using default consumption permissions:

```edn
{:spi-version 2
 :features #{}
 :session-id #uuid "33333333-3333-4333-8333-333333333333"
 :source-instance-id :example/catalogue
 :compute-context-id :catalogue/read-profile
 :authorization-token :catalogue/authorized-policy
 :consistency :snapshot
 :acquired-at-ms 0
 :data-version nil
 :consumption {:opens :many :max-open-cursors 1}
 :request-constraints {:max-concurrent-requests 2 :rate-limit nil}}
```

Report the exact negotiated revision/features and matching source/compute
identities. `:acquired-at-ms` is a nonnegative timestamp. The authorization token
is a non-secret identity of the effective policy, never a credential.
`:data-version` is an exact pinned group-view token when available; otherwise
use `nil`. Statement/best-effort sessions must use `nil`. Snapshot sessions may
also use `nil` when no external version token exists. Non-nil tokens are portable,
non-secret identifiers suitable for explanation, not ordering or cache hints.

<a id="104-consumption-groups-and-replay"></a>

### Consumption permissions and replay

The default `:consumption` applies to all alternatives, aliases, and binding
batches in the session. `:opens :many` allows repeated opens up to the positive
`:max-open-cursors` limit. `:opens :once` allows one open attempt and requires
`:max-open-cursors 1`. A failed open spends that permission; closing does not
restore it. Planning consumes no open permission.

Declare independent groups only for genuinely independent resources. Replace
`:consumption` with a vector of at least two groups:

```edn
{:consumption-groups
 [{:id :items-stream :opens :once :max-open-cursors 1}
  {:id :tag-lookups :opens :many :max-open-cursors 1}]}
```

Session information contains exactly one of these two forms. Explicit group IDs
are unique nonempty keywords/strings. Every alternative then names an existing
ID in `:properties :consumption-group`; core forwards that ID on open. Default
sessions omit this field entirely. An attribute, alias, or alternative over the
same underlying stream cannot claim an independent one-shot budget. Resources
shared across queries also need provider-side ownership enforcement.

Replay is a separate alternative property:

- `:identical`: the same alternative, scope, and typed binding values return the
  same logical row multiset in the session, allowing binding-ID renaming.
- `:unstable`: repeated reads have no such guarantee.

Neither grants another open or upgrades consistency. Rows have no guaranteed
order. Core does not insert an implicit replay spool. One-shot dependent access
must fit all required keys in one legal binding batch or execution fails; do
not truncate or reopen. A prefix or one completed key does not establish a
complete observation for another access.

### Backend request admission

Session `:request-constraints` contains positive `:max-concurrent-requests` and
`:rate-limit`, either `nil` or `{:requests positive-integer :per-ms positive-integer}`.
The rate bounds request starts in a rolling interval. These constraints apply
across every alias, cursor, and consumption group, together with query limits.

Create one Closeable limiter during session setup with
`(source/request-limiter control request-constraints)`, retain it in the
session, and use it for each backend operation:

```clojure
(with-open [permit (source/acquire-request! session-request-limiter)]
  (fetch-page!))
```

Acquire a permit for every actual backend operation, including setup, each
page, retry, and split request. Closing releases live concurrency but does not
refund cumulative request counts or rate history.

A page fetched from a cursor that an earlier, counted request opened is a
continuation: acquire it with `(source/acquire-request! limiter
{:continuation? true})`. It waits for concurrency and the rate limit like any
request but is not counted against `:external-requests`, which therefore
bounds the requests that start work (opens, lookups, retries, and splits),
not the length of a scan. `:result-rows`, `:retained-bytes`, and the
deadline bound a long scan. Waiting is cancellable and
observes the deadline. Close the limiter during session cleanup, and clean it
up if acquisition fails. Limits shared across queries remain provider-owned.

<a id="5-planning-request-and-alternatives"></a>
<a id="12-capability-and-cost-planning-target"></a>
<a id="106-eav-access-planning-and-deterministic-selection"></a>
<a id="106-conditioned-planning-and-deterministic-selection"></a>

## Planning requests and alternatives

Core calls `-plan-source` once for each source alias and logical planning region.
Use only the captured descriptor, session metadata, and supplied clause/input
envelope. Planning must not read data or issue provider calls to measure cost.
Return `{:alternatives [...]}` with no more than `:max-alternatives` entries.
An empty vector means no offered access; it does not mean the relation is empty.
Every returned alternative is validated, including candidates not selected.

### Logical planning regions

A region keeps coverage and predicates inside the relevant conjunction, rule
invocation/branch, and projection boundary. Source equality or matching variable
names do not permit crossing a boundary. IDs identify clause occurrences, so
repeated patterns have separate IDs. Treat source symbols, region IDs, and
clause IDs as query-local identities and use exactly those received.

Positive nonrecursive rules over external attributes and supported native rule
participation are handled by core. Adapters do not flatten rule bodies or query
hidden caller values. External `not` and `not-join` admit flat fact patterns
and predicates from the same bounded scalar subset as positive external
regions. Predicate inputs must be supplied by the declared outer interface or
facts in that negative body. Absence means no complete qualifying match;
incomplete reads and qualification errors propagate. Negative bodies share the
parent's captured sessions and use bounded subtraction to preserve surviving
outer witnesses. Recursive external rules, nested external negative operators,
binding-producing functions inside external negation, and broader delegation
require capabilities beyond this contract. Unsupported queries fail rather
than being approximated.

For example, `(not-join [?e] [$s ?e :item/weight ?w] [(> ?w 114)])`
retains an outer entity when it has no weight above 114, including entities
with no weight facts. Non-null refinements inside the negative body remain
local to that body.

A negative body with one dependent access followed solely by binary
comparisons between variables can report `:witness-lookup` in its region's
`:operators`. The operator checks each returned row and marks the full outer
correlation key when all comparisons pass. It exhausts every opened cursor,
including later batches for keys that already matched. Its actual input and
output counts measure distinct correlation keys. The cursor counters report
provider rows, and the parent negation counts outer tuples with their original
multiplicity.

<a id="attribute-terms-and-access-capabilities"></a>

### Attribute-term lowering

Query-level attributes may be constants, variables, or `_`. Core uses the finite
exposed schema to specialize or dispatch them before asking for accesses.
Provider pattern clauses always have a declared constant keyword attribute.
Core restores any logically bound attribute variable itself.

An undeclared attribute has no facts. A declared attribute without a usable
access path is unsupported, not empty. Lookup-only adapters need not implement
scans; they must decline requests for which no complete access is available.

### Planning request

The request includes all common context fields plus:

```edn
{:source-symbol $items
 :source-descriptor captured-descriptor
 :region-id 4
 :scope-id "catalogue:all-items"
 :clauses [{:id 0 :kind :pattern
            :terms [[:var ?item] [:const :item/name] [:var ?name]]}]
 :bindings {}
 :available-inputs [{:variable ?item :type :long :nullable? false}]
 :required-vars #{?item ?name}
 :demand {:quality :exact :ordering [] :offset 0 :limit nil}
 :max-alternatives 32}
```

| Field | How to use it |
|---|---|
| `:source-descriptor` | The immutable captured definition for this alias. |
| `:region-id`, `:scope-id` | Planning boundary and accepted data scope; they are distinct identities. |
| `:clauses` | This source's lowered patterns and eligible predicates within the region. |
| `:bindings` | Known scalar values valid in this region. Retain them with the plan; do not seek more by inspecting outer rows. |
| `:available-inputs` | Potential typed inputs from query bindings or legal upstream operators. Availability does not prove a schedule exists or supply actual values. |
| `:required-vars` | Live variables needed for joins, residuals, rule outputs, `:with`, and aggregation, not just final projection. |
| `:demand` | Exactly the shown unbounded, unordered, exact demand. A final query limit cannot justify truncating this access. |
| `:max-alternatives` | Positive response cap; the default is 32. |

Terms are `[:var symbol]`, `[:const value]`, and `[:ignore]` for `_`. A pattern
has three terms. Eligible predicate envelopes have this shape:

```edn
{:id 1 :kind :predicate :operator :not= :semantics-version 1
 :args [[:var ?name] [:const ""]]}
```

Eligible operators are `:=`, `:not=`, `:<`, `:<=`, `:>`, `:>=`, `:like`, `:not-like`,
`:in`, and `:not-in`, with two
arguments and semantics version `1`. Exact support depends on operand types.
A similarly named SQL operator is not automatically equivalent. Unsupported
predicates remain core work; never discard rows needed by a residual.

The binary `:like`/`:not-like` operators use the native case-sensitive matcher:
`%` matches any sequence of Unicode code points, `_` matches one, and `!` is
the default escape. Only `%`, `_`, and `!` may follow the escape; an unescaped
trailing `!` is ignored. Argument order is significant. Calls with explicit
options/escape arguments or scalar output bindings stay in core and are not
represented by this binary predicate envelope. Providers may offer a safe SQL
prefilter while retaining the original predicate as residual work.

### Access alternatives

A complete input-free alternative for the name pattern:

```edn
{:id :item-name/scan
 :plan plan-handle
 :covers #{0}
 :prefilters #{}
 :requires []
 :columns [{:variable ?item :type :long :nullable? false}
           {:variable ?name :type :string :nullable? false}]
 :scope-id "catalogue:all-items"
 :completion :all-bindings
 :access {:kind :attribute-enumeration :anchor-clause 0}
 :properties {:replay :identical :ordering [] :blocking-state :none}
 :constraints {:max-binding-rows 256
               :max-binding-bytes 262144
               :max-request-binding-rows 32}
 :estimate {:startup-ns nil :run-ns nil :rows nil :row-bytes nil
            :requests-per-open nil :transfer-bytes nil :peak-retained-bytes nil
            :confidence :unknown
            :provenance {:kind :unknown :id nil
                         :observed-at-ms nil :valid-for-ms nil}}
 :explain {:label "Item names"}}
```

`:id` is a nonempty keyword/string, unique within the source/region response
and stable for an unchanged structural request. Keep IDs non-secret.
`:plan` is a non-nil opaque handle; it is the one field that may retain private
provider implementation state. Associate it with the session, captured
source/region/scope, clauses, known constants, and declared outputs. Account
for retained state and release it on session close. Do not cache handles
across invocations or allocate backend execution resources while planning.

Current alternatives require `:ordering []` and `:blocking-state :none`.
They do not advertise delegated ordering or an unbounded materialization step.
The required `:explain :label` is a nonempty public string; keep it bounded and
free of backend text or credentials.

`:requires` and `:columns` are ordered vectors of unique variable/type/nullability
columns. Outputs must agree with the covered patterns' declared types or an
explicit required input. Use `[]` when no inputs or outputs are needed; even a
zero-column access must enforce fact existence. Constraints are positive
integers and are required for both input-free and dependent alternatives.

| Access kind | Required anchor |
|---|---|
| `:entity-lookup` | Entity is a constant, a known planning binding, or a declared required input. |
| `:value-lookup` | Value is a constant, a known planning binding, or a declared required input. |
| `:attribute-enumeration` | Neither entity nor value must be bound; explicit scope inputs may still be required. |
| `:join` | Optional regional protocol only: patterns from at least two captured aliases and explicit, nonempty typed inputs. |

`:anchor-clause` identifies an exactly covered pattern. Access kinds do not
imply backend indexes or grant hidden correlation. An entity lookup with a
planning constant may be input-free; enumeration requiring a runtime scope key
is dependent.

### Region coverage and execution identity

`:covers` is a set of request clause IDs implemented exactly. It must include
at least one pattern and the anchor. `:prefilters` is a disjoint set of eligible
predicate IDs implemented as safe superset filters. It cannot contain patterns.
Neither may refer to another request or region. False positives can be removed
by core residuals; false negatives cannot be repaired.

Bindings, required inputs, and returned columns together must supply every live
covered variable needed by the rest of the region. Keep all variables needed
by a covered or prefiltered predicate, even when the predicate is claimed exact.
Core retains residual evaluation. A provider cannot drop hidden identity,
reference, or `:with` variables merely because they are absent from final output.

Core validates a complete dependency schedule before opening any cursor. Each
pattern is covered exactly once; overlapping alternatives compete. Inputs must
be legally supplied before an access runs. Self-supplying inputs and unseeded
cycles are rejected. All handles stay bound to their captured source, region,
scope, definition, and session; opening cannot substitute another plan.

### Same-entity fusion

An ordinary alternative may cover several patterns when they share the
anchor's entity variable or the same entity constant under the same declared
entity type. They remain within one source, region, and accepted scope.
Distinct entity variables and separate `_` entity positions do not imply shared
identity. Cross-entity joins use the separate optional regional join contract.

For example, a request containing these two patterns on `?item` can use one
wide row shape. The request fragment replaces `:clauses` and `:required-vars`
in the earlier planning request:

```edn
{:clauses [{:id 0 :kind :pattern
            :terms [[:var ?item] [:const :item/name] [:var ?name]]}
           {:id 1 :kind :pattern
            :terms [[:var ?item] [:const :item/tag] [:var ?tag]]}]
 :required-vars #{?item ?name ?tag}}
```

The corresponding fused alternative includes:

```edn
{:covers #{0 1}
 :access {:kind :attribute-enumeration :anchor-clause 0}
 :columns [{:variable ?item :type :long :nullable? false}
           {:variable ?name :type :string :nullable? false}
           {:variable ?tag :type :string :nullable? false}]}
```

This is only a fragment of an alternative; supply every other required field.
The adapter must prove equivalence to the EAV join before advertising it:

- Enforce existence of every matched attribute, including `_` and unprojected
  values. Selecting nullable physical columns alone does not implement a join
  requiring those attributes.
- Preserve independent cardinality-many products, repeated patterns, shared
  variables, references, and bindings used by residuals or `:with`.
- A one-row physical projection needs accepted identity/functional-dependency
  guarantees. A cardinality declaration is not a physical uniqueness proof.
- Preserve the accepted scope and actual read guarantee across all work.

Core checks structural safety, not the adapter's SQL, mapping, or physical
proof. Compare fused, separate, and eager results as described under
[testing](#testing-an-adapter) and the companion's
[fusion prerequisites](../../federation/federation.md#61-fusion-prerequisites).
If fusion cannot be established, offer separate legal accesses or decline it.
One fused invocation uses one open permission; dependent batching may still
require several invocations.

### Estimates and selection

All estimate fields are required, even when their values are unknown. Numeric
fields accept finite nonnegative numbers or `nil`; do not replace unknown with
zero. Input-free access uses the estimate shape shown above. Dependent access
uses this shape instead:

```edn
{:startup-ns nil :per-binding-ns nil :rows-per-binding nil :row-bytes nil
 :requests-per-open nil :requests-per-binding nil
 :transfer-bytes-per-binding nil :peak-retained-bytes nil
 :confidence :unknown
 :provenance {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}}
```

| Field | Meaning |
|---|---|
| `:startup-ns` | Fixed elapsed work per cursor open, excluding session acquisition. |
| `:run-ns` | Input-free elapsed work after startup through exhaustion. |
| `:per-binding-ns` | Additional work per distinct input tuple, including splitting, pages, retries, decoding, and waits. |
| `:rows`, `:rows-per-binding` | Returned rows before core residuals and fan-out, per invocation or input tuple. |
| `:row-bytes` | Mean owned row/container charge, excluding binding-ID envelopes and wire bytes. |
| `:requests-per-open`, `:requests-per-binding` | Fixed and per-input backend request counts. Local work may use zero. |
| `:transfer-bytes`, `:transfer-bytes-per-binding` | Received wire bytes per invocation or input tuple. |
| `:peak-retained-bytes` | Peak provider-owned live state, excluding returned batches and core state. This is not a reservation. |

Confidence is `:unknown`, `:low`, `:medium`, or `:high`; all-nil numeric fields
require `:unknown`. Provenance kind is `:exact`, `:statistics`, `:heuristic`, or
`:unknown`; its ID is a string or `nil`, and both timestamps/durations are
nonnegative integers or `nil`. Condition estimates on the actual scope,
coverage, constants, predicates, types, and binding/request caps. Do not issue
planning I/O to obtain them or count on speculative concurrency.

Selection starts with fresh provider cardinalities and structural tie breaks,
then can compare complete typed paths with different starting accesses. These remain advisory estimates, separate from native optimizer costs:

- Regions with only single-pattern candidates report `:eav-structural-v1`.
- Regions containing fused candidates report `:eav-fusion-v1`.

Use `:rows` for an independent access and `:rows-per-binding` for a dependent
access. Counts qualify when confidence is `:low`, `:medium`, or `:high`, provenance
kind is `:exact`, `:statistics`, or `:heuristic`, and `:observed-at-ms` is present
and not in the future. The observation must be no older than
`:estimate-max-age-ms` and strictly younger than any non-nil `:valid-for-ms`.
Providers should capture statistics during acquisition; planning remains pure.

Providers can implement `IQuerySourceEstimation` to prepare more specific
cardinalities after all sessions are acquired and authorized, before pure
`-plan-source` calls. The core first calls the pure
`-estimation-info [source session request]`. Return `nil` or exactly:

```edn
{:rows 100000.0 :batch-rows 128 :request-ns 1000000
 :probe-requests 2 :estimated-ns 4000000}
```

`:rows` describes the cheapest independent access in this request using already
captured statistics; `:batch-rows` is a positive execution request batch size.
`:request-ns` prices one execution request and `:estimated-ns` prices all proposed
metadata requests. Optional `:relation-rows` supplies the unfiltered base
cardinality to distinguish tiny dimensions from selective large-table accesses.
Unknown row/time quantities use `nil`; request count is a
nonnegative integer bounded by `:max-alternatives`. Quotes perform no I/O.

The core allows at most one eighth of the cheapest known independent access's
estimated fetch-request work among substantial relations when base sizes are
provided; tiny dimensions do not price the entire join. A selective access to
a large relation still constrains the budget. Preparation is additionally bounded by the shared
`:estimate-budget-ms` and `:estimate-max-requests`. Only more expensive sources
that could replace that driver are probed, cheapest probe first. A single driver,
incoming inputs, unknown cost information, or an unaffordable probe retains the
baseline plan. These are admission heuristics, not expected savings or a complete
execution cost model.

An admitted provider receives `-prepare-estimates [source session request budget]`
with `{:max-requests n :max-elapsed-ns n}`. Read-only estimate I/O must use the
same session, limiter, control, cancellation, and accounting as other requests.
Check time between requests; an individual slow request still uses the normal
invocation deadline. Retain only charged, session-owned advisory metadata;
return `nil`. No answer rows, execution cursors, new coverage, or cross-query
reuse are permitted. Optional scratch admission may decline preparation.
`-plan-source` must remain pure and work with baseline estimates when preparation
is skipped. Preparation errors follow normal acquisition failure and cleanup.
Plan-only explanations can prepare estimates but open no execution cursors.

Each region's `:estimation` reports the decision/reason, actual `:requests` and
`:elapsed-ns` (including quotes and preparation), `:estimated-provider-ns` for
performed requests, and the heuristic `:budget-ns`. These observations remain
separate from access cardinalities and executed cursor work.

Smaller qualifying counts come first. Missing, unknown, or expired counts follow
qualifying ones and use structural ordering among themselves.

Native reads count their rows when the value is known before execution: a
constant or captured scalar is counted from the attribute-value index, and a
range filter on a long or instant value from the index range. Other types,
including custom ones, are not counted, so planning never calls user code. A
counted provider scan of at most 256 rows runs before native reads only
when it is smaller than every counted native read. A dependent lookup with
an unknown count whose keys all come from native reads that run first ranks
as if it returned one row per key of the smallest counted read. When the
query's input relation has several rows, a native read that shares none of
its variables waits for keys rather than multiplying the rows. A negation's
body is tested against every row of its parent, so its native reads wait in
the same way; there, and with such an input relation, native reads that
lead to a key a provider access requires run right after the lookups that,
keyed by the inputs alone, bind their own keys. A call to a rule inside
`not` is inlined like any other call. Native reads
keyed by input values run in order of the attribute's rows per value,
fewest first. A read of an untyped attribute keyed by bound values scans
the attribute once and joins it by hash, since such values have no index
range. These are advisory: the scheduler still proves every dependency.
Explanations report `:selection :cardinality` when qualifying counts rank
candidates, otherwise `:selection :structural`. Fresh time hints additionally guide complete-path
lookahead as described below. Transfer-byte fields remain diagnostic. A
statistical zero is still executed and
cannot prove an access empty, supply a dependency, or change coverage checks.

Bounded lookahead compares at most 16 distinct starting sources, prioritizing
filtered accesses and connected dependent paths using the
remaining 4096-state feasibility budget and a 20 ms allowance checked between
attempts. It propagates row counts through dependent joins, sums input/output
row work, and tracks peak estimated tuple count. Fractional dependent fan-out
can reduce the propagated tuple count, which floors at one; zero never suppresses required work. Missing or expired counts,
unmodeled local producers, and unknown selectivity for a second independent
scan retain the original feasible plan. Regions with at most eight work items
and 32 choices use a 1 ms optional allowance and at most 128 additional checks,
unless they contain more than two conditional unions. Those use the regular
bound because their alternative binding interfaces can depend on each other.

With `:planning :cost-model :elapsed` (the default), a baseline path whose
accesses all have fresh cardinalities and complete time hints enables time
ranking. An independent access costs `startup-ns + run-ns`; a dependent access
costs `ceil(input-tuples / effective-binding-rows) * startup-ns + input-tuples *
per-binding-ns`. Effective binding rows are the smaller of the query and
provider logical binding caps. Backend request splitting is already included
in the provider's per-binding hint, so its per-request binding cap does not
multiply cursor opens. Request counts propagate using the same batching rules
when supplied. Missing or stale time hints on the baseline select cardinality
ranking for the whole comparison; attempts with incomplete timing cannot
replace a fully timed baseline.

The time score adds `:local-row-ns` per estimated input and returned row and
`:local-column-ns` per required input and returned column, including core
residual inputs. Defaults are 1000 and 250 ns respectively; both accept
nonnegative integer overrides under `:query-source :planning`. These are
heuristic CPU weights, not measured operator runtimes. Set `:cost-model
:cardinality` to retain row-work ranking. Timed ties use row work and peak
estimated tuples. Costs saturate at finite double bounds. Skew, correlated
selectivity, transfer-byte costs, and complete backend execution prediction
remain unmodeled; the search does not guarantee a global minimum. Opaque
handles and sessions are never compared or hashed.

Flat positive unions can retain independent and bound alternatives when the
root also contains scoped or scalar operators. If a complete root cost is
unavailable, the selector may compare a closed mandatory prefix: all local
external accesses, eligible unions, and transparent `identity`/`ground`
bindings must finish before every opaque suffix operator. The typed dependency
scheduler validates this additional ordering; a cycle or unavailable estimate
declines the comparison. All scoped bodies, outputs, and qualifications remain
in execution. Scalar bindings also remain executable, including nil filtering;
their advisory model propagates at most one row and tracks their output columns.
This does not remove unobserved OPTIONAL bodies or infer their selectivity.

Explanations expose `:join-cost` with `:work-rows`, `:peak-rows`, `:access-ns`,
`:local-ns`, `:estimated-ns`, `:estimated-opens`, and `:estimated-requests`.
Prefix comparisons additionally report `:cost-scope :mandatory-prefix`;
their costs exclude the opaque suffix and are not whole-query predictions.
`:union-selection` reports the comparison scope, original/candidate/selected
costs, bounded candidate search, and chosen binding inputs.

### Aggregation before cross-source joins

A grouped query whose aggregated variables all belong to one entity `?t` of
one source `$S` can aggregate that source's part first. The planner considers
this rewrite after capturing the original bindings and validating the source
descriptors. Pricing, partial aggregates, rule variants and the final join
share the same sessions, native read views, cursor permissions and resource
limits within an attempt.

The planner asks `$S` to estimate the grouped part through
`IRelationalEstimateSession`. Pricing opens no cursors. If the estimated
groups are fewer than one eighth of the rows before grouping (`:join-rows`
or an ungrouped probe), the planner can execute the priced aggregate plan
directly. A provider can decline initial pricing by returning `nil` or
reporting `:query-source/unsupported`. Ordinary placement then uses the
original capture and sessions. Cancellation and all other provider errors
stop the query, including quota failures during estimation. The planner
can skip a probe before calling the provider if it lacks scratch space.

A filter on the rest of the query can restrict the
source by join keys, so the planner tries ordinary placement first in
that case.

If ordinary placement exceeds `:retained-bytes` or `:spill-bytes` before
delivering any rows to the caller, an eligible query can retry with the
split plan. A retry uses the admitted inputs and accepted definitions,
acquires fresh sessions and keeps the remaining time and external request
budget. If a one-shot source cannot be acquired again, the original limit
failure is reported.

Joins with another compute context, and joins with native data, are split;
joins within one context delegate whole. A fragment plan may already group
a native join's source part, so when the rest joins only native data the
split runs up front only if the query has `:having`, which fragment plans
decline; otherwise it is the memory fallback alone. The `$S` patterns
on `?t`, and the scalar predicates over their variables and scalar inputs, run
as a child query grouped by K: the variables of that part that the rest of the
query or the result uses. The child query shares the invocation's control and
limits, so a source that delegates whole queries computes the groups itself.
The rest of the query then reads the partial rows as a relation input, with K
outside the result in `:with`, and adds the partials. Partial rows are
retained like any intermediate rows but are not results: `:result-rows` and
`:result-bytes` count only the final rows.

Rule expansion requires every argument in the call to be a variable or
`_`. Calls with constants stay intact because substituting a constant into
a rule body could put it in a function's output binding. Single-body rules
are inlined first, so their `$S` patterns can join the part. An absence on
`?t`, such as `(not [$S ?t :a _])`, joins the part as a column test.

A call to a rule with several bodies, none of which calls a rule, expands
into one query per combination of bodies (at most eight). When each splits,
and every two of them are disjoint on `?t` (one requires an attribute of
`?t` whose absence the other requires), each runs split without `:having`,
and a final query adds their aggregates per group, with the original
`:having`. Disjointness makes the sum exact: no `?t` contributes to two
variants.

Two variants whose source parts are equal up to renaming, except that one
binds grouping key `?v` with `[$S ?t :a ?v]` where the other has
`(not [$S ?t :a _])`, read `$S` once. The fused part replaces the pattern
with an optional fact, so `?v` is nil when `?t` has no `:a`. Its rows with
a value are the first variant's partial rows; the rest, without the `?v`
column, are the second's. Each variant's rest of the query then runs over
its share. Values are never nil, so the shares cannot mix. The pair fuses
only when a source offers a priced plan for the entire fused part.
Otherwise each variant reads its source alone. An explanation lists the
fused pairs under `[:pre-aggregate :fused]`.

When a split retries a query after a memory limit, the planner checks
whether the rest of the query can run without the partial rows. Before
acquiring sessions, it skips the key pass if any remaining clause uses a
partial-row column that no remaining data pattern binds. Datalevin reads
keys only if the aggregate source supports relational requests, sets
`:datalevin.query.source/values-relational?` and returns a positive group
estimate within the available planning budget. The key pass projects the
grouping keys bound by the remaining data patterns. It shares the retry's
sessions and requires repeatable reads. It uses a 256 MiB retained memory
cap and `:prefer-joins?` (see the planning options).

If there are at most 65,536 key rows and the estimated group count exceeds
eight times the key row count, the relational request includes
`{:kind :values :variables [...] :tuples [...]}`. The provider must keep
every row that matches a tuple under Datalevin's equality rules. It may
keep extra rows, which the rest of the query drops, and must decline the
request if it cannot guarantee this. A fused pair uses both variants' keys
on their shared variables, excluding the fused attribute. If the key pass
hits a limit or cannot be planned, the split retries without it. A plan-only
explanation skips the pass. An explanation reports the key count as
`:key-values`, for a split under `:pre-aggregate` and for each fused pair.

A relation of variables, without aggregates, `:with` or a result window,
that calls such rules is the set union of its variants, disjoint or not.
When the query as placed runs out of memory, it reruns once per variant,
since a body alone can plan better, for example as one relational query.
Each variant's output stays charged against the invocation's result limits
after its cursor closes. A row returned by two variants is charged twice.
In an executed explanation, top-level `:result-rows` counts distinct rows
in the union. Each plan under `:rule-variants` reports its own row count
before the union removes duplicates.

The rewrite applies only when it gives the same answer: `?t` is in `:find`
or `:with`, the rest of the query does not use `?t` or the aggregated
variables, every K variable is the value of a cardinality-one attribute of
`?t`, other `:with` variables are grouping variables, and each aggregate is
`count` or a `sum` of a `:bigdec` attribute without a bound
`*math-context*`. Each `?t` then has one K value, and each (K value, group)
pair contributes once, as each `?t` did. Long sums can overflow at a
different step, and floating sums depend on order, so they stay unsplit.
The child query takes only sources and scalars, so a collection, tuple or
relation input that binds a variable of the `$S` part would restrict rows
only after grouping; such queries stay unsplit, while bindings of the
rest's variables stay in the outer query. A K variable given as a scalar
input also stays unsplit, because the partial rows bind K in the outer
query.
`:having` may test the aggregates that `:find` returns; it tests their
combined values. Queries with ordering, limits, or other find shapes stay
unsplit. Set `:planning {:pre-aggregate? false}` to disable the rewrite.
An explanation of a split query adds `:pre-aggregate` with the child
query's explanation and the shape of both generated queries: `:find`,
`:with`, `:in`, and clauses with every constant except pattern attributes
shown as `_`. Their `:query-source` options, including authorization, are
not shown. A plan-only explanation plans the outer query over no partial
rows. An executed explanation feeds the inner stage's actual rows to the
outer stage in the same pass. Only execution can show a memory fallback.

A nested grouped `q` can use a batched lookup when a mandatory outer EAV
pattern restricts its single group key by a literal attribute value. The
compiler maps the outer binding to the inner key by its position in `:find`.
It compares an independent scan with the cost of fetching all witnesses for
the distinct keys. A selected lookup retains the inner `:with` variables,
aggregates each group once, and joins the results back to the original outer
rows. Filters on aggregate results still run after grouping.

This comparison applies to a single grouped site with a fact-only body,
repeatable snapshot access, and fresh estimates for both the scan and the
lookup. The compiler skips the comparison for checked-long sums and averages,
untyped arithmetic, and exact decimal averages, where evaluating a discarded
group could raise an arithmetic error. In `d/explain`, `:grouped-selection`
reports the cost comparison and the grouped operator's `:binding-inputs`
identifies the selected outer key.

Small unordered relational windows can additionally select `:key-demand`.
The policy requires zero offset, plain distinct find variables, and no `:with`,
return map, aggregate or rule. With a limit of at most 256, it can use a
mandatory key shared by at least two homogeneous positive unions. With a limit
of at most 512, it can also use all output columns of the first independent
access when the rest of the selected plan consists of dependent accesses,
bound positive unions and supported scalar bindings. This keeps related
values together when later unions require different keys. Every acquired group
must offer snapshot consistency and repeatable ordinary cursor permissions.
Qualification accesses must declare identical replay. Declining capabilities
keep the ordinary complete plan.

The optimizer ranks existing producer branches by captured independent row
estimates, asks the existing exact relational-window interface for distinct
keys, and supplies those keys to captured bound qualification interfaces.
It retains the complete original body, including every OPTIONAL qualification
and absence check. Final projected distinctness determines when demand is met.
Exhaustion of one producer branch is not global exhaustion: incomplete branches
continue with larger windows, and all branches of the selected mandatory union
must exhaust before an undersized answer is complete. Duplicate keys in an
advertised finalized source window are invalid, not an exhaustion certificate.

Both qualification and its ordinary fallback use one descriptor capture,
the same acquired sessions and native snapshots, binding identity space,
authorization, cancellation, deadline and resource ledger. All query regions
and both complete alternatives are audited before a producer cursor opens.
Intermediate keys do not spend public result-row quotas. Per-window workspaces
release temporary tuples while the shared bounded result collector retains
only the requested distinct rows. A later window decline or a bounded probe
allowance returns to the retained ordinary plan; malformed data, cancellation
and resource failures remain query failures. Fallback uses the remaining
invocation budget and is not a promise that additional speculative work is free.

`:operators :key-demand` identifies the selected key or tuple columns, initial window size,
producer regions and advisory row counts. Execution adds actual window and
qualified-key counts and any fallback reason. The ordinary and parameterized
region graphs have distinct program IDs in explanations. The policy composes
the existing window, binding, qualification and distinct operators; it adds no
provider protocol or result cache.
`:estimated-access-ns` is the selected access-time component when known.
`:cost-search` includes `:model :elapsed|:cardinality`, `:evaluated`, `:states`,
`:elapsed-ns`, and `:starts`.
Each bounded start diagnostic contains only covered core work IDs, status and
estimated row work/peak counts; it retains no provider handles or sessions. Selection is
`:join-cost` when lookahead changes the baseline; otherwise existing
`:cardinality`/`:structural` selection remains. `:planning-time-ms` includes pure
provider plan construction, response capture, and scheduling. Estimate
preparation remains separately reported under `:estimation`.

Structural ties are ordered by source, region, and lowest covered pattern ID. For the
same first work item, entity lookup and dependent joins precede value lookup, then attribute
enumeration. Within the same kind, wider pattern coverage precedes narrower
coverage; canonical structural identifiers break ties. Provider response order,
opaque handles and labels do not determine structural ordering. The dependency
search backtracks to find complete nonoverlapping coverage within its 4096-state
bound. Failure to find a feasible complete plan is `:query-source/unsupported`.
This does not promise minimum latency or a globally minimum number of opens.

### Optional source-native text extrema

`IQuerySourceTextExtrema` adds `-text-extremum [session request]` for explicitly
requested source text ordering. `:native-extrema` maps a `min`/`max` input
variable to a captured alias and string-valued mapped attribute. The core
validates this configuration and session capability during compilation,
including plan-only explains. Explicit unsupported requests fail. Whole-query
and mixed-source delegation currently decline these requests so the terminal
core reducer owns the specified semantics.

After normal query execution and find/with distinctness, the shared aggregate
processor reduces each complete group. Requests contain unchanged authorized
session context, captured descriptor, source symbol/fingerprint/scope,
`:attribute`, `:operator :min/:max`, and `:values` (1–256 owned strings, further
bounded by binding rows/bytes). The source returns an exact member under the
attribute's deterministic total ordering. The core validates membership and
retains the winner before releasing each bounded request. It combines chunk
winners using the same operation; grouping, windows and return shape continue
through the shared processor. Provider calls use invocation cancellation,
request and memory accounting, and the already acquired read view. No answer
cache, new source acquisition or I/O during planning is permitted. An empty
aggregate group does not require a source read.

### Optional regional join alternatives

`IQuerySourceJoinPlanning` adds pure
`-plan-joins [source session request]` after all sessions are acquired and normal
fact alternatives captured. It is currently called for root conjunctions with
2–32 aliases in one session. The request retains the coordinator's descriptor
and scope and adds `:datalevin.query.source/region-sources`, a vector of captured
`{:symbol $alias :descriptor ...}` entries. Every pattern has `:source-symbol`;
predicate IDs remain region-local and original predicates remain in core.

Return `{:alternatives [...]}` or `{:alternatives []}` to decline. These use
ordinary session-owned handles and cursor/binding lifecycles, with
`:access {:kind :join :anchor-clause ...}`. A join covers patterns from at least
two aliases and declares nonempty `:requires`; the typed scheduler must prove
their availability. Validate every contributing descriptor against the acquired
views. No new scopes, hidden inputs, row answers, source reads, or native
callbacks are allowed. The coordinator's remaining candidate quota bounds the
response; ordinary alternatives remain available. Explanations identify
`:covered-sources` separately from the coordinator `:source`.

Root output requirements include live projection/with variables, actual input
keys, core operator variables, and cross-source join variables. Internal fused
identities need not be exported. Residual clauses and all explicit dependencies
still require their variables. Child regions retain conservative contracts
through rule/branch boundaries. A provider can continue returning extra columns.
Physical conversion and error checks must not be lost through output pruning.

<a id="105-dependent-access-and-binding-batches"></a>

## Dependent access

An alternative is dependent exactly when `:requires` is nonempty. Declare only
variables supplied by the request's typed `:available-inputs`, then wait for
core to provide their actual values at open. A required variable may also be
returned, but each returned value must equal its associated input under shared
query-key equality.

For an entity lookup, change the scan example's required inputs and access:

```edn
{:requires [{:variable ?item :type :long :nullable? false}]
 :access {:kind :entity-lookup :anchor-clause 0}}
```

Use a distinct alternative ID and the dependent estimate shape. All remaining
fields are still required. The plan must not assume an input exists just
because it could potentially be supplied.

Core deduplicates ordered input tuples with shared query-key equality/hash,
retains their association to all outer rows, and fans matches back out before
projection, `:with`, or aggregation. An empty dependent input opens no cursor.
Do not use a hidden callback into the outer query or silently drop unsupported
keys. Exact no-match proofs, another complete path, or rejection are required.

A dependent open adds a nonempty binding vector:

```edn
{:bindings [{:binding-id 7 :values [101]}
            {:binding-id 8 :values [102]}]}
```

Binding IDs are opaque query-local nonnegative signed-64-bit integers. Each
open has unique IDs and unique typed input tuples. Values are fixed-arity
vectors in `:requires` order. Borrow them until cursor close; copy and account
for them if retaining them longer. Input-free opens omit `:bindings` entirely.

The effective input row/byte caps are the minimum of query limits and the
alternative's `:max-binding-rows`/`:max-binding-bytes`. Core splits by both.
A single oversized key fails. The provider must respect
`:max-request-binding-rows` when splitting a legal open into backend requests;
`1` supports an endpoint without bulk lookup. Each page, retry, and split
request acquires its own request permit.

<a id="6-cursor-requests-and-owned-batches"></a>

## Cursor batches

### Opening a cursor

`-open-cursor` receives the common context and these fields:

```edn
{:alternative-id :item-name/scan
 :plan plan-handle
 :source-symbol $items
 :definition-fingerprint "sha256:<definition-digest>"
 :scope-id "catalogue:all-items"
 :region-id 4}
```

Dependent opens additionally contain `:bindings`; explicit consumption-group
sessions additionally contain `:consumption-group`. Both fields are omitted
otherwise. There are no planning clauses, descriptor, demand, or available-input
fields on open. Known planning constants remain in the selected handle.

Validate handle ownership, source/region/scope, captured fingerprint, common
context, and any group/input contract before doing I/O. Core forwards the
selected handle by identity. A runtime binding is not permission to replan,
change coverage, refresh metadata, or switch read views.

### Fetching and handing off batches

`-next-batch!` receives `{:control control :max-rows n :max-bytes b}`. These
caps are requirements, not hints. Return one batch at a time:

```edn
{:columns [{:variable ?item :type :long :nullable? false}
           {:variable ?name :type :string :nullable? false}]
 :rows [[101 "Notebook"] [102 "Pencil"]]
 :row-count 2
 :byte-count computed-charge
 :reservation reservation-token
 :exhausted? false}
```

Columns exactly match the selected alternative in order. Rows are owned
fixed-arity vectors of values satisfying their declared types/nullability.
Counts must be exact and within the fetch caps. Return no lazy rows, JDBC
buffers, foreign pointers, or borrowed Arrow memory. Copy reusable buffers and
mutable values before handoff; they must remain valid after the next fetch and
after cursor/session close.

Dependent batches also contain `:binding-ids`, parallel to `:rows`. Every ID
must belong to the current open. Multiple rows per ID and identical rows for
different IDs are legal; do not infer association from output order or values.
Input-free batches omit this field entirely.

The final batch has `:exhausted? true` and may contain rows. An empty dependent
final batch has both `:rows []` and `:binding-ids []`; zero-match bindings need
no placeholder rows. An empty input-free final batch omits IDs. Empty non-final
batches and `nil` exhaustion are invalid. After a validated final batch, core
closes the cursor and does not advance it again.

Use the public charge helpers for the actual owned values:

```clojure
(source/batch-charge-bytes columns rows)             ; input-free
(source/batch-charge-bytes columns rows binding-ids) ; dependent
(source/binding-charge-bytes requires bindings)      ; dependent open
```

`:byte-count` is the helper's conservative retained-memory charge, including
containers, metadata, and retained backing, not wire bytes. A small `subvec`
can retain a large parent; detach it or account for that backing. Custom values
must supply their retained charge. An individual value too large for the cap
fails with `:query-source/limit`.

Reserve before allocation/work, including scratch buffers and copies. A returned
batch transfers a live reservation covering at least its byte charge and one
`:in-flight-batches` unit on this query's ledger. Core accepts that ownership
once and releases it after consumption or separately accounting for retained
state. **Do not release a transferred batch token from cursor/session close.**
Release your own reservations if handoff fails. For a zero-charge final batch,
`:reservation` may be omitted; empty dependent batches still have ID-container
charges, so compute the charge rather than assuming zero.

### Cursor metrics

`-cursor-metrics` returns all these cumulative fields, including after close:

```edn
{:batches 0 :rows 0 :charged-bytes 0
 :read-rows nil :read-bytes nil :external-requests 0 :elapsed-ns nil}
```

Known counters are nonnegative integers; unknown work is `nil`, not zero.
Distinguish physical read rows/bytes from transferred rows and retained charges.
Session setup is charged separately and must not be attributed to each cursor.
Metrics perform no I/O and carry no result data, credentials, or private text.
Ordinary `q` and plan-only `explain` need not request metrics.

<a id="7-resource-limits-early-stop-and-cancellation"></a>

## Resource limits and cancellation

The query-map `:query-source` option accepts these limits. The shown numbers
are current defaults for `:query-source {:limits ...}`; always honor the
effective request values. The map below is also the complete default `:limits`
map supplied to provider callbacks.

```edn
{:batch-rows 4096 :batch-bytes 1048576
 :binding-rows 8192 :binding-bytes 16777216
 :in-flight-batches 2
 :retained-bytes 1073741824 :spill-bytes 1073741824
 :result-rows 1000000 :result-bytes 67108864
 :external-requests 1024 :concurrent-requests 4}
```

The 1 GiB retained-memory default targets federation server workloads. It is
a conservative per-invocation accounting allowance, not preallocated heap.
Size the JVM for concurrent queries and override it for smaller deployments.
The final-result byte cap is independent of the retained-memory allowance.

All are finite nonnegative signed-64-bit integers. Batch/binding row and byte
caps, in-flight batches, and concurrent requests must be positive. Zero spill
disables spilling; a positive quota does not itself provide a spill operator.
Unsupported retention/spill shapes fail instead of exceeding memory limits.

Limits cover the whole invocation, including provider work, native joins,
residuals, and final results. Each charge lasts as long as what it pays for:
rows staged for a later step, such as a delegated fragment's rows before
they are shaped, or union branches before they are merged, release their
charges once the next step holds its own charged copy, or as its result
charges those same rows. Only the merged rows of a union count as results,
so a row two branches return counts once. A result processor's workspace is
released after it runs. Rows bound into a lookup borrow the immutable values
(numbers, strings, keywords, time values and custom values) of an earlier
step's owned rows without charging them again, and a native lookup's keys
are charged only while its scan runs. Nested
work shares the ledger and deadline; it
cannot reset spent requests or extend its parent. `:external-requests` is
cumulative and is not refunded. Other ledger categories count live usage.
Batch/binding caps are checked on each batch, separately from the ledger.
Existing query `:timeout` supplies the deadline.

| Public helper | Use |
|---|---|
| `(check-active! control)` | Before open/fetch and during lengthy decode or computation; throws on cancellation, timeout, or closed invocation. |
| `(cancelled? control)` | Read cancellation state. |
| `(remaining-time-ms control)` | Nonnegative remaining time, or `nil` without a deadline. |
| `(register-cancel! control callback)` | Register a prompt, thread-safe cancellation callback; returns a registration. |
| `(unregister-cancel! registration)` | Idempotently remove it; an already dispatched callback may still run. |
| `(reserve! control charges)` | Atomically reserve all requested resource categories, or throw without charging. |
| `(release! reservation)` | Idempotently release live charges; never refunds spent requests. |

Register cancellation **before** blocking acquisition or I/O, including pool
checkout before a session exists. A callback receives a redacted reason map
with `:error` and `:phase`. It must signal backend cancellation promptly without
waiting for the blocked operation's execution lock. Registration after
cancellation signals immediately; callbacks must tolerate cleanup races.
Unregister on completion/failure. Core also signals acquired sessions through
`-cancel-session!`, retaining that registration through session close.

A backend that cannot make acquisition and ongoing I/O deadline/cancellation-aware
cannot be offered as a conforming access. Cancellation, timeout, limits,
snapshot loss, and provider errors fail the whole query. Previously received
rows must not become unmarked partial success.

`d/q` materializes results before returning. Result-size quotas are overflow
errors, never silent truncation. A semantic query `:limit` is applied after the
required joins and residuals; when core can safely stop early, it closes the
cursor without claiming full source exhaustion. Support close at any point.

<a id="8-caching-errors-and-explanation"></a>

## Errors, caching, and explanation

Raise `ex-info` with a stable `:error` and a structural `:phase`. Use non-secret
messages and context; backend messages, SQL, URLs, and causes may contain
credentials or data. Core supplies query/source/region/alternative context and
redacts provider failures. Cleanup errors remain secondary.

| Error category | Use |
|---|---|
| `:query-source/version` | Unsupported SPI revision. |
| `:query-source/unsupported` | Capability, query shape, read requirement, or complete plan unavailable. |
| `:query-source/invalid` | Malformed envelope/value or violated logical guarantee. |
| `:query-source/unauthorized` | Access denied. |
| `:query-source/stale-definition` | Captured definition no longer matches. |
| `:query-source/snapshot-lost` | Required pinned view lost. |
| `:query-source/incomplete` | Access cannot return all promised matches. |
| `:query-source/arithmetic` | Arithmetic error, such as an aggregate overflow under the [numeric aggregate contract](query.md#numeric-aggregate-contract). Core raises it for native arithmetic; a provider raises it for the same failure in delegated work. |
| `:query-source/limit` | Resource quota exceeded. |
| `:query-source/cancelled` | Invocation cancelled. |
| `:query-source/provider` | Other backend/provider failure. |
| `:query/timeout` | Existing query deadline exceeded. |

Any external-source dependency bypasses query-result caching. Definitions,
source objects, and session IDs are not data-freshness tokens. Authorization
runs on every invocation. External plan/row reuse across queries is not granted
by this contract; native-only caching is unaffected.

Plan-only `d/explain` may acquire and authorize sessions, then plan and close
them. It opens no execution cursor. `:run?` defaults to `false`;
`:intermediate-counts?` defaults to `true` when execution is requested. Disabling
intermediate counts retains result sizes and provider cursor metrics.

Explain reports source read guarantees, selected alternatives, coverage,
required/returned variables, structural selection policy, advisory estimates,
limits, and—when executed—actual work. Estimates stay separate from observations.
Opaque handles, provider SQL, authorization tokens, bindings, and row values
are not displayed. Treat IDs and public definition/data-version tokens as
potentially visible; keep secrets out of them. Do not depend on the provider
`:explain :label` being displayed.

<a id="9-source-conformance"></a>
<a id="107-revision-conformance-and-failure-gates"></a>

## Testing an adapter

Test through public `d/q` and `d/explain` with a complete eager EAV relation as
the oracle. Test every advertised path independently; a scan passing does not
certify a lookup, and separate accesses passing do not certify fusion.
Preserve query-key equality and observable multiplicities when comparing
results, especially bytes, decimal values, and `:with`.

| Area | Cases to cover |
|---|---|
| Mapping | Stable/nominal identity, reference domains, exact conversion, absent/null values, empty and duplicate collections, and cardinality-many products. |
| Planning | No data I/O; unknown estimates; reordered alternatives; missing inputs/cycles; repeated clauses; aliases; rule/branch boundaries; invalid unused alternatives. |
| Dependent access | Duplicate outer keys and multiplicity, empty inputs, wrong/missing IDs, multiple matches, zero matches, input/output type agreement, full/tail and oversized binding batches. |
| Fusion | Fused/separate/eager parity; existence for `_` and hidden values; repeated patterns/variables; many-valued products; references; residuals; `:with`; rejection of unrelated entities or scopes. |
| Read guarantees | Shared alias view, independent source minima, weak pagination, pinned version loss, retries, and metadata drift. |
| Completion | Empty/final batches, page boundaries, backend caps, failed continuation, partial responses, and early close. |
| Ownership and limits | Mutable buffers survive advance/close; retained backing accounted; one-shot attempts; row/byte/request/rate/concurrency limits; no live resource leaks. |
| Cancellation and errors | Blocked acquisition/fetch/close, partial opens, cleanup failures, and no partial results or secret-bearing diagnostics. |
| Explanation | No cursor opens in plan-only mode; full coverage and input contracts; estimates distinct from actual metrics. |

Reusable test support lives under
[`test-src/datalevin/query/source`](../test-src/datalevin/query/source/):

- [`conformance.clj`](../test-src/datalevin/query/source/conformance.clj) offers
  `mapped-scan-semantics!` and `mapped-lookup-semantics!` for a source, its complete
  eager facts, and attribute roles. These use your adapter's own nominal values.
- [`mapped_conformance.clj`](../test-src/datalevin/query/source/mapped_conformance.clj)
  exercises public queries with descriptor/fact constructors and explicit
  fixture options. Read its constructor contract before adapting a provider.
- [`transport_conformance.clj`](../test-src/datalevin/query/source/transport_conformance.clj)
  exercises deterministic SQL, file, and HTTP transports. It does not replace
  integration tests against the actual backend.
- [`fake.clj`](../test-src/datalevin/query/source/fake.clj) is a deterministic
  eager fixture illustrating the current envelopes and accounting. It is test
  support, not a production adapter.

From a Datalevin checkout, the core entry-point smoke suite is:

```sh
lein test datalevin.query.source-smoke-test
```

Keep provider-specific fixtures, fault injection, backend integration, and
performance evidence with the adapter project. Test-only helpers are not part
of the runtime SPI and must not become production dependencies.

Features outside this reference—such as borrowed batches, delegated ordering,
arbitrary aggregation, and planning probes—require an additional supported contract.
See the [extensions appendix](query-source-extensions.md) for design proposals;
those proposals do not authorize current adapters to use their envelopes.

## Optional relational delegation

Revision 2 also supports an optional, whole-conjunction contract. Existing
adapters retain the ordinary EAV path. A source opts in by implementing
`IRelationalQuerySource/-plan-relational`; its acquired session also implements
`IRelationalQuerySession/-open-relational-cursor`.

By default, core considers this path for a flat conjunction whose sources all
belong to one physical session group, with no rules, scoped branches, or host
functions. A native database passed in but never named by the query does
not count as a source. A query over a single entity, without aggregates,
runs as fact access, unless its projection drops the entity: then it runs
here, so that the source's DISTINCT returns the repeated rows once. A `:having` predicate can run in core when all its
arguments are constants or projected aggregates and its operator is a
supported scalar call.
The opt-in scalar Boolean extension described below
also admits completely represented filter branches. Inputs must consist entirely of captured scalar values in a
single input tuple. A source may decline any shape by returning `nil`, before
acquisition or reads. Ordering combined with return maps currently uses the
ordinary path. Other ordering and public result windows remain core operations.

The planning callback is pure and performs no provider I/O. It receives the
prepared common context (including borrowed `:control`, read requirements,
and captured source descriptors), plus:

```edn
{:mode :relational :semantics-version 1
 :sources [{:symbol $orders :descriptor orders-descriptor}
           {:symbol $customers :descriptor customers-descriptor}]
 :clauses [{:id 0 :kind :pattern :source-symbol $orders
            :terms [[:var ?order] [:const :order/customer] [:var ?customer]]}
           {:id 1 :kind :pattern :source-symbol $customers
            :terms [[:var ?customer] [:const :customer/name] [:var ?name]]}]
 :bindings {}
 :find [{:kind :variable :variable ?name}
        {:kind :aggregate :operator :count :variable ?order}]
 :with []
 :columns [{:variable ?relational_result_0 :type :string :nullable? false}
           {:variable ?relational_result_1 :type :long :nullable? false}]}
```

Patterns include their source alias. Predicates use the ordinary version-1
binary predicate envelope and remain within the conjunction. Core exports
only variables visible in the fact patterns and substitutes captured scalar
bounds; another operator's possible output never becomes a constant. Original
parser nodes, scoped bodies, native sources, and host callbacks are not exported.

The matching development compiler also accepts bounded scalar AND/OR filters
when every source descriptor opts in with
`:datalevin.query.source/boolean-filters-relational? true`. It exports logical
clauses as `{:kind :boolean :operator :and|:or :clauses [...]}`; leaves use the
ordinary scalar predicate envelope. Top-level logical clauses receive ordinary
clause IDs. Nested leaves remain within their Boolean parent. There is no
provider I/O or new execution operator: a provider either implements the complete
filter as part of the relational plan or declines it.

Every referenced variable must already come from outer fact patterns, and all
union exports must belong to those variables. Branch facts, host functions,
negation, rules, unsupported predicates, and comparisons over optional nullable
projections retain core execution. The compiler bounds the complete logical
forest to 128 nodes, logical depth 16, and 32 branches per OR. Providers must
validate the logical tree as well as every leaf. Overlapping OR branches filter
one outer witness once; they do not introduce SQL UNION bag multiplicity.

The initial projection grammar accepts variable projections and unary
`count`, `count-distinct`, `sum`, `min`, and `max` aggregates over variables.
This is a request grammar, not a promise that every provider supports every
aggregate or type. Count columns use logical `:long`; other aggregate columns
use `:data`, with nullable min/max. Providers must return exactly the requested
column schema and decline any expression whose semantics are unproved.

A successful planning response is exactly:

```edn
{:plan provider-owned-value-tree :columns requested-columns}
```

The plan must be a map containing only owned row-value trees. Connections,
functions, borrowed resources, and opaque handles are invalid. Core admits the
borrowed response including backing storage, copies its values, and retains
the owned plan under the query memory ledger. The plan remains private to the
adapter; core does not interpret provider instructions or SQL. No candidate
estimates or alternative ranking are involved in this optional path.

After acceptance, core acquires and authorizes the normal session group once.
The open contains the captured common context, `:plan`, `:columns`, first
source's symbol/fingerprint/scope, `:region-id 0`, and
`:alternative-id "relational"`. There are no dependent `:bindings`. The
session must validate the entire plan against its authorized views and pinned
snapshot. This version uses the session's default consumption resource and
reserves one open through the standard consumption ledger.

The returned cursor implements `IQuerySourceCursor` and emits ordinary owned,
typed, nondependent batches. Existing row/byte bounds, request admission,
cancellation, reservation transfer, and close rules all apply. Core applies
`HAVING` to each validated group before retaining it. When core applies
`HAVING`, it also owns the result window. Core uses the shared final result
processor for shapes, return maps, ordering, offset,
and limit, and enforces final result and retained-memory quotas. Plan-only
explain acquires the read view but never opens an execution cursor. Explanations
identify this path with `:policy :relational-v1` and retain structural metadata
and validated counters; plans, SQL, parameters, and authorization stay private.

The provider implements the complete conjunction exactly. Shared variables
use query-key equality, pattern constants use predicate equivalence, null
contributes no fact, and reference domains remain nominal. Establish distinct
tuples across the find variables and `:with` variables before grouping;
`count-distinct` uses aggregate equivalence separately. Empty input creates no
groups. Do not replace these rules with SQL's default numeric scale, collation,
null, empty-aggregate, or arithmetic behavior unless equivalence is established.
Input conversion and row-size failures must remain enforced during aggregation.

The [numeric aggregate contract](query.md#numeric-aggregate-contract)
applies to complete fragments and partial results. Prove equivalence for
each provider, operation and input type before delegation. Otherwise decline
the aggregate and let the core reduce the original typed contributions.
Run the [shared vectors](../test/data/numeric-aggregates.edn) against the
local and provider paths. Check the plan as well as the result so a local
fallback cannot be mistaken for a successful pushdown.

- Keep floating `min` and `max` local until the provider reproduces native
  comparison and tie selection for NaNs and both zero signs in both orders.
  An unordered SQL scan gives no common order for a hidden aggregate.
  Either enforce the same order for every aggregate and the local fold,
  or prove order independence for the admitted inputs.
- Check distinctness before reduction, including floating keys and `:with`.
  For floating sums, verify NaN propagation, opposite infinities, overflow
  and signed zero through the actual transport. A tolerance in a numerical
  test cannot establish safe pushdown.
- Decline ordinary PostgreSQL floating `sum` at planning time. Two maximum
  finite doubles raise `22003` where the native sum returns positive infinity.
  Retrying after an error would require a second read. Casting inputs to
  `numeric` also changes the arithmetic. For `[1e16 1.0 -1e16]` in that
  order the native sum is zero and the decimal sum is one.
- Keep `variance`, `stddev` and `median` local. The current projection grammar
  does not request these aggregates.
- For integer sums, verify exact accumulation, intermediate overflow and the
  decoded result type. A wider exact accumulator needs a proof that any
  native overflow remains observable. For example, with nonnegative inputs
  the final range check detects every overflowing prefix.

### Streaming reductions

`(d/q-reducible query & inputs)` returns a reducible over a query's result,
for `reduce`, `transduce` or `into`; each reduction runs the query once. When
the whole query is delegated as above, in `:relational` mode, and the cursor's
rows are already the distinct result rows (a relation or collection find
without `:with` outside aggregates, `:order-by`, `:limit`, `:offset`,
`:having` or a return map), core hands each validated row to the reducing
function as its batch arrives. It relies on the provider's distinct find and
`:with` tuples instead of keeping a result set. A keyed relational fragment
with the same find shape streams too, when its rows name their native group:
an aggregate's native find keys its groups, and otherwise the find
variables, with what they fix through `:cardinality :one` attributes, must
cover the native prefix tuple that keys a group. Each group is in one open,
so its rows cannot repeat in another. Only the batch in flight is
reserved; rows are not charged to `:retained-bytes`, `:result-rows` or
`:result-bytes`. A reduction asks for whole-query delegation even of a
one-entity query, which fact access would otherwise read. The reducing
function runs inside the invocation: the session, its snapshot, the deadline
and the ledger stay open until the reduction completes, and nested queries are
children of the invocation. A `reduced` value stops fetching and closes the
cursor. Each fetched page is still an external request, so bulk reductions
usually raise `:external-requests`. Any other plan reduces the ordinary,
retained result.

## Bounded relational results

Finite relational and fragment results use a budgeted distinct top-k collector.
It retains at most `offset + limit` distinct tuples and releases replaced rows
immediately. Unordered windows keep a bounded distinct prefix. All batches are
still consumed and validated, so a small result window cannot mask a later
provider error. Unlimited results retain the existing full-collection policy.

For nonaggregate relations with `:with`, core appends the witness variables to
the provider's `:find` and sends an empty `:with`. Distinctness and windowing
use the full tuple. Ordering still refers to the original visible columns.
Core removes the witnesses when shaping the result, so two entities with the
same projected value can occupy two places in the window. Aggregate requests
keep their `:with` variables for grouping input and window the final groups.

## Optional exact whole-query result windows

The matching development build adds `IRelationalWindowSource` with
`-plan-relational-window`. It reuses `IRelationalQuerySession` and ordinary owned
cursor batches, and leaves both older relational and EAV protocols unchanged.
Core tries this optional planner first for finite `FindRel` results, including
eligible single-entity queries. Nil declines to the ordinary relational planner.

The request is the whole-query relational grammar with `:mode :relational-window`
and `:window {:order [{:column 0 :direction :desc} ...] :offset 0 :limit 20}`.
Order columns are zero-based final find positions. Directions are `:asc`/`:desc`;
limit is a positive long and offset a nonnegative long. An empty order permits
any distinct result window. Dynamic scalar windows are resolved before planning.
Acceptance is exactly `{:plan owned-value-tree :columns request-columns}` and
promises the complete final window after find/with distinctness, grouping, and
projection. Apply offset exactly once. SQL ordering, equality, null behavior,
and decoding/conversion failures must be proved compatible; otherwise decline.
Ties need not identify a unique boundary subset; providers still promise
identical replay under the acquired session.

Core shapes accepted window rows with offset zero, retains at most the finite
window, and rejects a provider returning more than its requested limit. Existing
batch/result quotas, owned-buffer rules, cancellation, planning purity, scope
validation, and cleanup contracts apply. Plan-only explain does not open a cursor;
the normal `:relational-v1` region includes structural `:result-window` metadata.
Without acceptance, the bounded collector reduces host retention but cannot
reduce transfer. With acceptance, provider work may still scan/group/sort a
larger input, and providers must enforce their backend resource limits.

## Optional parameterized relational fragments

The matching development compiler adds `IRelationalFragmentSource` and
`IRelationalFragmentSession`. These optional protocols are independent of the
whole-query relational methods and leave the ordinary v2 EAV contract intact.
A provider without these methods receives the existing fact-access requests.

`-plan-relational-fragment` is pure: it receives common invocation/session-group
context, `:mode :relational-fragment`, `:semantics-version 1`, participating
`:sources`, flat normalized `:clauses`, captured scalar `:bindings`, `:find`,
`:with`, result `:columns`, and nonempty typed `:inputs`. It may decline with nil.
Acceptance returns exactly:

```clojure
{:plan {:provider/portable-plan ...}
 :columns request-columns
 :constraints {:max-binding-rows 256 :max-binding-bytes 262144}}
```

Plans contain owned value trees only. No provider data I/O or acquisition is
allowed during planning. Core currently isolates one external session group
from a flat native/local conjunction with a shared typed variable. Native
prefix compilation and execution use the existing shared compiler and pinned
read views. Source-specific joins and supported aggregate expressions stay in
the provider fragment. Aggregate arguments must be source-side variables;
unsupported functions, scopes, cross-boundary residuals, or types decline.

`-open-relational-fragment-cursor` receives normal common context, source/definition
fingerprint, scope, region, `:alternative-id "relational-fragment"`, the portable
`:plan`, result `:columns`, and a nonempty vector of typed `:bindings` with unique
IDs and query-key-distinct value tuples. Input values follow `:inputs` order.
Both provider constraints and invocation binding limits apply. Providers must
validate the plan against every acquired scope and own retained parameters,
including byte arrays, before returning from open.

The cursor returns **input-free ordinary owned batches** validated against result
columns. As in `:relational` mode, one open's rows are distinct over its find
and `:with` columns, group IDs included. There are no batch-level binding IDs: an aggregate can combine several
input keys into one result. Correlation/group IDs are explicit compiler-generated
long input/output columns. Every returned ID must belong to the current open;
core rejects IDs from other batches or unknown groups. Input IDs and source data
never appear in diagnostic output. Standard request admission, cancellation,
consumption permissions, batch ownership, snapshot, and close contracts apply.

Core uses opaque native group/witness IDs to preserve native find grouping,
`:with` multiplicity, and query-key distinctness before aggregation. A native
aggregate group is indivisible. Complete groups may share an input batch; if
any group cannot fit a binding batch, core falls back before source acquisition.
It does not assume unique customer names. Source-only `:with` variables remain
in the delegated projection; native-only witnesses are represented by an opaque
ID in `:with`. Non-aggregate fragments correlate rows back to their native
witnesses before shared final result processing.

When the keys do not fit one binding batch, an aggregate fragment may instead
run one input-free whole-query relational request (`-plan-relational`,
negotiated with the fragment plan) that groups partial aggregates by the
boundary variables. Core joins its rows, one per boundary key, to the native
groups and combines the partials with the shared result processor: counts and
sums add, minima and maxima reduce. This requires that every non-aggregate find
variable is native, that there are no native `:with` variables or native
inputs to source predicates, and that aggregates are `count`, `sum`, `min` or
`max`. Counts and sums combine only when the source's `:with` and aggregate
variables determine every boundary variable through `:cardinality :one`
attributes, so no source tuple contributes to two keys of a native group. A
provider without whole-query relational planning keeps keyed batches.
Disjoint inputs alone do not prove that partial sums or extrema can merge
under the [numeric aggregate contract](query.md#numeric-aggregate-contract).

A `where` that is one `or-join`, such as an inlined rule with several
bodies, runs as one fragment per branch. In a query without aggregates, a
branch that is not a fragment, because it has no native join key, can run as
one whole relational query on the same session instead. If some branch can do
neither, the whole union keeps the core path.

A relation without aggregates whose `where` holds one top-level `not` or
`not-join` can run as two queries on the same session. The negated body runs
once and returns the variables it shares with the rest of the query. The
other query returns its result and those shared variables. A row survives
when the body did not return its combination of shared values.

A `not-join` body inherits only the inputs listed in its join vector. Other
variables remain private even when they have the same name as an input.
For example, a body that uses the outer window bounds `?lo` and `?hi` for
each `?id` must declare `[?id ?lo ?hi]`. Each shared variable without a
single input value must be bound by a fact of the body.

Each query runs as a fragment or as one whole relational query. Otherwise
core tests the negative body against each distinct combination of shared
values. A body over native data alone runs first, as a native query, before
the rest is planned. Up to 65,536 of its rows then go into the rest's whole
relational request, when its sources set
`:datalevin.query.source/anti-values-relational?`, as
`{:kind :anti-values :variables [...] :tuples [...]}`: the provider may
drop a row whose values equal a tuple's, as Datalevin's equality would, and
must never drop another. Core still drops every returned row that matches,
so a provider may also keep rows it cannot compare exactly. The rest's rows
are filtered as they arrive, so only the survivors are retained.

Before that, a whole relational request can carry the negation itself. When
a `not` body holds facts alone, on sources whose descriptors set
`:datalevin.query.source/anti-join-relational?`, and every variable it
shares with the query is bound by the query's own facts, the request holds
an `{:kind :anti :clauses [...]}` clause: its patterns, whose variables are
the body's own except the shared ones. The provider keeps a row when no
combination of body facts matches its shared values, as SQL `NOT EXISTS`
does, and declines what it cannot express.

A negated body over sources may hold flat scalar calls, such as `tuple`
or arithmetic, as functions or predicates: core evaluates them on the
body's rows, with native semantics, so a zero divisor or an overflow fails
the query with `:query-source/arithmetic` as it would natively. A
`[(ground c) ?x]` with a non-nil constant and an output no other clause or
input names binds one value whatever the row, so the body is planned
without it, and a body of facts alone can still run in the provider. A negated call of a rule with several
bodies inlines as one negation per body, since no row matches the union
when none matches a body; a `_` argument becomes a fresh variable in each
body.

A relation whose `where` binds values with scalar functions, such as a key
built with `quot`, `-` and `tuple`, runs its other clauses as one query on
the session: a fragment or one whole relational query, returning the
variables the functions, the find and `:with` need, with the entity of each
pattern so that its rows need not be made distinct. Core plans the functions
and predicates in dependency order, just as it does after fact access.
A function with constant arguments supplies its result to each fetched row.
Arithmetic keeps native semantics, and no provider is asked to reproduce it.
Each function output must be bound by that function alone. A rule whose
bodies hold such functions inlines when each output a body brings stays
fresh in the expanded `where`.

All fragment opens use one authorized session group/snapshot. Native and external
stores still have independent snapshots. Empty prefixes produce no groups; they
still undergo normal external acquisition/definition checks. Plan-only explain
compiles the native prefix and acquires the source session but opens no cursor.
It marks the plan `:policy :relational-fragment-v1` and `:conditional-inputs true`,
since binding group sizes cannot be proven without execution.

### Placement across relational sources

After whole-query negotiation, the planner can compose exact, site-local
relations from the captured source groups. Each group uses its own authorized
session and snapshot. The normal result processor owns the final distinctness,
grouping, ordering and limit. The following access IDs appear in public
`d/explain` output.

| Shape | Planner decision |
|---|---|
| Two to four filtered dimensions with distinct integer join keys | Read dimension keys and projected witnesses, then apply independent membership predicates at the fact site. Rejoin the complete dimensions. An oversized domain or declined predicate can leave the fact access unrestricted on that axis. The region reports `:eligible-keys` and, after execution, `:applied-keys`. |
| An equality key with correlated integer ranges | A parameterized fragment can take a complete public input relation. Each input tuple carries its key and all its comparison bounds together. The usual binding limits and aggregate-group boundary apply. |
| Two sites sharing one integer or string key | Compare both driving directions. After reading the driver, use the actual distinct domain to choose one independent receiver read or batched restrictions. An empty domain skips the receiver read. |
| A site needed only to establish existence for a key | Project just the key. PostgreSQL can lower a bounded integer restriction on a single table to correlated `EXISTS`, retaining validation of qualifying witnesses. |
| Decimal SUM across tagged `or-join` branches | If each branch is site-local and a distinct constant channel tag contributes to `:with`, group and sum each branch with its local witnesses. The final sum includes the tag so equal subtotals from different branches both count. |

For the multi-site key rules, the PostgreSQL adapter advertises
`:datalevin.query.source/integer-domain-limit` (8,192). The two-site rule
admits up to 256 text keys per request. An optional
`IRelationalEstimateSession/-estimate-relational` call prices an already
negotiated relation on its acquired source group. It returns nil or a map with
nonnegative `:rows` and `:row-bytes`, positive `:request-ns` and
`:fetch-rows`. One call can issue one admitted metadata request. PostgreSQL
uses `EXPLAIN` without executing the SELECT. Group-count estimation can use
the underlying equality key and the same authorized filters.

A provider implementing `IRelationalFanoutSession` may also return
`:source-cost`, `:startup-cost` and `:join-rows` when a metadata request
includes `:receiver-work? true`. The first two use the receiver's own planner
units. The third estimates rows before final projection or reduction. Existing
four-field hints remain valid. A receiver can decline to provide a hint.

After the driver produces its distinct keys, the planner prices a bounded
batch and an independent receiver read. The PostgreSQL adapter can sample
up to 256 hash-ordered driver keys when the two costs disagree, a reduction
hides join rows, or a joined receiver needs several batches. The sample counts
each key's matching rows before projection and at the direct lookup tables
under the acquired authorization and snapshot. Stage zero describes the joined
fragment. Direct lookup stages carry the corresponding source alias. When a filter on
the key's identity table precedes a filter on a nonunique relation, an
additional stage measures the joined rows after the identity-table predicates
and carries their clause IDs. Missing keys contribute zero. The
session returns the sum and sum of squares for each stage, without exposing
individual keys in diagnostics. The planner projects to the actual key count
and uses finite-population sampling error to widen its cost comparison. These
intervals guide placement under skew and are not guarantees on unseen keys.

`-sample-relational` receives the remaining planning time in `:budget-ms`.
PostgreSQL encloses the query in a savepoint, sets a local statement timeout
and restores the transaction after the probe. A sample consumes up to three
admitted requests and also counts against the invocation's request ledger.
A planning budget of zero disables optional probes. The optional positive
integer `:source-ns-per-cost-unit` calibrates receiver cost units to nanoseconds
for comparisons at that receiver. Supply it only when appropriate for the
source being priced. Without calibration the planner compares transfer and
source cost separately. If uncertainty leaves the route unresolved, the
existing route takes precedence.

A PostgreSQL group advertising `:datalevin.query.source/integer-reference-key?`
can negotiate a private integer projection of a hidden, single-integer entity
reference. Both sources must declare the same complete reference type. This
also admits a two-site plan for ungrouped native text extrema when a filtered,
connected producer joins multiple co-located relations, exactly one equality
key crosses the boundary, and all aggregate values have the same owning site.
The original extrema session supplies the final collation. If the planner
retains ordinary execution after reading the driver, it reuses the acquired
sessions and the remaining estimate allowance. Before opening a speculative producer,
the planner can retain ordinary execution when transferring a complete filtered
multi-relation receiver is estimated cheaper than reading one full producer
key batch. A speculative driver read can close its
cursor early if its transfer cost already exceeds the estimated cost of reading
a filtered receiver. The ordinary plan receives no partial driver result.

Under `:query-source {:planning {...}}`, `:link-rtt-ns` overrides the
observed per-request time and `:transfer-ns-per-byte` prices both the keys
sent and the rows received (default 1 ns/byte). The elapsed-cost model includes
projected cursor opens, paged fetches and local row work. The cardinality model
uses projected returned rows. `:estimate-max-requests` and
`:estimate-budget-ms` bound additional estimate calls. With incomplete
estimates, the planner can still use an admitted exact restriction. Plan-only
explanation reports the chosen driver and a deferred receiver decision.
Executed explanation also reports the mode, distinct driving keys, batch count,
and the two costs when available. These estimates never establish emptiness,
uniqueness or the validity of a partial aggregate.

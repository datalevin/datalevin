# Datalevin for Python

Requires CPython 3.10 or newer. Install a wheel for your operating system
and CPU with `python -m pip install datalevin`. The wheel contains the Rust
extension and the embedded engine. No Java installation is required.

Pass a directory to `connect` for local storage, or a `dtlv://` URI to
use the Rust client against a Datalevin server. Local access, model
providers and UDF registries load the packaged GraalVM native library.
Close all handles before another process opens the directory. Calls
already in progress can hold the store lock until they finish.

`DATALEVIN_GRAAL_LIBRARY` overrides the packaged image. Set it only to the
absolute path of a trusted library from the same release. If a fresh install
reports a version mismatch, unset the variable and restart the process.

Use only one embedded binding per process. The Python extension, Node addon
and C library each initialize their own isolate. Loading more than one can
bypass database file locking. Use separate processes or a remote server
when combining bindings.

## Migrating from the Java bridge

This version removes the JVM backend, startup helpers, raw Java interop,
and JAR configuration. Rebuild local extensions and the embedded engine
together when upgrading a source checkout.

Use `DatalevinError` and its `type_name` field for engine errors.

Local and remote transactions support commit and rollback. End each one
before starting another writer on the same store. Prepared reads in local
mode reuse the supplied form and execute it against the current view.
Simulated database views are local and read-only. Transaction metadata
is attached to the report delivered to connection listeners in this process.

## Quick Start

```python
from datalevin import connect, q, tx

entity = q.var("entity")
name = q.var("name")
all_names = q.query(
    find=q.collection(name),
    where=[q.datom(entity, "name", name)],
)

with connect(
    "/tmp/dtlv-py",
    schema={
        ":name": {
            ":db/valueType": ":db.type/string",
            ":db/unique": ":db.unique/identity",
        }
    },
) as conn:
    conn.transact(
        tx.data(
            tx.entity(-1, {"name": "Ada"}),
            tx.entity(-2, {"name": "Bob"}),
        )
    )

    names = conn.query(all_names)
    ada = conn.pull([":name"], 1)

    print(names)
    print(ada)
```

Build forms with `q` and `tx` before opening a connection.

Each form holds an immutable snapshot. Construction
recursively detaches Python dictionaries, lists, sets, `bytearray`, and
`memoryview` values; mappings become read-only mappings, sequences become
tuples, and sets become `frozenset` values. Mutating an input container later
therefore cannot change an existing form, and `to_form()` does not expose a
mutable structural container. `q.kw()` and `q.sym()` tokens use Python value
equality and hashing. Non-structural objects such as backend handles are treated
as atomic values.

## Host functions and standalone indexes

```python
from datalevin import connect, create_udf_registry

registry = create_udf_registry()
registry.query_udf("math/double", lambda n: 2 * n)
opts = {":runtime-opts": {":udf-registry": registry}}
try:
    with connect(None, opts=opts) as db:
        query = "[:find ?v . :in $ ?n :where [(udf :math/double ?n) ?v]]"
        assert db.query(query, 6) == 12
finally:
    registry.close()
```

Use `predicate_udf`, `tx_udf`, `analyzer_udf` and `query_analyzer_udf` for
the other function kinds. Transaction functions take a read-only database
as their first argument. During the callback, use it to query staged data,
inspect the schema and read registered custom types. The view expires when
the callback returns. Return transaction data to apply changes. Callbacks
run synchronously and have no timeout. A callback that never returns can
hold the writer indefinitely. Set timeouts on any I/O inside a callback.

For a local KV handle, use `kv.new_search_engine(opts)`,
`kv.search_index_writer(opts)` or `kv.new_vector_index({":dimensions": 3})`.
Commit the writer before searching. Close indexes explicitly or close
their owning store. Use `new_llm_provider({":model": "/path/to/model.gguf"})`
with `generate_text(prompt, max_tokens)` or `summarize_text(text, max_tokens)`.
Use `new_embedding_provider(spec)` with `embed_text(text)` or
`embed_texts(texts)`. Both providers support `with`.

Keep the registry open for the lifetime of its stores. Avoid starting another
write on the same store from inside a callback. Remote databases require
functions installed on the server. Only descriptors and serialized values
cross the network.

## Prepared reads and acknowledgement-only writes

`Connection` and `Database` expose `prepare_pull(selector, opts=None)` and
`prepare_query(query)`. `KV` and `KVTransaction` expose
`prepare_get_value(dbi_name, k_type=None, v_type=None, ignore_key=True)`.
The same names are available as top-level helpers, with the connection,
database, or KV handle as their first argument.

```python
read_person = conn.prepare_pull([":name", ":age"])
person = read_person.execute([":name", "Ada"])
lookup = conn.prepare_query(
    "[:find ?age . :in $ ?name :where [?e :name ?name] [?e :age ?age]]"
)
age = lookup(["Ada"])
```

Prepared queries accept EDN or typed `q` forms. Execute with a list of the
remaining `:in` values, excluding the database, or `[]` when there are none.
Results and input conversion match ordinary queries, including dynamic
`:limit` and `:offset` bindings. Prepared objects can also be called directly
or passed to `execute_prepared(prepared, input)`.

A local prepared pull or KV read accepts `execute(view, input)`, also exposed
as `execute_prepared(prepared, view, input)`, to read an explicit transaction
view. Prepared queries and remote preparations do not accept explicit views;
prepare them from the transaction handle instead. Keep the owning store open.
Prepared reads require no separate close, and transaction-bound reads retain
the transaction's lifetime and thread restrictions.

`kv.update(dbi_name, key, fn, k_type=":data", v_type=":data", *args)` and
`update_kv(kv, ...)` atomically replace one value and return `":transacted"`.
Pass a Python callable to `kv.update`. The callback receives the old
value (`None` for a missing key) and any extra arguments. Exceptions
abort the transaction. Source strings are unsupported.

```python
kv.update("counts", "visits", lambda old: (old or 0) + 1)
```

`conn.listen_db(callback, key=None)` and `listen_db(conn, ...)` subscribe to
committed changes to a remote database, including writes from other clients.
Callbacks run on a dedicated thread with `{":type": ":db-changed", ":db-name":
"app"}` and may query the connection to refresh data. Several commits may
coalesce into one event. Terminal failures deliver a `":subscription-error"`
event with `":error"`. Registering the same key replaces its subscription.
`conn.unlisten_db(key)` or `unlisten_db(conn, key)` stops a subscription; closing
the connection stops all its subscriptions. `conn.listen` continues to deliver
transaction reports.

`conn.transact_ack(tx_data, tx_meta=None)` and `transact_ack(conn, ...)` return
`":transacted"` on success. Validation and durability match `transact`, and
listeners still receive full reports. Inside an explicit transaction, success
means staged; the surrounding transaction controls commit or abort.

Use `schema_attr(no_index=True)` for `:db/noindex`. Reads by entity and pull
remain available; query conditions on that attribute require
`conn.index_attr(attr)` (or `index_attr(conn, attr)`) to atomically backfill AVE.

## Composing Queries

Use normal Python control flow to assemble clauses. Variables, attributes,
symbols, and keyword values are explicit, so strings beginning with `?` or `:`
remain literal strings.

The same rule applies recursively to runtime inputs passed to a typed query.
Use `q.kw("active")` when an input is a keyword. EDN-string and native-list
queries keep the legacy `":active"` keyword shorthand for compatibility.

```python
entity = q.var("entity")
name = q.var("name")
age = q.var("age")
minimum = q.var("minimum")

where = [
    q.datom(entity, "person/name", name),
    q.datom(entity, "person/age", age),
]
if adults_only:
    where.append(q.predicate(">=", age, minimum))

people = q.query(
    find=q.collection(name),
    inputs=[q.DB, minimum] if adults_only else [],
    where=where,
)

names = conn.query(people, 18) if adults_only else conn.query(people)
```

Available helpers cover relation, collection, tuple, and scalar finds;
aggregates and pull expressions; database patterns, predicate,
function-binding, rule, and logical clauses; input bindings, joins, rules,
ordering, limits, offsets, and timeouts. `q.datom(e, a, v)` is the common
three-term form; use variable-arity `q.pattern(e, a)` for a presence pattern or
other supported database-pattern arity. `q.raw()` remains the structured escape
hatch for new syntax; its tokens must use `q.kw()` and `q.sym()` explicitly.
Relation queries return a list of row lists. Without `order_by`, row order is
unspecified.

Typed forms validate structural grammar when they are composed: keyed result
names must match a relation/tuple find, join variables must be non-empty and
distinct, ordering must reference distinct projected variables or valid column
indexes, and branches of one rule name must have matching required/free arity.
`q.and_()` is a branch group for `q.or_()` or `q.or_join()` and is rejected as a
top-level `:where`, `not`, `not-join`, or rule-body clause. `q.raw()` deliberately
bypasses these typed checks.

### Composing search clauses

Full-text, vector, and indexed-document searches have dedicated clauses and
position-aware option builders:

```python
entity = q.var("entity")
attribute = q.var("attribute")
value = q.var("value")
score = q.var("score")
distance = q.var("distance")

text_clause = q.fulltext(
    q.var("term"),
    [entity, attribute, value, score],
    attribute="document/text",
    options=q.fulltext_options(top=5, display="refs+scores"),
)

vector_clause = q.vec_neighbors(
    q.var("embedding"),
    [entity, attribute, value, distance],
    options=q.vector_search_options(
        domains=["documents"], top=10, display="refs+dists"
    ),
)

idoc_clause = q.idoc_match(
    q.var("predicate"),
    [entity, attribute, value],
    options=q.idoc_match_options(domains=["profiles"]),
)
```

Pass either `attribute=` or a domain list, as supported by the corresponding
index. Result sequences are lowered to relation bindings; an explicit
`q.relation_binding(...)` is also accepted. Static `display` options validate
the result width while composing the query: full-text supports `refs`,
`refs+scores`, `texts`, `offsets`, and `texts+offsets`; vector search supports
`refs` and `refs+dists`. Use a `q.var()` as `options=` when the option map is a
runtime query input. `from_source=` selects a non-default source.

### Composing pull selectors

Pull selectors use position-aware forms so option values remain ordinary
Python data:

```python
person = q.selector(
    "person/name",
    q.pull_attr("person/nickname", default="none", as_="display"),
    q.pull_attr("person/age", xform="str"),
    q.pull_nested("person/friend", q.selector("person/name")),
    q.pull_recursive("person/manager", depth=2),
)

result = conn.pull(person, entity_id)
```

`default` and `as_` accept arbitrary values and preserve strings recursively.
A string `xform` is a symbol name; an explicit `q.sym()` is also accepted.
Omit `depth` from `pull_recursive` for unbounded `...` recursion. Existing
native-list selectors remain supported and are normalized by pull grammar
position rather than by their string contents.

## Composing Transactions

Transaction items compose the same way:

```python
items = [tx.entity(-1, {"person/name": "Ada"})]
if nickname is not None:
    items.append(tx.add(-1, "person/nickname", nickname))

report = conn.transact(tx.data(items))
```

In addition to entity maps, `tx` provides `add`, `retract`,
`retract_attribute`, `retract_entity`, `compare_and_swap`/`cas`, `call`,
`ensure`, and `patch_idoc` operations. Context-sensitive transaction values
also have explicit builders:

```python
eve = tx.lookup_ref("user/handle", "eve")

report = conn.transact(tx.data(
    tx.entity(-1, {
        "user/handle": "alice",
        "user/friend": eve,
        "user/child": tx.entity(-2, {"user/handle": "child"}),
    }),
    tx.patch_idoc(eve, "user/profile", [
        tx.patch_set(["status"], "active"),
        tx.patch_update(["visits"], "inc"),
        tx.patch_unset(["obsolete"]),
    ]),
    tx.invoke("people/audit", eve),
))
```

`lookup_ref` turns only its attribute into a keyword, so its lookup value stays
literal. The patch builders similarly type only `set`, `unset`, `update`, and
the update operation; paths, assigned values, and update arguments stay
ordinary Python values. `invoke` emits the direct form for a transaction
function installed under a database ident, while `call` emits
`:db.fn/call`.

Wrap a nested entity map in `tx.entity(...)`, as above. A plain nested
dictionary with ordinary string keys remains data; the builder does not
recursively convert it into an entity. More generally, values remain ordinary
Python data; `q.kw()` and `q.sym()` add explicit Datalevin tokens where needed.

### EDN lists and quoting

Python lists and tuples represent EDN vectors. Use `q.edn_list()` when EDN
syntax requires a list, such as an IDoc predicate, and `q.quote()` for the
common `(quote value)` form used by nested queries:

```python
age_filter = {
    "profile": {"age": q.edn_list(q.sym(">="), 30)},
}

inner = q.query(
    find=q.relation(q.aggregate("min", q.var("age"))),
    where=[q.datom(q.IGNORE, "person/age", q.var("age"))],
)
quoted_inner = q.quote(inner)
```

Both forms are immutable.
Their top-level aliases are `edn_list()` and `quote()`. Ordinary strings inside
an EDN list remain strings; use `q.sym()` for an operator or other symbol. This
keeps these cases composable without `read_edn()`.

## Data Style

The existing EDN and native-form APIs remain supported alongside the builders:

- schemas are dictionaries keyed by colon-prefixed attribute strings
- transaction data may use `tx`, dictionaries/lists, or existing `tx_*` helpers
- query and pull forms may be builder values, EDN strings, or Python lists
- colon-prefixed strings are converted to keywords in schema/query/form
  positions for the legacy native-form API
- use pure `q.kw()` in builder values, or `keyword()` with the legacy API, when
  the stored value itself is a keyword

```python
from datalevin import keyword, read_edn, schema_attr, tx_add, tx_entity, write_edn

schema = {
    ":name": schema_attr(value_type=":db.type/string", unique=":db.unique/identity"),
    ":status": schema_attr(value_type=":db.type/keyword"),
}

tx = [
    tx_entity(-1, {":name": "Ada", ":status": keyword(":active")}),
    tx_add(-1, ":nickname", "A"),
]

form = read_edn("[:find ?e :where [?e :name _]]")
text = write_edn([":find", "?e", ":where", ["?e", ":name", "_"]])
```

## Search, Vector, and Idoc Builders

Use helper builders for search/vector/idoc schema and option maps instead of
hand-writing every namespaced key:

```python
from datalevin import (
    embedding_attr,
    embedding_options,
    fulltext_attr,
    idoc_attr,
    search_domain,
    search_options,
    vector_attr,
    vector_options,
)

schema = {
    ":doc/text": fulltext_attr(domains=["docs"], auto_domain=True),
    ":doc/body": embedding_attr(domains=["docs"], auto_domain=True),
    ":doc/vec": vector_attr(domains=["docs"]),
    ":doc/json": idoc_attr(format="json", domain="profiles"),
}

opts = {
    ":search-domains": {"docs": search_domain(index_position=True)},
    ":search-opts": search_options(top=5, display="refs+scores"),
    ":vector-opts": vector_options(dimensions=384, metric_type="cosine"),
    ":embedding-opts": embedding_options(
        provider="openai-compatible",
        model="text-embedding-3-small",
        base_url="https://api.openai.com/v1",
        api_key_env="OPENAI_API_KEY",
        request_dimensions=1536,
        metric_type="cosine",
    ),
}
```

## Async Transaction Example

`transact()` uses Datalevin's async transaction batching path and waits until
the transaction commits before returning the report.

Use `transact_async()` for ingestion and application-server workloads that
benefit from Datalevin's async transaction batching. It returns a standard
`concurrent.futures.Future`.

```python
future = conn.transact_async([{":db/id": -1, ":name": "Cara"}])
report = future.result(timeout=10)
```

## Datalog-Backed KV Example

Use `datalog_kv()` when you need ordinary KV tables in the same store as a
Datalog connection. The returned KV handle is borrowed from the connection; do
not close it separately.

```python
from datalevin import datalog_kv

kv = datalog_kv(conn)
kv.open_dbi("app-state")
kv.transact([(":put", "k", "v")], "app-state", ":string", ":string")
```

## Datom Inspection Example

Connection objects expose index-level reads for debugging, teaching, and
migration tooling. Datom reads return dictionaries with `:e`, `:a`, `:v`,
`:tx`, and `:added` keys; `fulltext_datoms()` returns `[e, attr, value]`
triples.

```python
print(conn.datoms(":eav", 1, ":name", limit=10))
print(conn.seek_datoms(":ave", ":name", "Ada", limit=5))
print(conn.rseek_datoms(":ave", ":name", "Bob", limit=5))
print(conn.index_range(":name", "A", "C"))
print(conn.count_datoms(None, ":name", "Ada"))
print(conn.fulltext_datoms("database", opts=search_options(limit=5, offset=10)))
print(conn.datalog_index_cache_limit())
conn.datalog_index_cache_limit(1024)
print(conn.tx_data_to_simulated_report([{":db/id": -1, ":name": "Dry Run"}]))
```

## Bulk Load Example

Use `init_db()` and `fill_db()` when you already have Datom-shaped data and want
the fast bulk-load path. Datoms can be compact tuples in
`(entity_id, attr, value)` shape, and `datom()` creates the same shape.

For a server database, pass its authenticated `dtlv://` URI as `dir` instead of
a local path. Both `fill_db(conn, datoms)` and `conn.fill_db(datoms)` support
remote connections. Remote loads preserve server WAL settings and commit in
batches; outside an explicit transaction, earlier batches remain committed if a
later batch fails. Use assigned entity IDs and trusted data matching the schema.

```python
from datalevin import datom, fill_db, init_db

schema = {":name": {":db/valueType": ":db.type/string"}}

with init_db([(1, ":name", "Ada")], dir="/tmp/dtlv-py-bulk", schema=schema) as conn:
    fill_db(conn, [(2, ":name", "Bob")])
    conn.fill_db([datom(3, ":name", "Cara")])
```

## KV Example

```python
from datalevin import open_kv

with open_kv("/tmp/datalevin-kv") as kv:
    kv.open_dbi("items")
    kv.transact([[":put", 1, "one"]], "items", ":long", ":string")
    print(kv.get_range("items", [":all"], ":long", ":string"))
```

## Remote Client Example

Use `new_client()` for server administration against a running Datalevin server:

```python
from datalevin import new_client

CLIENT_OPTS = {
    ":pool-size": 1,
    ":time-out": 5000,
    ":ha-write-retry-timeout-ms": 5000,
    ":ha-write-retry-delay-ms": 100,
}

client = new_client("dtlv://datalevin:datalevin@localhost", opts=CLIENT_OPTS)
created = False
opened = False

try:
    client.create_database("demo", "datalog")
    created = True
    info = client.open_database(
        "demo",
        "datalog",
        schema={
            ":name": {
                ":db/valueType": ":db.type/string",
                ":db/unique": ":db.unique/identity",
            }
        },
        info=True,
    )
    opened = True

    print(info)
    print(client.list_databases())
    print(client.replica_status("demo"))

finally:
    if opened:
        client.close_database("demo")
    if created:
        client.drop_database("demo")
    client.disconnect()
```

## Embedding Search Options

Python bindings include helper builders for newer store features such as
`:embedding-opts`, `:embedding-domains`, and remote `:openai-compatible`
embedding providers. Raw Datalevin option maps are still passed through when
needed:

```python
from datalevin import connect, embedding_options

with connect(
    "/tmp/dtlv-py-embed",
    schema={
        ":doc/id": {
            ":db/valueType": ":db.type/string",
            ":db/unique": ":db.unique/identity",
        },
        ":doc/text": {
            ":db/valueType": ":db.type/string",
            ":db/embedding": True,
            ":db.embedding/domains": ["docs"],
            ":db.embedding/autoDomain": True,
        },
    },
    opts={
        ":embedding-opts": embedding_options(
            provider="openai-compatible",
            model="text-embedding-3-small",
            base_url="https://api.openai.com/v1",
            api_key_env="OPENAI_API_KEY",
            request_dimensions=1536,
            metric_type="cosine",
        )
    },
) as conn:
    pass
```

## Development

Build from the repository root with Rust, Clojure CLI and GraalVM 25.
Set `GRAALVM_HOME` to the build JDK. The source build uses the image in
`target/native-library`. Rebuild it when the engine changes.

```sh
clojure -T:build native-library :quick true
python3 -m venv bindings/python/.venv
bindings/python/.venv/bin/python -m pip install -e 'bindings/python[dev]'
bindings/python/.venv/bin/python -m pytest bindings/python/tests
```

For testing a different build of the same engine version, set
`DATALEVIN_GRAAL_LIBRARY` to its absolute path before the first embedded
open. A successful open selects one library for the process lifetime.

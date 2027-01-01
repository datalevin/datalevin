# Datalevin for Node.js

Requires Node.js 20 or newer. Run `npm install datalevin-node` with optional
dependencies enabled. npm selects the package for your operating system and
CPU. It includes a Node-API addon and the embedded engine. No Java
installation is required.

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

Use `DatalevinError` and its `typeName` field for engine errors. Integers
within JavaScript's safe range are numbers. Larger integers are returned as
`bigint`. Use `bigint` for large integer inputs. Remote change subscriptions
are unavailable in Node.js.

Local and remote transactions support commit and rollback. End each one
before starting another writer on the same store. Prepared reads in local
mode reuse the supplied form and execute it against the current view.
Simulated database views are local and read-only. Transaction metadata
is attached to the report delivered to connection listeners in this process.

## Quick Start

```js
import { connect, q, tx } from "datalevin-node";

const entity = q.var("entity");
const name = q.var("name");
const allNames = q.query({
  find: q.collection(name),
  where: [q.datom(entity, "name", name)]
});

const conn = await connect("/tmp/dtlv-js", {
  schema: {
    ":name": {
      ":db/valueType": ":db.type/string",
      ":db/unique": ":db.unique/identity"
    }
  }
});

try {
  await conn.transact(tx.data(
    tx.entity({ name: "Ada" }),
    tx.entity({ name: "Bob" })
  ));

  const names = await conn.query(allNames);
  const ada = await conn.pull([":name"], 1);

  console.log(names);
  console.log(ada);
} finally {
  await conn.close();
}
```

Build forms with `q` and `tx` before opening a connection.

Each form holds an immutable snapshot. Construction
recursively detaches arrays, plain objects, `Map`, `Set`, `Date`, and byte-array
values. Arrays and objects are frozen; collection and mutable scalar snapshots
reject mutation, including through values returned by `toForm()`. Mutating an
input container later therefore cannot change an existing form. Keyword,
Datalog-symbol, and UUID values are interned by normalized type and value, so
`q.kw("user/id") === q.kw(":user/id")` and repeated equivalent values occupy
one `Map` key. JavaScript compound objects still use the language's normal
identity comparison. Non-structural objects such as backend handles are
treated as atomic values.

## Host functions and standalone indexes

```js
import { connect, createUdfRegistry } from "datalevin-node";

const registry = await createUdfRegistry();
await registry.queryUdf("math/double", async n => 2 * n);
const opts = { ":runtime-opts": { ":udf-registry": registry } };
const db = await connect(null, { opts });
try {
  const query = "[:find ?v . :in $ ?n :where [(udf :math/double ?n) ?v]]";
  console.log(await db.query(query, 6)); // 12
} finally {
  await db.close();
  await registry.close();
}
```

Use `predicateUdf`, `txUdf`, `analyzerUdf` and `queryAnalyzerUdf` for the
other function kinds. Callbacks can return promises. The engine waits up
to 60 seconds for each reply. Transaction functions receive a read-only
database as their first argument, valid during that callback. Use it to
query staged data, inspect the schema and read registered custom types.
Return transaction data to apply changes.

For either a local or remote store, use `await db.withTransaction(async tx =>
{ ... })` to commit on success and abort on error. Inside the callback,
`tx.abort()` allows early rollback and `tx.commit()` is rejected. A KV view
from `await tx.datalogKv()` shares the transaction, including calls to
`update()`, and expires when the transaction ends. For explicit control use
`const tx = await db.beginTransaction()` and finish with `await tx.commit()`
or `await tx.abort()`. Closing an unfinished transaction aborts it.

For a local KV handle, use `await kv.newSearchEngine(opts)`,
`await kv.searchIndexWriter(opts)` or `await kv.newVectorIndex({ ":dimensions": 3 })`.
Commit the writer before searching. Close indexes explicitly or close
their owning store. Use `await newLLMProvider({ ":model": "/path/to/model.gguf" })`
with `generateText(prompt, maxTokens)` or `summarizeText(text, maxTokens)`.
Use `await newEmbeddingProvider(spec)` with `embedText(text)` or
`embedTexts(texts)`. Await provider methods and close providers when done.

Keep the registry open for the lifetime of its stores. Avoid starting another
write on the same store from inside a callback. Remote databases require
functions installed on the server. Only descriptors and serialized values
cross the network.

## Prepared reads and acknowledgement-only writes

`Connection` and `Database` expose `preparePull(selector, opts = null)` and
`prepareQuery(query)`. `KV` and `KVTransaction` expose
`prepareGetValue(dbiName, { kType, vType, ignoreKey = true })`; omitted types
default to `data`. The same names are exported as top-level helpers with the
connection, database, or KV handle as their first argument.

```js
const readPerson = await conn.preparePull([":name", ":age"]);
const person = await readPerson.execute([":name", "Ada"]);
const lookup = await conn.prepareQuery(
  "[:find ?age . :in $ ?name :where [?e :name ?name] [?e :age ?age]]"
);
const age = await lookup.execute(["Ada"]);
```

Prepared queries accept EDN or typed `q` forms. Execute with an array of the
remaining `:in` values, excluding the database, or `[]` when there are none.
Results and input conversion match ordinary queries, including dynamic
`:limit` and `:offset` bindings. `executePrepared(prepared, input)` is an
equivalent top-level helper.

A local prepared pull or KV read accepts `execute(view, input)`, also exposed
as `executePrepared(prepared, view, input)`, to read an explicit view. Prepared
queries and remote preparations do not accept explicit views. Use a KV
transaction's `prepareGetValue` for transaction-bound reads. Keep the owning
store open; prepared reads require no separate close. Transaction-bound reads
retain the transaction's lifetime and thread restrictions.

`conn.transactAck(txData, txMeta = null)` and `transactAck(conn, ...)` return
`":transacted"` on success. Validation and durability match `transact`, and
listeners still receive full reports.

Use `schemaAttr({ noIndex: true })` for `:db/noindex`. Reads by entity and pull
remain available; query conditions on that attribute require
`await conn.indexAttr(attr)` (or `indexAttr(conn, attr)`) to atomically backfill AVE.

## Atomic updates

Pass a JavaScript function to `kv.update`. The callback receives the old
value (`null` for a missing key) and any extra arguments. Exceptions abort
the transaction. Source strings are unsupported.

```js
await kv.update("counts", "visits", old => (old ?? 0) + 1);
```

## Composing Queries

Use normal JavaScript control flow to assemble clauses. Variables, attributes,
symbols, and keyword values are explicit, so strings beginning with `?` or `:`
remain literal strings.

The same rule applies recursively to runtime inputs passed to a typed query.
Use `q.kw("active")` when an input is a keyword. EDN-string and native-array
queries keep the legacy `":active"` keyword shorthand for compatibility.

```js
const entity = q.var("entity");
const name = q.var("name");
const age = q.var("age");
const minimum = q.var("minimum");

const where = [
  q.datom(entity, "person/name", name),
  q.datom(entity, "person/age", age)
];
if (adultsOnly) {
  where.push(q.predicate(">=", age, minimum));
}

const people = q.query({
  find: q.collection(name),
  inputs: adultsOnly ? [q.DB, minimum] : [],
  where
});

const names = adultsOnly
  ? await conn.query(people, 18)
  : await conn.query(people);
```

Available helpers cover relation, collection, tuple, and scalar finds;
aggregates and pull expressions; database patterns, predicate,
function-binding, rule, and logical clauses; input bindings, joins, rules,
ordering, limits, offsets, and timeouts. `q.datom(e, a, v)` is the common
three-term form; use variable-arity `q.pattern(e, a)` for a presence pattern or
other supported database-pattern arity. `q.raw()` remains the structured escape
hatch for new syntax; its tokens must use `q.kw()` and `q.sym()` explicitly.
Relation queries return an Array of row Arrays. Without `orderBy`, row order is
unspecified.

Typed forms validate structural grammar when they are composed: keyed result
names must match a relation/tuple find, join variables must be non-empty and
distinct, ordering must reference distinct projected variables or valid column
indexes, and branches of one rule name must have matching required/free arity.
`q.and()` is a branch group for `q.or()` or `q.orJoin()` and is rejected as a
top-level `:where`, `not`, `not-join`, or rule-body clause. `q.rules(...)` exposes
the same `asData()` inspection helper as the other typed forms. `q.raw()`
deliberately bypasses these typed checks.

### Composing search clauses

Full-text, vector, and indexed-document searches have dedicated clauses and
position-aware option builders:

```js
const entity = q.var("entity");
const attribute = q.var("attribute");
const value = q.var("value");
const score = q.var("score");
const distance = q.var("distance");

const textClause = q.fulltext(
  q.var("term"),
  [entity, attribute, value, score],
  {
    attribute: "document/text",
    options: q.fulltextOptions({ top: 5, display: "refs+scores" })
  }
);

const vectorClause = q.vecNeighbors(
  q.var("embedding"),
  [entity, attribute, value, distance],
  {
    options: q.vectorSearchOptions({
      domains: ["documents"], top: 10, display: "refs+dists"
    })
  }
);

const idocClause = q.idocMatch(
  q.var("predicate"),
  [entity, attribute, value],
  { options: q.idocMatchOptions({ domains: ["profiles"] }) }
);
```

Pass either `attribute` or a domain list, as supported by the corresponding
index. Result Arrays are lowered to relation bindings; an explicit
`q.relationBinding(...)` is also accepted. Static `display` options validate
the result width while composing the query: full-text supports `refs`,
`refs+scores`, `texts`, `offsets`, and `texts+offsets`; vector search supports
`refs` and `refs+dists`. Use a `q.var()` as `options` when the option map is a
runtime query input. `source` selects a non-default source.

### Composing pull selectors

Pull selectors use position-aware forms so option values remain ordinary
JavaScript data:

```js
const person = q.selector(
  "person/name",
  q.pullAttr("person/nickname", { default: "none", as: "display" }),
  q.pullAttr("person/age", { xform: "str" }),
  q.pullNested("person/friend", q.selector("person/name")),
  q.pullRecursive("person/manager", 2)
);

const result = await conn.pull(person, entityId);
```

`default` and `as` accept arbitrary values and preserve strings recursively.
A string `xform` is a symbol name; an explicit `q.sym()` is also accepted.
Omit the second argument to `pullRecursive` for unbounded `...` recursion.
Existing native-array selectors remain supported and are normalized by pull
grammar position rather than by their string contents.

## Composing Transactions

Transaction items compose the same way:

```js
const items = [tx.entity(-1, { "person/name": "Ada" })];
if (nickname !== null) {
  items.push(tx.add(-1, "person/nickname", nickname));
}

const report = await conn.transact(tx.data(items));
```

Use `tx.entity(attrs)` when Datalevin should allocate the entity id, and
`tx.entity(id, attrs)` when supplying an explicit id or temporary id.
`tx.entity(null, attrs)` remains accepted for compatibility but is unnecessary.

In addition to entity maps, `tx` provides `add`, `retract`,
`retractAttribute`, `retractEntity`, `compareAndSwap`/`cas`, `call`, `ensure`,
and `patchIdoc` operations. Context-sensitive transaction values also have
explicit builders:

```js
const eve = tx.lookupRef("user/handle", "eve");

const report = await conn.transact(tx.data(
  tx.entity(-1, {
    "user/handle": "alice",
    "user/friend": eve,
    "user/child": tx.entity(-2, { "user/handle": "child" })
  }),
  tx.patchIdoc(eve, "user/profile", [
    tx.patchSet(["status"], "active"),
    tx.patchUpdate(["visits"], "inc"),
    tx.patchUnset(["obsolete"])
  ]),
  tx.invoke("people/audit", eve)
));
```

`lookupRef` turns only its attribute into a keyword, so its lookup value stays
literal. The patch builders similarly type only `set`, `unset`, `update`, and
the update operation; paths, assigned values, and update arguments stay
ordinary JavaScript values. `invoke` emits the direct form for a transaction
function installed under a database ident, while `call` emits
`:db.fn/call`.

Wrap a nested entity object in `tx.entity(...)`, as above. A plain nested
object with ordinary string keys remains data; the builder does not recursively
convert it into an entity. More generally, values remain ordinary JavaScript
data; `q.kw()` and `q.sym()` add explicit Datalevin tokens where needed.

JavaScript has no built-in UUID scalar. The synchronous `uuid()` helper creates
an immutable UUID value. It is validated,
canonicalized, and lowered only when used by an operation:

```js
import { tx, uuid } from "datalevin-node";

const id = uuid("550e8400-e29b-41d4-a716-446655440000");
await conn.transact(tx.data(tx.entity({ "record/id": id })));
```

Repeated equivalent UUID values are interned. UUID results remain canonical
strings for compatibility; pass such a result through `uuid()` when using it
again in a typed input position.

### EDN lists and quoting

JavaScript Arrays represent EDN vectors. Use `q.ednList()` when EDN syntax
requires a list, such as an IDoc predicate, and `q.quote()` for the common
`(quote value)` form used by nested queries:

```js
const ageFilter = {
  profile: { age: q.ednList(q.sym(">="), 30) }
};

const age = q.var("age");
const inner = q.query({
  find: q.relation(q.aggregate("min", age)),
  where: [q.datom(q.IGNORE, "person/age", age)]
});
const quotedInner = q.quote(inner);
```

Both forms are immutable.
Their top-level aliases are `ednList()` and `quote()`. Ordinary strings inside
an EDN list remain strings; use `q.sym()` for an operator or other symbol. This
keeps these cases composable without `readEdn()`.

## Data Style

The existing EDN and native-form APIs remain supported alongside the builders:

- schemas are objects keyed by colon-prefixed attribute strings
- transaction data may use `tx`, objects/arrays, or existing `tx*` helpers
- query and pull forms may be builder values, EDN strings, or JavaScript arrays
- colon-prefixed strings are converted to keywords in schema/query/form
  positions for the legacy native-form API
- use synchronous `q.kw()` in builder values, or `keyword()` with the legacy
  API, when the stored value itself is a keyword

```js
import { keyword, readEdn, schemaAttr, txAdd, txEntity, writeEdn } from "datalevin-node";

const schema = {
  ":name": schemaAttr({ valueType: ":db.type/string", unique: ":db.unique/identity" }),
  ":status": schemaAttr({ valueType: ":db.type/keyword" })
};

const tx = [
  txEntity(-1, { ":name": "Ada", ":status": await keyword(":active") }),
  txAdd(-1, ":nickname", "A")
];

const form = await readEdn("[:find ?e :where [?e :name _]]");
const text = await writeEdn([":find", "?e", ":where", ["?e", ":name", "_"]]);
```

## Search, Vector, and Idoc Builders

Use helper builders for search/vector/idoc schema and option maps instead of
hand-writing every namespaced key:

```js
import {
  embeddingAttr,
  embeddingOptions,
  fulltextAttr,
  idocAttr,
  searchDomain,
  searchOptions,
  vectorAttr,
  vectorOptions
} from "datalevin-node";

const schema = {
  ":doc/text": fulltextAttr({ domains: ["docs"], autoDomain: true }),
  ":doc/body": embeddingAttr({ domains: ["docs"], autoDomain: true }),
  ":doc/vec": vectorAttr({ domains: ["docs"] }),
  ":doc/json": idocAttr({ format: "json", domain: "profiles" })
};

const opts = {
  ":search-domains": { docs: searchDomain({ indexPosition: true }) },
  ":search-opts": searchOptions({ top: 5, display: "refs+scores" }),
  ":vector-opts": vectorOptions({ dimensions: 384, metricType: "cosine" }),
  ":embedding-opts": embeddingOptions({
    provider: "openai-compatible",
    model: "text-embedding-3-small",
    baseUrl: "https://api.openai.com/v1",
    apiKeyEnv: "OPENAI_API_KEY",
    requestDimensions: 1536,
    metricType: "cosine"
  })
};
```

## Async Transaction Example

`transact()` uses Datalevin's async transaction batching path and waits until
the transaction commits before returning the report.

Use `transactAsync()` for ingestion and application-server workloads that
benefit from Datalevin's async transaction batching. It returns a normal
JavaScript `Promise`.

```js
const report = await conn.transactAsync([
  { ":db/id": -1, ":name": "Cara" }
]);
```

## Datalog-Backed KV Example

Use `datalogKv()` when you need ordinary KV tables in the same store as a
Datalog connection. The returned KV handle is borrowed from the connection; do
not close it separately.

```js
import { datalogKv } from "datalevin-node";

const kv = await datalogKv(conn);
await kv.openDbi("app-state");
await kv.transact([[":put", "k", "v"]], {
  dbiName: "app-state",
  kType: ":string",
  vType: ":string"
});
```

## Bulk Load Example

Use `initDb()` and `fillDb()` when you already have Datom-shaped data and want
the fast bulk-load path. Datoms can be compact arrays in
`[entityId, attr, value]` shape, and `datom()` creates the same shape.

For a server database, pass its authenticated `dtlv://` URI as `dir` instead of
a local path. Both `fillDb(conn, datoms)` and `conn.fillDb(datoms)` support remote
connections. Remote loads preserve server WAL settings and commit in batches;
outside an explicit transaction, earlier batches remain committed if a later
batch fails. Use assigned entity IDs and trusted data matching the schema.

```js
import { datom, fillDb, initDb } from "datalevin-node";

const schema = { ":name": { ":db/valueType": ":db.type/string" } };
const conn = await initDb([[1, ":name", "Ada"]], {
  dir: "/tmp/dtlv-js-bulk",
  schema
});

try {
  await fillDb(conn, [[2, ":name", "Bob"]]);
  await conn.fillDb([datom(3, ":name", "Cara")]);
} finally {
  await conn.close();
}
```

## KV Example

```js
import { openKv } from "datalevin-node";

const kv = await openKv("/tmp/datalevin-kv");
try {
  await kv.openDbi("items");
  const types = { kType: ":long", vType: ":string" };
  await kv.transact([[":put", 1, "one"]], { dbiName: "items", ...types });
  console.log(await kv.getRange("items", [":all"], types));
} finally {
  await kv.close();
}
```

## Remote Client Example

Use `newClient()` for server administration against a running Datalevin server:

```js
import { newClient } from "datalevin-node";

const clientOpts = {
  ":pool-size": 1,
  ":time-out": 5000,
  ":ha-write-retry-timeout-ms": 5000,
  ":ha-write-retry-delay-ms": 100
};

const client = await newClient("dtlv://datalevin:datalevin@localhost", clientOpts);
let created = false;
let opened = false;

try {
  await client.createDatabase("demo", "datalog");
  created = true;
  const info = await client.openDatabase("demo", "datalog", {
    schema: {
      ":name": {
        ":db/valueType": ":db.type/string",
        ":db/unique": ":db.unique/identity"
      }
    },
    info: true
  });
  opened = true;

  console.log(info);
  console.log(await client.listDatabases());
  console.log(await client.replicaStatus("demo"));

} finally {
  if (opened) {
    await client.closeDatabase("demo");
  }
  if (created) {
    await client.dropDatabase("demo");
  }
  await client.disconnect();
}
```

## Embedding Search Options

Node bindings include helper builders for newer store features such as
`:embedding-opts`, `:embedding-domains`, and remote `:openai-compatible`
embedding providers. Raw Datalevin option maps are still passed through when
needed:

```js
import { connect, embeddingOptions } from "datalevin-node";

const conn = await connect("/tmp/dtlv-js-embed", {
  schema: {
    ":doc/id": {
      ":db/valueType": ":db.type/string",
      ":db/unique": ":db.unique/identity"
    },
    ":doc/text": {
      ":db/valueType": ":db.type/string",
      ":db/embedding": true,
      ":db.embedding/domains": ["docs"],
      ":db.embedding/autoDomain": true
    }
  },
  opts: {
    ":embedding-opts": embeddingOptions({
      provider: "openai-compatible",
      model: "text-embedding-3-small",
      baseUrl: "https://api.openai.com/v1",
      apiKeyEnv: "OPENAI_API_KEY",
      requestDimensions: 1536,
      metricType: "cosine"
    })
  }
});

await conn.close();
```

## Development

Build from the repository root with Rust, Clojure CLI and GraalVM 25.
Set `GRAALVM_HOME` to the build JDK. The source build uses the image in
`target/native-library`. Rebuild it when the engine changes.

```sh
clojure -T:build native-library :quick true
python3 script/build-native-bindings node
npm --prefix bindings/javascript test
```

For testing a different build of the same engine version, set
`DATALEVIN_GRAAL_LIBRARY` to its absolute path before the first embedded
open. A successful open selects one library for the process lifetime.

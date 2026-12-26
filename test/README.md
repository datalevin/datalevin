# CI tests

Run `lein test` for broad smoke coverage, including the pod, query sources
and the fixed query corpus. Run `lein run` for the `datalevin.test0` subset
used by release builds.

`test0` covers Datalog, KV/list transactions and rollback, WAL durability and
reopen, prepared operations, full-text search, vectors, IDoc maps/vectors,
remote Datalog, serialization and native runtime entry points.

Put detailed regressions in `../dtlvtest/test`. Register new JVM suites by
subsystem in `datalevin.test1-full` and in any applicable focused runner.
The curated native runner `datalevin.test1` requires both a static
`:require` entry and a `test-namespaces` entry for each included namespace.

Shared test fixtures needed by this repository's builds and language binding
checks remain in `test/data`; test-only adapter infrastructure lives in
`test-src` so the sibling checkout can use it too.

Run `lein test datalevin.query.source-smoke-test` here for public query-source
coverage. From `../dtlvtest`, run
`lein run -m datalevin.query.source.execution-runner` for the full SPI suite
or `lein trampoline run -m datalevin.test1-full` for all JVM bundles.

The fake providers and shared conformance drivers remain under
`test-src/datalevin/query/source` for the regression project and companion
federation adapter.

When implementation moves to another namespace, update its tests to call the
owning namespace. Do not keep forwarding functions or pass-through stubs in
production just for old tests. Test handler behavior through the active handler,
including failure and cleanup paths, instead of testing a retired helper.
Check Java callers that resolve Clojure vars by name before removing a var that
appears unused to Clojure lint.

import assert from "node:assert/strict";
import { test } from "node:test";
import { createRequire } from "node:module";
import * as d from "../src/index.js";

test("the package exposes native bindings and has no Java bootstrap", () => {
  const pkg = createRequire(import.meta.url)("../package.json");
  assert.equal(pkg.dependencies?.["java-bridge"], undefined);
  assert.equal(d.startJvm, undefined);
  assert.equal(d.interop, undefined);
  for (const name of ["connect", "openKv", "newClient", "prepareQuery"]) {
    assert.equal(typeof d[name], "function");
  }
});

test("the removed JVM backend cannot be selected", async () => {
  await assert.rejects(
    d.connect(null, { opts: { ":backend": ":jvm" } }),
    d.DatalevinConfigurationError
  );
});

test("EDN round trips namespaced keywords, symbols and large integers", async () => {
  const values = [d.q.kw("app/id"), d.q.sym("?x"), 9007199254740993n];
  assert.deepEqual(await d.readEdn(await d.writeEdn(values)), values);
});

test("an invalid native open can be retried and closed handles reject reads", async () => {
  const saved = process.env.DATALEVIN_GRAAL_LIBRARY;
  process.env.DATALEVIN_GRAAL_LIBRARY = "/missing/datalevin";
  try {
    await assert.rejects(d.connect(), d.DatalevinError);
  } finally {
    if (saved === undefined) delete process.env.DATALEVIN_GRAAL_LIBRARY;
    else process.env.DATALEVIN_GRAAL_LIBRARY = saved;
  }
  const db = await d.connect();
  try {
    await db.transact([{ ":db/id": 1, ":name": "Ada" }]);
    const query = "[:find ?v . :in $ ?e :where [?e :name ?v]]";
    assert.deepEqual(await Promise.all([1, 2].map(id => db.query(query, id))), ["Ada", null]);
    const cyclic = [];
    cyclic.push(cyclic);
    await assert.rejects(db.transact(cyclic), /cyclic/);
  } finally {
    await db.close();
  }
  await assert.rejects(db.query("[:find ?e :where [?e :name]]"), /closed/);
});

test("local database inputs stay separate from regular values", async () => {
  const registry = await d.createUdfRegistry();
  const left = await d.connect();
  const right = await d.connect(null, {
    opts: { ":runtime-opts": { ":udf-registry": registry } }
  });
  try {
    await left.transact([{ ":db/id": 1, ":name": "Ada" }]);
    await right.transact([{ ":db/id": 1, ":name": "Bob" }]);
    const query = '[:find ?name . :in $ $other :where [$ ?e :name "Ada"] [$other ?e :name ?name]]';
    assert.equal(await left.query(query, right), "Bob");
    assert.ok(":plan" in await left.explain(query, { inputs: [right] }));
    await left.withTransaction(async tx => {
      await tx.transact([[":db/add", 1, ":name", "staged"]]);
      assert.deepEqual(await tx.pull([":name"], 1), { ":name": "staged" });
      await tx.abortTransact();
    });
    assert.deepEqual(await left.pull([":name"], 1), { ":name": "Ada" });
  } finally {
    await right.close();
    await left.close();
    await registry.close();
  }
});

import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import * as d from "../src/index.js";

async function beforeUnlock(operation) {
  let timer;
  try {
    return await Promise.race([
      operation,
      new Promise((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error("operation stalled behind a writer"));
        }, 5000);
      })
    ]);
  } finally {
    clearTimeout(timer);
  }
}

test("a locked store cannot starve an unrelated writer", async () => {
  const source = await d.connect(null, { opts: { ":wal?": true } });
  const other = await d.connect();
  try {
    const kv = await source.datalogKv();
    await kv.openDbi("items");
    await kv.openListDbi("lists");
    const search = await d.newSearchEngine(kv);
    const vector = await kv.newVectorIndex({ ":dimensions": 2 });
    const tx = await source.beginTransaction();
    // Queue directly at the addon, bypassing the JS transaction gate.
    const queued = Array.from({ length: 4 }, (_, i) =>
      source.rawHandle().transact([[":db/add", i + 1, ":x", i]], false)
    );
    try {
      await beforeUnlock(other.transact([{ ":db/id": 1, ":value": 42 }]));
      // These reads must bypass the writer shared by Datalog and KV.
      await beforeUnlock(Promise.all([
        source.cardinality(":x"), source.indexRange(":x", 0, 1),
        kv.getRange("items", [":all"]), kv.getFirst("items", [":all"]),
        kv.getFirstN("items", 1, [":all"]), kv.getList("lists", "a"),
        kv.listRangeKeep("lists", () => null, [":all"]),
        kv.stat("items"), kv.getEnvFlags(), kv.txLogWatermarks(),
        kv.openTxLog(1), kv.listSnapshots(), search.docIndexed("missing"),
        search.docCount(), search.search("missing"),
        vector.info(), vector.checkpointState()
      ]));
      await tx.commit();
    } finally {
      if (!await tx.closed()) await tx.abort();
      for (const reply of await Promise.all(queued)) assert.equal(reply.length, 1);
    }
    assert.equal(await source.cardinality(":x"), 4);
  } finally {
    await source.close();
    await other.close();
  }
});

test("a transaction callback can write elsewhere with writers queued", async () => {
  const registry = await d.createUdfRegistry();
  const opts = { ":runtime-opts": { ":udf-registry": registry } };
  const source = await d.connect(null, { opts });
  const other = await d.connect();
  const queued = [];
  try {
    await registry.txUdf("test/write", async () => {
      for (let i = 0; i < 3; i++) {
        queued.push(source.transact([{ ":db/id": i + 1, ":x": i }]));
      }
      // Let the asynchronous host codec submit the competing writes.
      await new Promise(resolve => setImmediate(resolve));
      await beforeUnlock(other.transact([{ ":db/id": 1, ":value": 42 }]));
      return [];
    });
    await source.transact([[":db.fn/call", ":test/write"]]);
    assert.equal((await other.pull("[*]", 1))[":value"], 42);
  } finally {
    await Promise.all(queued);
    await source.close();
    await other.close();
    await registry.close();
  }
});

test("transaction callbacks can read when all workers are busy", {
  timeout: 15000
}, async () => {
  const registry = await d.createUdfRegistry();
  const opts = { ":runtime-opts": { ":udf-registry": registry } };
  const stores = [];
  const lookup = await d.connect();
  let ready = 0;
  let release;
  const barrier = new Promise(resolve => { release = resolve; });
  try {
    await lookup.transact([{ ":db/id": 1, ":step": 1 }]);
    await registry.queryUdf("test/inc", x => x + 1);
    await registry.txUdf("test/read", async db => {
      if (++ready === stores.length) release();
      await barrier;
      assert.equal(await lookup.query("[:find ?n . :where [1 :step ?n]]"), 1);
      const value = await db.query(
        "[:find ?y . :where [1 :x ?x] [(udf :test/inc ?x) ?y]]"
      );
      return [{ ":db/id": 1, ":y": value }];
    });
    for (let i = 0; i < 4; i++) stores.push(await d.connect(null, { opts }));
    await Promise.all(stores.map(async (conn, i) => {
      await conn.transact([
        { ":db/id": 1, ":x": i },
        [":db.fn/call", ":test/read"]
      ]);
      assert.equal((await conn.pull("[*]", 1))[":y"], i + 1);
    }));
  } finally {
    release();
    await Promise.all(stores.map(conn => conn.close()));
    await lookup.close();
    await registry.close();
  }
});

test("query UDFs can await another handle with all readers busy", {
  timeout: 15000
}, async () => {
  const registry = await d.createUdfRegistry();
  const opts = { ":runtime-opts": { ":udf-registry": registry } };
  const source = await d.connect(null, { opts });
  const lookup = await d.connect();
  let release;
  const barrier = new Promise(resolve => { release = resolve; });
  let active = 0;
  try {
    await lookup.transact([{ ":db/id": 1, ":value": 42 }]);
    await registry.queryUdf("test/lookup", async n => {
      if (++active === 4) release();
      await barrier;
      return n + (await lookup.pull("[*]", 1))[":value"];
    });
    const query = "[:find ?v . :in $ ?n :where [(udf :test/lookup ?n) ?v]]";
    const rows = await Promise.all([1, 2, 3, 4].map(n => source.query(query, n)));
    assert.deepEqual(rows, [43, 44, 45, 46]);
  } finally {
    release();
    await source.close();
    await lookup.close();
    await registry.close();
  }
});

test("a running callback keeps its store alive through close", {
  timeout: 15000
}, async () => {
  const dir = await mkdtemp(join(tmpdir(), "datalevin-close-"));
  const registry = await d.createUdfRegistry();
  const opts = { ":runtime-opts": { ":udf-registry": registry } };
  const db = await d.connect(dir, { opts });
  let entered, resume;
  const started = new Promise(resolve => { entered = resolve; });
  const paused = new Promise(resolve => { resume = resolve; });
  try {
    await registry.txUdf("test/pause", async view => {
      entered();
      await paused;
      const row = await view.pull("[*]", 1);
      return [{ ":db/id": 1, ":value": row[":value"] + 1 }];
    });
    await db.transact([{ ":db/id": 1, ":value": 1 }]);
    const pending = db.transact([[":db.fn/call", ":test/pause"]]);
    await Promise.race([started, pending]);
    await db.close();
    await assert.rejects(db.pull("[*]", 1), /closed/);
    resume();
    await pending;
    const reopened = await d.connect(dir);
    try {
      assert.equal((await reopened.pull("[*]", 1))[":value"], 2);
    } finally {
      await reopened.close();
    }
  } finally {
    resume();
    await db.close();
    await registry.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("async transaction, predicate and query functions run on the host", async () => {
  const registry = await d.createUdfRegistry();
  await registry.queryUdf("test/double", async x => 2 * x);
  await registry.predicateUdf("test/positive", async x => x > 0);
  let borrowed;
  await registry.txUdf("test/store", async (db, x) => {
    borrowed = db;
    assert.equal(await db.query("[:find ?x . :where [1 :value ?x]]"), null);
    return [{ ":db/id": 1, ":value": x }];
  });
  const opts = { ":runtime-opts": { ":udf-registry": registry } };
  const conn = await d.connect(null, { opts });
  try {
    await conn.transact([[":db.fn/call", ":test/store", 5]]);
    assert.equal(await borrowed.closed(), true);
    const query = `[:find ?y . :where [?e :value ?x]
                   [(udf :test/positive ?x)] [(udf :test/double ?x) ?y]]`;
    assert.equal(await conn.query(query), 10);
    await registry.queryUdf("test/double", x => 3 * x);
    assert.equal(await conn.query(query), 15);
  } finally {
    await conn.close();
    await registry.close();
  }
});

test("KV owns search, writer and vector handles", async () => {
  const dir = await mkdtemp(join(tmpdir(), "datalevin-js-index-"));
  const kv = await d.openKv(dir);
  try {
    const opts = d.searchDomain({ includeText: true });
    const writer = await kv.searchIndexWriter(opts);
    await writer.write("pizza", "A slice of pizza");
    assert.equal(await writer.commit(), ":transacted");
    assert.equal(await writer.closed(), true);
    const engine = await d.newSearchEngine(kv, opts);
    assert.deepEqual(await engine.search("pizza"), ["pizza"]);
    await engine.addDoc("pie", "apple pie");
    await d.reIndex(engine);
    assert.equal(await engine.docCount(), 2);
    await engine.close();
    const index = await kv.newVectorIndex({ ":dimensions": 2 });
    await index.addVec("a", [1, 0]);
    await index.addVec("b", [0, 1]);
    assert.deepEqual(await index.searchVec([1, 0], { ":top": 1 }), ["a"]);
    await index.forceCheckpoint();
    await kv.close();
    assert.equal(await index.closed(), true);
    await assert.rejects(index.info(), d.DatalevinError);
  } finally {
    await kv.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("local models release handles before lazy initialization", async () => {
  for (const factory of [d.newLLMProvider, d.newEmbeddingProvider]) {
    const provider = await factory({ ":model": "missing.gguf" });
    await provider.close();
    assert.equal(await provider.closed(), true);
    await assert.rejects(provider.metadata());
  }
});

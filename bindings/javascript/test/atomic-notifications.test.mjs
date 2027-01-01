import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";

import { connect, openKv, q, updateKv } from "../src/index.js";

const increment = (old, amount) => (old ?? 0) + amount;
const types = { kType: ":string", vType: ":long" };
const readTypes = { ...types, ignoreKey: true };

test("queued writers leave the active transaction able to finish", {
  timeout: 15000
}, async () => {
  const db = await connect();
  try {
    const tx = await db.beginTransaction();
    const writes = Array.from({ length: 8 }, (_, i) =>
      db.transact([{ ":db/id": i + 2, ":value": i }])
    );
    const next = db.beginTransaction();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(await db.query("[:find ?v . :where [1 :value ?v]]"), null);
    await tx.transact([{ ":db/id": 1, ":value": 1 }]);
    assert.equal((await tx.pull("[*]", 1))[":value"], 1);
    await tx.commit();
    await (await next).abort();
    await Promise.all(writes);
    assert.equal(await db.query("[:find (count ?e) . :where [?e :value]]"), 9);
  } finally {
    await db.close();
  }
});

test("closing an owner releases queued writers", { timeout: 5000 }, async () => {
  const db = await connect();
  const tx = await db.beginTransaction();
  const write = assert.rejects(db.transact([{ ":db/id": 1, ":x": 5 }]), /closed/);
  const waiting = assert.rejects(db.beginTransaction(), /closed/);
  await db.close();
  await Promise.all([write, waiting]);
  await assert.rejects(tx.query("[:find ?e :where [?e :x]]"), /closed/i);
});

test("managed transactions control commit and share their KV writer", async () => {
  const db = await connect();
  try {
    const kv = await db.datalogKv();
    await kv.openDbi("counts");
    let borrowed;
    const change = async tx => {
      borrowed = await tx.datalogKv();
      await borrowed.update("counts", "key", () => 3, types);
      assert.equal(await borrowed.getValue("counts", "key", readTypes), 3);
      await tx.transact([{ ":db/id": 1, ":value": 1 }]);
    };
    await assert.rejects(db.withTransaction(async tx => {
      await change(tx);
      await tx.commit();
      throw new Error("premature commit");
    }), /withTransaction commits/);
    assert.equal(await borrowed.closed(), true);
    await assert.rejects(borrowed.getValue("counts", "key"), /closed/);
    assert.equal(await kv.getValue("counts", "key", readTypes), null);
    assert.equal(await db.query("[:find ?v . :where [1 :value ?v]]"), null);
    await db.withTransaction(change);
    assert.equal(await kv.getValue("counts", "key", readTypes), 3);
    await assert.rejects(kv.withTransaction(tx => tx.commit()),
                         /withTransaction commits/);
  } finally {
    await db.close();
  }
});

test("atomic KV updates use callbacks, extra arguments, and transaction rollback", {
  timeout: 30000
}, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dtlv-js-update-"));
  const kv = await openKv(dir);
  try {
    await kv.openDbi("counts");
    assert.equal(await updateKv(kv, "counts", "key", (old, amount) => {
      assert.equal(old, null);
      return amount;
    }, { ...types, args: [2] }), ":transacted");
    await Promise.all(Array.from({ length: 16 }, () => kv.update("counts", "key", old => Number(old) + 1, types)));
    assert.equal(Number(await kv.getValue("counts", "key", readTypes)), 18);
    await kv.update("counts", "key", increment, { ...types, args: [3] });
    const tx = await kv.transaction();
    await tx.update("counts", "key", old => Number(old) + 10, types);
    assert.equal(Number(await tx.getValue("counts", "key", readTypes)), 31);
    await tx.abort();
    assert.equal(Number(await kv.getValue("counts", "key", readTypes)), 21);
    await assert.rejects(kv.update("counts", "key", () => { throw new Error("update failed"); }, types), /update failed/);
    await assert.rejects(kv.update("counts", "key", () => null, types));
    assert.equal(Number(await kv.getValue("counts", "key", readTypes)), 21);
    await kv.openDbi("data");
    await kv.update("data", "key", old => ({ count: (old?.count ?? 0) + 1 }));
    await kv.update("data", "key", old => ({ count: Number(old.count) + 1 }));
    assert.equal(Number((await kv.getValue("data", "key")).count), 2);
    await kv.openDbi("keywords");
    await kv.update("keywords", q.kw("key"), () => q.kw("value"), { kType: ":keyword", vType: ":keyword" });
    assert.equal(await kv.getValue("keywords", q.kw("key"), {
      kType: ":keyword", vType: ":keyword", ignoreKey: true
    }), ":value");
  } finally {
    await kv.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

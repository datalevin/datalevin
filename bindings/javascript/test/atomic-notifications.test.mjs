import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";

import { openKv, q, updateKv } from "../src/index.js";

const increment = (old, amount) => (old ?? 0) + amount;
const types = { kType: ":string", vType: ":long" };
const readTypes = { ...types, ignoreKey: true };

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

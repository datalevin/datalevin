import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";

import {
  apiInfo, connect, datom, fillDb, initDb, openKv, schemaAttr, tx, uuid
} from "../src/index.js";

function intValue(value) {
  return typeof value === "bigint" ? Number(value) : value;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("apiInfo reports a version", async () => {
  assert.equal(typeof (await apiInfo())["datalevin-version"], "string");
});

test(
  "pure UUID values and id-less entities lower through the runtime",
  { timeout: 30000 },
  async () => {
    const id = uuid("550e8400-e29b-41d4-a716-446655440000");
    const conn = await connect(null, {
      schema: {
        ":record/id": schemaAttr({
          valueType: ":db.type/uuid",
          unique: ":db.unique/identity"
        })
      },
      opts: { ":kv-opts": { ":inmemory?": true } }
    });

    try {
      await conn.transact(tx.data(tx.entity({ "record/id": id })));
      assert.equal(
        await conn.query("[:find ?id . :where [_ :record/id ?id]]"),
        id.toString()
      );
    } finally {
      await conn.close();
    }
  }
);

test(
  "explicit KV transactions serialize concurrent async reads and retire prepared views",
  { timeout: 30000 },
  async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dtlv-js-kv-owner-"));
    const kv = await openKv(dir);
    const opts = { kType: ":string", vType: ":long", ignoreKey: true };
    try {
      await kv.openDbi("data");
      await kv.transact([
        ...Array.from({ length: 16 }, (_, i) => [":put", `key-${i}`, i]),
        [":put", "marker", 0]
      ], {
        dbiName: "data", ...opts
      });
      for (let round = 1; round <= 4; round += 1) {
        const transaction = await kv.beginTransaction();
        let prepared;
        try {
          const reads = await Promise.all(Array.from({ length: 16 }, async (_, i) => {
            await sleep(i % 3);
            return intValue(await transaction.getValue("data", `key-${i}`, opts));
          }));
          assert.deepEqual(reads, Array.from({ length: 16 }, (_, i) => i));
          await transaction.transact([[":put", "marker", round]], { dbiName: "data", ...opts });
          prepared = await transaction.prepareGetValue("data", opts);
          assert.equal(intValue(await prepared.execute("marker")), round);
          if (round % 2 === 0) await transaction.commit();
          else await transaction.abort();
        } finally {
          await transaction.close();
        }
        assert.equal(intValue(await kv.getValue("data", "marker", opts)), round - (round % 2));
        await assert.rejects(() => prepared.execute("marker"));
      }
    } finally {
      await kv.close();
    }
  }
);

test(
  "bulk load initDb and fillDb cover datom inputs",
  { timeout: 30000 },
  async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dtlv-js-bulk-"));
    const schema = {
      ":name": {
        ":db/valueType": ":db.type/string",
        ":db/unique": ":db.unique/identity"
      }
    };
    const conn = await initDb([[1, ":name", "Ada"]], { dir, schema });

    try {
      assert.deepEqual(await conn.query("[:find [?name ...] :where [?e :name ?name]]"), ["Ada"]);

      assert.equal(await fillDb(conn, [[2, ":name", "Bob"]]), conn);
      assert.equal(await conn.fillDb([datom(3, ":name", "Cara")]), conn);

      const names = await conn.query("[:find [?name ...] :where [?e :name ?name]]");
      assert.deepEqual([...names].sort(), ["Ada", "Bob", "Cara"]);
    } finally {
      await conn.close();
    }
  }
);

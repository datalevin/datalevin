import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, test } from "node:test";

import { connect, openKv, datom, DatalevinError, fillDb, initDb, newClient, uuid } from "../src/index.js";
import { clojureCliAvailable, startLiveServer } from "../test-support/live-server.mjs";

const integrationAvailable = clojureCliAvailable();
const CLIENT_OPTS = {
  ":pool-size": 1,
  ":time-out": 5000,
  ":ha-write-retry-timeout-ms": 5000,
  ":ha-write-retry-delay-ms": 100
};
const SCHEMA = {
  ":name": {
    ":db/valueType": ":db.type/string",
    ":db/unique": ":db.unique/identity"
  }
};

function matchesPermission(permission, act, obj) {
  return permission[":permission/act"] === act && permission[":permission/obj"] === obj;
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(predicate, { timeoutMs = 5000, intervalMs = 50 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return true;
    }
    await delay(intervalMs);
  }
  return predicate();
}

async function ignoreErrors(action) {
  try {
    await action();
  } catch {
    // Best-effort cleanup for integration resources.
  }
}

let liveServer = null;

test(
  "remote bulk load supports initDb and both fillDb entry points",
  { skip: !integrationAvailable, timeout: 30000 },
  async () => {
    const uri = liveServer.databaseUri(`js-bulk-${randomUUID()}`);
    const schema = { ":value": { ":db/valueType": ":db.type/long" } };
    const query = "[:find (count ?e) . :where [?e :value]]";
    const datoms = Array.from({ length: 1003 }, (_, i) => [i + 1, ":value", i + 1]);
    const conn = await initDb(datoms, { dir: uri, schema });
    try {
      const observer = await connect(uri);
      try {
        assert.equal(await conn.query(query), 1003);
        assert.equal(await observer.query(query), 1003);
        assert.equal(await fillDb(conn, [[2000, ":value", 2000]]), conn);
        assert.equal(await conn.fillDb([datom(2001, ":value", 2001)]), conn);
        assert.equal(await observer.query(query), 1005);
        await conn.transact([{ ":db/id": -1, ":value": 9999 }]);
        assert.equal(await conn.query("[:find ?e . :where [?e :value 9999]]"), 2002);
      } finally {
        await observer.close();
      }
    } finally {
      await conn.close();
    }
    const reopened = await connect(uri);
    try {
      assert.equal(await reopened.query(query), 1006);
    } finally {
      await reopened.close();
    }
  }
);

before(async () => {
  if (integrationAvailable) {
    liveServer = await startLiveServer();
  }
});

after(async () => {
  if (liveServer !== null) {
    await liveServer.stop();
    liveServer = null;
  }
});

test(
  "client database lifecycle works against a live server",
  { skip: !integrationAvailable, timeout: 30000 },
  async () => {
    const suffix = randomUUID();
    const dbName = `js-client-db-${suffix}`;
    const client = await newClient(liveServer.adminUri(), CLIENT_OPTS);

    try {
      assert.equal(await client.disconnected(), false);

      await client.createDatabase(dbName, "datalog");
      const openInfo = await client.openDatabase(dbName, "datalog", {
        schema: SCHEMA,
        info: true
      });
      assert.equal(typeof openInfo, "object");
      assert.equal((await client.listDatabases()).includes(dbName), true);
      assert.equal((await client.listDatabasesInUse()).includes(dbName), true);
      const replicaStatus = await client.replicaStatus(dbName);
      assert.equal(replicaStatus[":db-name"], dbName);
      assert.equal(replicaStatus[":replica-running?"], false);

      await client.closeDatabase(dbName);
      await client.openDatabase(dbName, "datalog");
      assert.equal((await client.listDatabasesInUse()).includes(dbName), true);
      assert.equal(
        (await client.querySystem(
          "[:find [?name ...] :where [?e :database/name ?name]]"
        )).includes(dbName),
        true
      );
    } finally {
      await ignoreErrors(() => client.closeDatabase(dbName));
      await ignoreErrors(() => client.dropDatabase(dbName));
      await ignoreErrors(() => client.disconnect());
    }
  }
);

test(
  "client user, role, and permission flow works against a live server",
  { skip: !integrationAvailable, timeout: 30000 },
  async () => {
    const suffix = randomUUID();
    const dbName = `js-client-admin-${suffix}`;
    const username = `js-user-${suffix}`;
    const password = "secret-one";
    const nextPassword = "secret-two";
    const role = `js-role-${suffix}`;
    const roleKey = `:${role}`;
    const client = await newClient(liveServer.adminUri(), CLIENT_OPTS);
    let userClient = null;

    try {
      await client.createDatabase(dbName, "datalog");
      await client.openDatabase(dbName, "datalog", {
        schema: SCHEMA,
        info: true
      });

      await client.createUser(username, password);
      await client.resetPassword(username, nextPassword);
      await client.createRole(role);
      await client.assignRole(role, username);
      await client.grantPermission(
        role,
        ":datalevin.server/alter",
        ":datalevin.server/database",
        dbName
      );

      assert.equal((await client.listUsers()).includes(username), true);
      assert.equal((await client.listRoles()).includes(roleKey), true);
      assert.equal((await client.listUserRoles(username)).includes(roleKey), true);
      assert.equal(
        (await client.listRolePermissions(role)).some((permission) =>
          matchesPermission(permission, ":datalevin.server/alter", ":datalevin.server/database")
        ),
        true
      );
      assert.equal(
        (await client.listUserPermissions(username)).some((permission) =>
          matchesPermission(permission, ":datalevin.server/alter", ":datalevin.server/database")
        ),
        true
      );
      assert.equal(
        (await client.querySystem([
          ":find",
          ["?u", "..."],
          ":where",
          ["?e", ":user/name", "?u"]
        ])).includes(username),
        true
      );

      userClient = await newClient(liveServer.adminUri(username, nextPassword), CLIENT_OPTS);
      assert.equal(await userClient.disconnected(), false);
      await assert.rejects(async () => userClient.listDatabases(), DatalevinError);
      await userClient.disconnect();
      assert.equal(await userClient.disconnected(), true);

      await client.revokePermission(
        role,
        ":datalevin.server/alter",
        ":datalevin.server/database",
        dbName
      );
      await client.withdrawRole(role, username);

      assert.equal((await client.listUserRoles(username)).includes(roleKey), false);
      assert.equal(
        (await client.listRolePermissions(role)).some((permission) =>
          matchesPermission(permission, ":datalevin.server/alter", ":datalevin.server/database")
        ),
        false
      );
    } finally {
      await ignoreErrors(() => client.closeDatabase(dbName));
      await ignoreErrors(() => client.dropRole(role));
      await ignoreErrors(() => client.dropUser(username));
      await ignoreErrors(() => client.dropDatabase(dbName));
      if (userClient !== null) {
        await ignoreErrors(() => userClient.disconnect());
      }
      await ignoreErrors(() => client.disconnect());
    }
  }
);

test(
  "admin disconnect removes another client from showClients on a live server",
  { skip: !integrationAvailable, timeout: 30000 },
  async () => {
    const suffix = randomUUID();
    const dbName = `js-client-clients-${suffix}`;
    const client = await newClient(liveServer.adminUri(), CLIENT_OPTS);
    const otherClient = await newClient(liveServer.adminUri(), CLIENT_OPTS);

    try {
      const clientId = await client.clientId();
      const otherId = await otherClient.clientId();

      await client.createDatabase(dbName, "datalog");
      await client.openDatabase(dbName, "datalog", {
        schema: SCHEMA,
        info: true
      });

      const clients = await client.showClients();
      assert.equal(typeof clients[clientId], "object");
      assert.equal(typeof clients[otherId], "object");
      assert.equal(typeof clients[clientId][":open-dbs"], "object");
      assert.equal(typeof clients[clientId][":open-dbs"][dbName], "object");

      await client.disconnectClient(uuid(otherId));

      assert.equal(
        await waitFor(async () => {
          const currentClients = await client.showClients();
          return currentClients[otherId] === undefined;
        }),
        true
      );
    } finally {
      await ignoreErrors(() => client.closeDatabase(dbName));
      await ignoreErrors(() => client.dropDatabase(dbName));
      await ignoreErrors(() => otherClient.disconnect());
      await ignoreErrors(() => client.disconnect());
    }
  }
);

test("remote transaction views commit, abort and expire", {
  skip: !integrationAvailable, timeout: 30000
}, async () => {
  const conn = await connect(liveServer.databaseUri(`js-tx-${randomUUID()}`));
  const query = "[:find ?v . :where [1 :name ?v]]";
  try {
    const writing = await conn.beginTransaction();
    await writing.transact([{ ":db/id": 1, ":name": "Ada" }]);
    assert.equal(await writing.query(query), "Ada");
    await writing.abort();
    await assert.rejects(writing.query(query), DatalevinError);
    assert.equal(await conn.query(query), null);
    const app = await conn.datalogKv();
    await app.openDbi("counts");
    await conn.withTransaction(async tx => {
      await tx.transact([{ ":db/id": 1, ":name": "Grace" }]);
      const view = await tx.datalogKv();
      await view.update("counts", "k", () => 7);
      assert.equal(await view.getValue("counts", "k"), 7);
      assert.equal((await tx.pull("[*]", 1))[":name"], "Grace");
    });
    assert.equal(await conn.query(query), "Grace");
    assert.equal(await app.getValue("counts", "k"), 7);
  } finally {
    await conn.close();
  }
  const kv = await openKv(liveServer.databaseUri(`js-kv-tx-${randomUUID()}`));
  try {
    await kv.openDbi("items");
    const put = tx => tx.transact([[":put", "k", 3]], { dbiName: "items" });
    await assert.rejects(kv.withTransaction(async tx => {
      await put(tx);
      assert.equal(await tx.getValue("items", "k"), 3);
      assert.deepEqual(await tx.getRange("items", [":all"]), [["k", 3]]);
      throw new Error("rollback");
    }), /rollback/);
    assert.equal(await kv.getValue("items", "k"), null);
    await kv.withTransaction(put);
    assert.equal(await kv.getValue("items", "k"), 3);
  } finally {
    await kv.close();
  }
});

import * as services from "./services.js";
import { Codecs, HostValue, boundHandle, unwrapHandle } from "./codec.js";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { DatalevinConfigurationError, DatalevinError } from "./errors.js";
import {
  DatalogSymbol, EdnList, Form, Keyword, Uuid, plainObject, withContainer
} from "./form.js";

const require = createRequire(import.meta.url);
let addon;
let image;

function native() {
  if (addon) return addon;
  const name = `datalevin-node-${process.platform}-${process.arch}`;
  try {
    const local = fileURLToPath(new URL(`../native/${name}/_rust.node`, import.meta.url));
    const path = existsSync(local) ? local : require.resolve(name);
    const suffix = { darwin: "dylib", win32: "dll" }[process.platform] ?? "so";
    image = join(dirname(path), `libdatalevin.${suffix}`);
    addon = require(path);
    return addon;
  } catch (cause) {
    throw new DatalevinConfigurationError(
      `Unable to load ${name}. Install optional dependencies or build the addon.`,
      { cause }
    );
  }
}

function encode(value, active = new Set()) {
  if (typeof value === "bigint") return { tag: "integer", data: String(value) };
  if (value === null || typeof value !== "object") return value;
  if (value instanceof Keyword) return { tag: "keyword", data: value.name };
  if (value instanceof DatalogSymbol) return { tag: "symbol", data: value.name };
  if (value instanceof Uuid) return { tag: "uuid", data: value.value };
  if (value instanceof Date) {
    if (!Number.isFinite(+value)) throw new TypeError("Invalid date");
    return { tag: "instant", data: +value };
  }
  if (value instanceof Uint8Array) return Buffer.from(value);
  const convert = item => encode(item, active);
  return withContainer(value, active, () => {
    if (value instanceof EdnList) return { tag: "list", data: value.items.map(convert) };
    if (value instanceof Form) return convert(value.toForm());
    if (Array.isArray(value)) return value.map(convert);
    if (value instanceof Set) return { tag: "set", data: Array.from(value, convert) };
    if (value instanceof Map || plainObject(value)) {
      const entries = value instanceof Map ? value : Object.entries(value);
      return { tag: "map", data: Array.from(entries, ([k, v]) => [convert(k), convert(v)]) };
    }
    return new HostValue(value);
  });
}

function decode(value) {
  if (Array.isArray(value)) return value.map(decode);
  switch (value?.tag) {
    case "keyword": return new Keyword(value.data);
    case "symbol": return new DatalogSymbol(value.data);
    case "integer": return BigInt(value.data);
    case "instant": return new Date(value.data);
    case "map": {
      const pairs = decode(value.data);
      return pairs.every(([k]) => typeof k === "string")
        ? Object.fromEntries(pairs) : new Map(pairs);
    }
    default: return value;
  }
}

async function result(task, raw = false) {
  const reply = await task;
  if (reply.length === 2) {
    throw new DatalevinError(reply[1], { typeName: reply[0] });
  }
  return raw ? reply[0] : decode(reply[0]);
}

async function open(kind, dir, opts, schema = null, datoms = null) {
  let server = null;
  const options = new Map(opts instanceof Map ? opts : Object.entries(opts ?? {}));
  const backend = options.get(":backend") ?? options.get("backend")
    ?? process.env.DATALEVIN_BACKEND ?? "native";
  if (!["rust", "native"].includes(String(backend).replace(/^:/, "").toLowerCase())) {
    throw new DatalevinConfigurationError(`Unknown Datalevin backend: ${backend}`);
  }
  options.delete(":backend");
  options.delete("backend");
  if (typeof dir !== "string" || !dir) {
    throw new DatalevinConfigurationError("Expected a directory or dtlv:// URI.");
  }
  if (dir.startsWith("dtlv://")) {
    const url = new URL(dir);
    server = {
      addr: `${url.hostname || "localhost"}:${url.port || 8898}`,
      username: decodeURIComponent(url.username) || null,
      password: decodeURIComponent(url.password) || null
    };
    dir = decodeURIComponent(url.pathname.slice(1));
    if (kind !== "client" && !dir) {
      throw new DatalevinConfigurationError("The URI names no database.");
    }
    const clientOpts = kind === "client" ? options :
      options.get(":client-opts") ?? options.get("client-opts") ?? null;
    options.delete(":client-opts");
    options.delete("client-opts");
    server.clientOptions = encode(clientOpts);
  } else if (kind === "client" || dir.includes("://")) {
    throw new DatalevinConfigurationError("Expected a dtlv:// URI.");
  }
  const runtime = options.get(":runtime-opts") ?? options.get("runtime-opts");
  const registry = runtime?.[":udf-registry"] ?? runtime?.["udf-registry"];
  if (registry) {
    const bindings = { ...runtime, ":udf-registry": registry.handle.id() };
    delete bindings["udf-registry"];
    options.delete("runtime-opts");
    if (server) options.delete(":runtime-opts");
    else options.set(":runtime-opts", bindings);
  }
  const api = native();
  const rows = registry && datoms
    ? await registry._nativeBindings.convert(encode(datoms), true)
    : encode(datoms);
  const handle = await result(api.open(kind, dir, encode(schema),
    options.size ? encode(options) : null, server,
    rows, existsSync(image) ? image : null), true);
  return registry ? boundHandle(handle, registry) : handle;
}

// Keep competing writers out of the native queue while a transaction
// owns the store. Datalog and its borrowed KV view share this queue.
const abandonedWriters = new FinalizationRegistry(release => release());

class Resource {
  constructor(handle, temp = null) {
    this._handle = handle;
    this._temp = temp;
    this._writer = { ready: Promise.resolve() };
    this._managed = 0;
  }

  rawHandle() {
    this._owner?.rawHandle();
    if (!this._handle) throw new DatalevinError("Resource is closed");
    return this._handle;
  }

  async close() {
    if (!this._handle) return;
    const handle = this._handle;
    this._handle = null;
    // Wake queued callers even if the unfinished transaction is still held.
    if (!this._owner) this._writer.release?.();
    await result(handle.close());
    if (this._temp) await rm(this._temp, { recursive: true, force: true });
  }

  async _begin(Type) {
    this.rawHandle();
    if (this._transaction) {
      throw new DatalevinConfigurationError("Transaction already open");
    }
    let release;
    const previous = this._writer.ready;
    this._writer.ready = new Promise(resolve => { release = resolve; });
    await previous;
    this._writer.release = release;
    try {
      const tx = new Type(await result(this.rawHandle().begin(), true));
      tx._release = release;
      abandonedWriters.register(tx, release, tx);
      return tx;
    } catch (error) {
      release();
      throw error;
    }
  }

  async _write(run) {
    this.rawHandle();
    if (!this._transaction) await this._writer.ready;
    return result(run(this.rawHandle()));
  }

  async withTransaction(callback) {
    if (typeof callback !== "function") throw new TypeError("Expected a callback");
    if (this._transaction) {
      this.rawHandle();
      this._managed++;
      try { return await callback(this); }
      finally { this._managed--; }
    }
    const tx = await this.transaction();
    try {
      const value = await tx.withTransaction(callback);
      if (!await tx.closed()) await tx.commit();
      return value;
    } finally {
      await tx.close();
    }
  }

  async registerType(name, definition) {
    return this._embedded("register-type", kw(name), services.options(definition));
  }

  async _embedded(op, ...args) {
    return result(this.rawHandle().embedded(op, encode(args)));
  }

  async closed() { return !this._handle || (this._owner?.closed() ?? false); }
  toString() {
    return `<${this.constructor.name} ${this._handle ? "open" : "closed"}>`;
  }
  async [Symbol.asyncDispose]() { await this.close(); }
}

function transactionView(Base) {
  return class extends Base {
    _transaction = true;
    async _finish(commit) {
      const handle = this.rawHandle();
      this._handle = null;
      try {
        return await result(handle.finish(commit));
      } finally {
        abandonedWriters.unregister(this);
        this._release();
      }
    }
    async commit() {
      if (this._managed) {
        throw new DatalevinConfigurationError(
          "withTransaction commits after its callback returns"
        );
      }
      return this._finish(true);
    }
    async abort() { return this._finish(false); }
    async close() { if (this._handle) await this.abort(); }
  };
}

export class PreparedRead {
  constructor(run, owner = null) {
    this._run = run;
    this._owner = owner;
  }
  async execute(...args) {
    if (this._owner && args.length === 2) return this._run(...args);
    if (args.length !== 1) throw new TypeError("Expected one input");
    return this._owner ? this._run(this._owner, args[0]) : this._run(args[0]);
  }
}

export class Entity {
  constructor(data) { this._data = data; }
  async id() { return this._data[":db/id"]; }
  async has(attr) { return Object.hasOwn(this._data, attr); }
  async get(attr, fallback) {
    return await this.has(attr) ? this._data[attr] : fallback;
  }
  async touch() { return { ...this._data }; }
  async entries() { return Object.entries(this._data); }
  async keys() { return Object.keys(this._data); }
  async values() { return Object.values(this._data); }
}

export class Connection extends Resource {
  #listeners = new Map();
  #listenerId = 0;

  async beginTransaction() { return this.transaction(); }

  async transaction() {
    return this._begin(DatalogTransaction);
  }

  async _query(form, inputs, opts) {
    const sources = [];
    const positions = [];
    const values = inputs.map((value, index) => {
      if (!(value instanceof Connection)) return encode(value);
      positions.push(index);
      sources.push(unwrapHandle(value.rawHandle()));
      return null;
    });
    return result(this.rawHandle().query(
      encode(form), values, form instanceof Form, encode(opts), positions, sources
    ));
  }

  async query(form, ...inputs) { return this._query(form, inputs, null); }

  async explain(form, { inputs = [], opts = {} } = {}) {
    return this._query(form, inputs, opts);
  }

  async clear() {
    await this._embedded("clear");
    await this.close();
  }

  async txDataToSimulatedReport(data) {
    const [handle, report] = await result(this.rawHandle().simulate(encode(data)), true);
    return { ...decode(report), ":db-after": new Database(handle, this) };
  }

  async pull(pattern, eid) {
    return result(this.rawHandle().pull(encode(pattern), encode(eid)));
  }

  async pullMany(pattern, eids) {
    return Promise.all(eids.map(eid => this.pull(pattern, eid)));
  }

  async entityMap(eid) {
    return result(this.rawHandle().entityMap(encode(eid)));
  }

  async entity(eid) {
    const data = await this.entityMap(eid);
    return data === null ? null : new Entity(data);
  }

  async listen(callback, key = null) {
    this.rawHandle();
    if (key === null) {
      do { key = ++this.#listenerId; } while (this.#listeners.has(key));
    }
    this.#listeners.set(key, callback);
    return key;
  }

  async unlisten(key) { this.#listeners.delete(key); }

  async transact(data, meta = null) {
    const rows = encode(data);
    const report = await this._write(handle => handle.transact(rows, false));
    if (meta !== null) report[":tx-meta"] = meta;
    for (const callback of [...this.#listeners.values()]) await callback(report);
    return report;
  }

  async transactAsync(...args) { return this.transact(...args); }

  async transactAck(data, meta = null) {
    if (!this.#listeners.size) {
      const rows = encode(data);
      return this._write(handle => handle.transact(rows, true));
    }
    await this.transact(data, meta);
    return ":transacted";
  }

  async fillDb(datoms) {
    const rows = encode(Array.from(datoms));
    await this._write(handle => handle.fill(rows));
    return this;
  }

  async datalogKv() {
    const kv = new KV(await result(this.rawHandle().datalogKv(), true));
    kv._writer = this._writer;
    kv._transaction = this._transaction;
    kv._owner = this;
    return kv;
  }

  async updateSchema(patch, remove = null, rename = {}) {
    const names = new Map(Object.entries(rename).map(([k, v]) => [kw(k), kw(v)]));
    return this._embedded("update-schema", services.options(patch), kw(remove), names);
  }
  async indexRange(attr, start, end) {
    return this._embedded("index-range", kw(attr), start, end);
  }
  async indexAttr(attr) { return this._embedded("index-attr", kw(attr)); }
  async cardinality(attr) { return this._embedded("cardinality", kw(attr)); }
  async analyze(attr = null) {
    return attr == null ? this._embedded("analyze") : this._embedded("analyze", kw(attr));
  }
  async entid(eid) { return (await this.entityMap(eid))?.[":db/id"] ?? null; }
  async dbInfo() { return result(this.rawHandle().info()); }
  async schema() { return result(this.rawHandle().schema()); }
  async maxEid() { return (await this.dbInfo())[":max-eid"]; }
  async opts() { return (await this.dbInfo())[":opts"]; }
  async prepareQuery(form) {
    return new PreparedRead(args => this.query(form, ...args));
  }

  async preparePull(selector, opts = null) {
    if (opts && Object.keys(opts).length) {
      throw new DatalevinConfigurationError("Unsupported pull options");
    }
    return new PreparedRead((view, eid) => view.pull(selector, eid), this);
  }
}

class DatalogTransaction extends transactionView(Connection) {
  async abortTransact() { return this.abort(); }
}

export class Database extends Connection {
  constructor(handle, owner) {
    super(handle);
    this._owner = owner;
  }

  async close() { this._handle = null; }
}

function kw(value) {
  if (Array.isArray(value)) return value.map(kw);
  return typeof value === "string" ? new Keyword(value) : value;
}

function bounds([op, ...keys]) { return [kw(op), ...keys]; }

export class KV extends Resource {
  async newSearchEngine(opts) { return services.newSearchEngine(this, opts); }
  async searchIndexWriter(opts) { return services.searchIndexWriter(this, opts); }
  async newVectorIndex(opts) { return services.newVectorIndex(this, opts); }

  async beginTransaction() { return this.transaction(); }

  async transaction() {
    return this._begin(KVTransaction);
  }

  async update(name, key, fn, { kType = ":data", vType = ":data", args = [] } = {}) {
    if (typeof fn !== "function") throw new TypeError("Native updates require a function");
    return this.withTransaction(async tx => {
      const old = await tx.getValue(name, key, { kType, vType, ignoreKey: true });
      const value = await fn(old, ...args);
      if (value == null) throw new TypeError("A KV update must return a value");
      return tx.transact([[":put", key, value]], { dbiName: name, kType, vType });
    });
  }


  async getRange(name, range, {
    kType = ":data", vType = ":data", ignoreKey = false, limit = null, offset = 0
  } = {}) {
    const rows = await this._embedded("get-range", name, bounds(range), kw(kType), kw(vType), ignoreKey);
    return rows.slice(offset, limit === null ? undefined : offset + limit);
  }

  async getFirst(name, range, { kType = ":data", vType = ":data", ignoreKey = false } = {}) {
    return this._embedded("get-first", name, bounds(range), kw(kType), kw(vType), ignoreKey);
  }

  async getFirstN(name, n, range, { kType = ":data", vType = ":data", ignoreKey = false } = {}) {
    return this._embedded("get-first-n", name, n, bounds(range), kw(kType), kw(vType), ignoreKey);
  }

  async sync() { await this._embedded("sync"); }
  async copy(dest, compact = false) { await this._embedded("copy", dest, compact); }
  async getEnvFlags() { return this._embedded("get-env-flags"); }
  async setEnvFlags(flags, enabled) {
    return this._embedded("set-env-flags", new Set(Array.from(flags, kw)), enabled);
  }
  async txLogWatermarks() { return this._embedded("txlog-watermarks"); }
  async openTxLog(from, { upto = null, limit, offset = 0 } = {}) {
    const rows = await this._embedded("open-tx-log", from, ...(upto === null ? [] : [upto]));
    return rows.slice(offset, limit == null ? undefined : offset + limit);
  }
  async createSnapshot() { return this._embedded("create-snapshot"); }
  async listSnapshots() { return this._embedded("list-snapshots"); }
  async gcTxLogSegments(...args) { return this._embedded("gc-txlog-segments", ...args); }
  async stat(name) { return this._embedded("stat", name); }
  async clearDbi(name) { await this._embedded("clear-dbi", name); }
  async dropDbi(name) { await this._embedded("drop-dbi", name); }

  async putListItems(name, key, values, { kType = ":data", vType = ":data" } = {}) {
    return this._embedded("put-list-items", name, key, values, kw(kType), kw(vType));
  }

  async listRangeKeep(name, fn, range, {
    kType = ":data", vRange = [":all"], vType = ":data"
  } = {}) {
    const rows = await this._embedded("list-range", name, bounds(range),
                                      kw(kType), bounds(vRange), kw(vType));
    const result = [];
    for (const [key, value] of rows) {
      const item = await fn(key, value);
      if (item != null) result.push(item);
    }
    return result;
  }
  async getList(name, key, { kType = ":data", vType = ":data" } = {}) {
    return this._embedded("get-list", name, key, kw(kType), kw(vType));
  }

  async openDbi(name, opts = null) {
    await result(this.rawHandle().openDbi(name, encode(opts)));
  }

  async openListDbi(name, opts = {}) {
    const flags = opts?.[":flags"] ?? [":create", ":counted"];
    await this.openDbi(name, { ...opts, ":flags": new Set([...flags, ":dupsort"]) });
  }

  async entries(name) { return result(this.rawHandle().entries(name)); }
  async listDbis() { return result(this.rawHandle().listDbis()); }

  async transact(txs, { dbiName = null, kType = null, vType = null } = {}) {
    if ((!dbiName && (kType || vType)) || (!kType && vType)) {
      throw new TypeError("KV types require a DBI name and a key type.");
    }
    const rows = encode(txs);
    return this._write(handle =>
      handle.transact(rows, dbiName, encode(kType), encode(vType))
    );
  }

  async getValue(name, key, { kType = null, vType = null, ignoreKey = false } = {}) {
    if ((kType === null) !== (vType === null)) {
      throw new TypeError("Provide kType and vType together.");
    }
    return result(this.rawHandle().getValue(
      name, encode(key), kType === null || ignoreKey, encode(kType), encode(vType)
    ));
  }

  async prepareGetValue(name, options = {}) {
    return new PreparedRead((view, key) => view.getValue(name, key, { ignoreKey: true, ...options }), this);
  }
}

export class KVTransaction extends transactionView(KV) {}

export class Client extends Resource {
  async _call(op, ...args) { return result(this.rawHandle().request(op, encode(args))); }
  async disconnect() { return this.close(); }
  async disconnected() { return this.closed(); }
  async clientId() { return this._call("client-id"); }
  async listDatabases() { return this._call("list-databases"); }
  async listDatabasesInUse() { return this._call("list-databases-in-use"); }
  async createDatabase(name, type) {
    return this._call("create-database", name, new Keyword(type === "kv" ? "key-value" : type));
  }
  async openDatabase(name, type, { schema = null, opts = null, info = false } = {}) {
    if (String(type).replace(/^:/, "") !== "datalog") {
      throw new DatalevinConfigurationError("Expected a Datalog database");
    }
    return result(this.rawHandle().openDatabase(name, info, encode(schema), encode(opts)));
  }

  async querySystem(form, ...args) {
    if (typeof form === "string") form = await readEdn(form);
    else if (!(form instanceof Form)) form = await readEdn(native().queryText(encode(form)));
    return this._call("query-system", form, args);
  }

  async grantPermission(role, act, obj, target = null) {
    return this._permission("grant-permission", role, act, obj, target);
  }

  async revokePermission(role, act, obj, target = null) {
    return this._permission("revoke-permission", role, act, obj, target);
  }

  async _permission(op, role, act, obj, target) {
    if (String(kw(obj)) === ":datalevin.server/role") target = kw(target);
    return this._call(op, kw(role), kw(act), kw(obj), target);
  }

  async closeDatabase(name) { return this._call("close-database", name); }
  async dropDatabase(name) { return this._call("drop-database", name); }
  async replicaStatus(name) { return this._call("replica-status", name); }
  async createUser(user, password) { return this._call("create-user", user, password); }
  async dropUser(user) { return this._call("drop-user", user); }
  async resetPassword(user, password) { return this._call("reset-password", user, password); }
  async listUsers() { return this._call("list-users"); }
  async createRole(role) { return this._call("create-role", new Keyword(role)); }
  async dropRole(role) { return this._call("drop-role", new Keyword(role)); }
  async listRoles() { return this._call("list-roles"); }
  async assignRole(role, user) { return this._call("assign-role", new Keyword(role), user); }
  async withdrawRole(role, user) { return this._call("withdraw-role", new Keyword(role), user); }
  async listUserRoles(user) { return this._call("list-user-roles", user); }
  async listRolePermissions(role) { return this._call("list-role-permissions", new Keyword(role)); }
  async listUserPermissions(user) { return this._call("list-user-permissions", user); }
  async showClients() { return this._call("show-clients"); }
  async disconnectClient(id) { return this._call("disconnect-client", new Uuid(id)); }
}

async function database(dir, { schema = null, opts = null, shared = false } = {}, rows = null) {
  if (shared) throw new DatalevinConfigurationError("Shared connections are unsupported.");
  const temp = dir === null ? await mkdtemp(join(tmpdir(), "datalevin-")) : null;
  try {
    return new Connection(await open("db", dir ?? temp, opts, schema, rows), temp);
  } catch (error) {
    if (temp) await rm(temp, { recursive: true, force: true });
    throw error;
  }
}

export async function connect(dir = null, options) { return database(dir, options); }
export async function initDb(datoms, { dir = null, ...options } = {}) {
  return database(dir, options, Array.from(datoms));
}
export async function openKv(dir, opts = null) { return new KV(await open("kv", dir, opts)); }
export async function newClient(uri, opts = null) { return new Client(await open("client", uri, opts)); }
export async function readEdn(text) { return decode(native().readEdn(text)); }
export async function writeEdn(form) { return native().writeEdn(encode(form)); }
export async function keyword(value) { return new Keyword(value); }
export async function symbol(value) { return new DatalogSymbol(value); }
export const fillDb = (conn, rows) => conn.fillDb(rows);
export const transact = (conn, ...args) => conn.transact(...args);
export const transactAsync = transact;
export const transactAck = (conn, ...args) => conn.transactAck(...args);
export const datalogKv = conn => conn.datalogKv();
export const maxEid = conn => conn.maxEid();
export const prepareQuery = (conn, form) => conn.prepareQuery(form);
export const preparePull = (conn, ...args) => conn.preparePull(...args);
export const prepareGetValue = (kv, ...args) => kv.prepareGetValue(...args);
export const executePrepared = (prepared, ...args) => prepared.execute(...args);

export const indexAttr = (conn, attr) => conn.indexAttr(attr);
export const analyze = (conn, attr) => conn.analyze(attr);
export const cardinality = (conn, attr) => conn.cardinality(attr);
export async function apiInfo() {
  return { "datalevin-version": require("../package.json").version };
}
export const withTransaction = (target, callback) => target.withTransaction(callback);
export const updateKv = (kv, ...args) => kv.update(...args);
export const abortTransact = tx => tx.abortTransact();
export const txDataToSimulatedReport = (conn, data) => conn.txDataToSimulatedReport(data);

async function service(Type, kind, spec, functions) {
  const api = native();
  const invoke = functions && (async ([input, finish, borrowed]) => {
    let view;
    try {
      if (borrowed) {
        const handle = boundHandle(borrowed, null, functions);
        view = new Database(handle, null);
      }
      finish(true, await functions.invoke(input, encode, decode, view));
    } catch (error) {
      finish(false, String(error));
    } finally {
      if (view) await view.close();
    }
  });
  const handle = await result(api.service(
    kind, encode(spec), existsSync(image) ? image : null, invoke
  ), true);
  const call = (op, ...args) => result(handle.call(op, encode(args)));
  return new Type(handle, call, functions);
}

export function createUdfRegistry() {
  return service(services.UdfRegistry, "registry", null, new Codecs());
}

function modelSpec(spec, opts) {
  return { ...(typeof spec === "string" ? { ":provider": spec } : spec), ...opts };
}

export function newLLMProvider(spec, opts) {
  return service(services.LLMProvider, "llm", modelSpec(spec, opts));
}

export const newLlmProvider = newLLMProvider;

export function newEmbeddingProvider(spec, opts) {
  return service(services.EmbeddingProvider, "embedding", modelSpec(spec, opts));
}

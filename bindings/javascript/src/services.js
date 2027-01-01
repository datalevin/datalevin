import { Keyword, plainObject } from "./form.js";
import { DatalevinError } from "./errors.js";
import { UdfDescriptor } from "./udf-value.js";

export function options(value) {
  if (value instanceof Map || plainObject(value)) {
    const entries = value instanceof Map ? value : Object.entries(value);
    return new Map(Array.from(entries, ([k, v]) => [
      typeof k === "string" ? new Keyword(k) : k, options(v)
    ]));
  }
  if (Array.isArray(value)) return value.map(options);
  return typeof value === "string" && value.startsWith(":") ? new Keyword(value) : value;
}

class Index {
  constructor(kv, id) {
    this.kv = kv;
    this.id = id;
  }

  async closed() { return this.id === null || this.kv.closed(); }
  async close() {
    if (!await this.closed()) await this._call("close");
    this.id = null;
  }
  async [Symbol.asyncDispose]() { await this.close(); }
  async _call(op, ...args) {
    if (this.id === null) throw new DatalevinError("Index is closed");
    return this.kv._embedded("index", this.id, new Keyword(op), ...args);
  }
  async _change(op, ...args) {
    await this._call(op, ...args);
    return this;
  }
  async reIndex(opts = {}) { return this._change("re-index", options(opts)); }
}

export class SearchEngine extends Index {
  async addDoc(ref, text, checkExist = true) {
    return this._change("add", ref, text, checkExist);
  }
  async removeDoc(ref) { return this._change("remove", ref); }
  async clearDocs() { return this._change("clear"); }
  async docIndexed(ref) { return this._call("indexed", ref); }
  async docCount() { return this._call("count"); }
  async search(query, opts = {}) { return this._call("search", query, options(opts)); }
}

export class SearchIndexWriter extends Index {
  async write(ref, text) { return this._change("write", ref, text); }
  async commit() {
    const reply = await this._call("commit");
    this.id = null;
    return reply;
  }
}

export class VectorIndex extends Index {
  async info() { return this._call("info"); }
  async addVec(ref, vector) { return this._change("add", ref, Array.from(vector)); }
  async removeVec(ref) { return this._change("remove", ref); }
  async vecIndexed(ref) { return this._call("indexed", ref); }
  async searchVec(vector, opts = {}) {
    return this._call("search", Array.from(vector), options(opts));
  }
  async forceCheckpoint() { return this._change("checkpoint"); }
  async checkpointState() { return this._call("state"); }
  async clear() {
    await this._call("clear");
    this.id = null;
    return this;
  }
}

async function index(kv, kind, Type, opts = {}) {
  const id = await kv._embedded(
    "index", new Keyword(kind), new Keyword("open"), options(opts)
  );
  return new Type(kv, id);
}

export const newSearchEngine = (kv, opts) => index(kv, "search", SearchEngine, opts);
export const searchIndexWriter = (kv, opts) => index(kv, "writer", SearchIndexWriter, opts);
export const newVectorIndex = (kv, opts) => index(kv, "vector", VectorIndex, opts);
export const reIndex = (index, opts) => index.reIndex(opts);

export const createAnalyzer = ({ tokenizer = null, tokenFilters = [] } = {}) =>
  ({ ":embedded/analyzer": { regexp: tokenizer, filters: tokenFilters } });
export const createRegexpTokenizer = pattern => pattern.source ?? pattern;
export const lowerCaseTokenFilter = () => [":lower-case"];
export const unaccentTokenFilter = () => [":unaccent"];
export const prefixTokenFilter = () => [":prefix"];
export const enStopWordsTokenFilter = () => [":english"];
export const createStopWordsTokenFilter = words => [":stop-words", Array.from(words)];
export const createNgramTokenFilter = (min, max = min) => [":ngram", min, max];
export const createMinLengthTokenFilter = size => [":min-length", size];
export const createMaxLengthTokenFilter = size => [":max-length", size];
export const createStemmingTokenFilter = lang => [":stemming", lang];

class Service {
  constructor(handle, call) {
    this.handle = handle;
    this._call = call;
  }

  async close() {
    if (this.handle) await this.handle.close();
    this.handle = null;
  }
  async closed() { return !this.handle; }
  async [Symbol.asyncDispose]() { await this.close(); }
}

class Model extends Service {
  async metadata() { return this._call("metadata"); }
  async tokenCount(text, opts = {}) { return this._call("token-count", text, options(opts)); }
}

export class LLMProvider extends Model {
  async contextSize() { return this._call("context-size"); }
  async generateText(prompt, maxTokens, opts = {}) {
    return this._call("generate", prompt, maxTokens, options(opts));
  }
  async summarizeText(text, maxTokens, opts = {}) {
    return this._call("summarize", text, maxTokens, options(opts));
  }
}

export class EmbeddingProvider extends Model {
  async dimensions() { return this._call("dimensions"); }
  async embedText(text, opts = {}) { return this._call("embed-text", text, options(opts)); }
  async embedTexts(texts, opts = {}) { return this._call("embed-texts", texts, options(opts)); }
  async tokenCounts(texts, opts = {}) { return this._call("token-counts", texts, options(opts)); }
  async truncateText(text, maxTokens, opts = {}) {
    return this._call("truncate-text", text, maxTokens, options(opts));
  }
  async truncateItem(item, maxTokens, opts = {}) {
    return this._call("truncate-item", item, maxTokens, options(opts));
  }
}

export class UdfRegistry extends Service {
  constructor(handle, call, functions) {
    super(handle, call);
    this._nativeBindings = functions;
    this.functions = functions.functions;
  }

  async bindNativeType(name, cls, definition, { equals } = {}) {
    this._nativeBindings.bind(name, cls, definition, equals);
    return this;
  }

  async register(descriptor, fn) {
    if (typeof fn !== "function") throw new TypeError("Expected a function");
    const desc = UdfDescriptor.from(descriptor);
    await this._call("register", desc);
    this.functions.set(desc, fn);
    return this;
  }

  async unregister(descriptor) {
    const desc = UdfDescriptor.from(descriptor);
    await this._call("unregister", desc);
    this.functions.delete(desc);
    return this;
  }

  registered(descriptor) { return this.functions.has(UdfDescriptor.from(descriptor)); }
  async close() {
    await super.close();
    this.functions.clear();
  }
  queryUdf(id, fn, opts) { return this.register(UdfDescriptor.queryFn(id, opts), fn); }
  predicateUdf(id, fn, opts) { return this.register(UdfDescriptor.predicate(id, opts), fn); }
  txUdf(id, fn, opts) { return this.register(UdfDescriptor.txFn(id, opts), fn); }
  analyzerUdf(id, fn, opts) { return this.register(UdfDescriptor.analyzer(id, opts), fn); }
  queryAnalyzerUdf(id, fn, opts) { return this.register(UdfDescriptor.queryAnalyzer(id, opts), fn); }
  orderUdf(id, fn, opts) { return this.register(UdfDescriptor.orderFn(id, opts), fn); }
  serializerUdf(id, fn, opts) { return this.register(UdfDescriptor.serializer(id, opts), fn); }
  deserializerUdf(id, fn, opts) { return this.register(UdfDescriptor.deserializer(id, opts), fn); }
}

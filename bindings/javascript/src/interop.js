function datomMapValue(value, key) {
  return value?.[`:${key}`] ?? value?.[key] ?? null;
}

function datomField(value, key, index) {
  if (Array.isArray(value)) {
    return index < value.length ? value[index] : null;
  }
  if (value !== null && typeof value === "object") {
    return datomMapValue(value, key);
  }
  throw new TypeError("Expected datom-shaped array or object.");
}

export function schemaAttr({
  valueType = null,
  cardinality = null,
  unique = null,
  index = null,
  noIndex = null,
  fulltext = null,
  isComponent = null,
  noHistory = null,
  doc = null,
  tupleType = null,
  tupleTypes = null,
  tupleAttrs = null,
  attrPreds = null,
  fulltextDomains = null,
  fulltextAutoDomain = null,
  embedding = null,
  embeddingDomains = null,
  embeddingAutoDomain = null,
  vectorDomains = null,
  idocFormat = null,
  idocDomain = null,
  idocIndexedPaths = null,
  idocExcludedPaths = null,
  extra = null,
  ...props
} = {}) {
  const spec = { ...props };
  if (valueType !== null && valueType !== undefined) {
    spec[":db/valueType"] = valueType;
  }
  if (cardinality !== null && cardinality !== undefined) {
    spec[":db/cardinality"] = cardinality;
  }
  if (unique !== null && unique !== undefined) {
    spec[":db/unique"] = unique;
  }
  if (index !== null && index !== undefined) {
    spec[":db/index"] = Boolean(index);
  }
  if (noIndex !== null && noIndex !== undefined) {
    spec[":db/noindex"] = Boolean(noIndex);
  }
  if (fulltext !== null && fulltext !== undefined) {
    spec[":db/fulltext"] = Boolean(fulltext);
  }
  if (isComponent !== null && isComponent !== undefined) {
    spec[":db/isComponent"] = Boolean(isComponent);
  }
  if (noHistory !== null && noHistory !== undefined) {
    spec[":db/noHistory"] = Boolean(noHistory);
  }
  if (doc !== null && doc !== undefined) {
    spec[":db/doc"] = doc;
  }
  if (tupleType !== null && tupleType !== undefined) {
    spec[":db/tupleType"] = tupleType;
  }
  if (tupleTypes !== null && tupleTypes !== undefined) {
    spec[":db/tupleTypes"] = [...tupleTypes];
  }
  if (tupleAttrs !== null && tupleAttrs !== undefined) {
    spec[":db/tupleAttrs"] = [...tupleAttrs];
  }
  if (attrPreds !== null && attrPreds !== undefined) {
    spec[":db.attr/preds"] = attrPreds;
  }
  if (fulltextDomains !== null && fulltextDomains !== undefined) {
    spec[":db.fulltext/domains"] = [...fulltextDomains];
  }
  if (fulltextAutoDomain !== null && fulltextAutoDomain !== undefined) {
    spec[":db.fulltext/autoDomain"] = Boolean(fulltextAutoDomain);
  }
  if (embedding !== null && embedding !== undefined) {
    spec[":db/embedding"] = Boolean(embedding);
  }
  if (embeddingDomains !== null && embeddingDomains !== undefined) {
    spec[":db.embedding/domains"] = [...embeddingDomains];
  }
  if (embeddingAutoDomain !== null && embeddingAutoDomain !== undefined) {
    spec[":db.embedding/autoDomain"] = Boolean(embeddingAutoDomain);
  }
  if (vectorDomains !== null && vectorDomains !== undefined) {
    spec[":db.vec/domains"] = [...vectorDomains];
  }
  if (idocFormat !== null && idocFormat !== undefined) {
    spec[":db/idocFormat"] = keywordValue(idocFormat);
  }
  if (idocDomain !== null && idocDomain !== undefined) {
    spec[":db/domain"] = idocDomain;
  }
  if (idocIndexedPaths !== null && idocIndexedPaths !== undefined) {
    spec[":db.idoc/indexedPaths"] = [...idocIndexedPaths];
  }
  if (idocExcludedPaths !== null && idocExcludedPaths !== undefined) {
    spec[":db.idoc/excludedPaths"] = [...idocExcludedPaths];
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(spec, extra);
  }
  return spec;
}

export function fulltextAttr({
  valueType = ":db.type/string",
  domains = null,
  autoDomain = null,
  extra = null,
  ...schemaProps
} = {}) {
  const merged = { ":db/fulltext": true };
  if (domains !== null && domains !== undefined) {
    merged[":db.fulltext/domains"] = [...domains];
  }
  if (autoDomain !== null && autoDomain !== undefined) {
    merged[":db.fulltext/autoDomain"] = Boolean(autoDomain);
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(merged, extra);
  }
  return schemaAttr({ valueType, extra: merged, ...schemaProps });
}

export function embeddingAttr({
  valueType = ":db.type/string",
  domains = null,
  autoDomain = null,
  extra = null,
  ...schemaProps
} = {}) {
  const merged = { ":db/embedding": true };
  if (domains !== null && domains !== undefined) {
    merged[":db.embedding/domains"] = [...domains];
  }
  if (autoDomain !== null && autoDomain !== undefined) {
    merged[":db.embedding/autoDomain"] = Boolean(autoDomain);
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(merged, extra);
  }
  return schemaAttr({ valueType, extra: merged, ...schemaProps });
}

export function vectorAttr({ domains = null, extra = null, ...schemaProps } = {}) {
  const merged = {};
  if (domains !== null && domains !== undefined) {
    merged[":db.vec/domains"] = [...domains];
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(merged, extra);
  }
  return schemaAttr({ valueType: ":db.type/vec", extra: merged, ...schemaProps });
}

export function idocAttr({
  format = null,
  domain = null,
  indexedPaths = null,
  excludedPaths = null,
  extra = null,
  ...schemaProps
} = {}) {
  const merged = {};
  if (format !== null && format !== undefined) {
    merged[":db/idocFormat"] = keywordValue(format);
  }
  if (domain !== null && domain !== undefined) {
    merged[":db/domain"] = domain;
  }
  if (indexedPaths !== null && indexedPaths !== undefined) {
    merged[":db.idoc/indexedPaths"] = [...indexedPaths];
  }
  if (excludedPaths !== null && excludedPaths !== undefined) {
    merged[":db.idoc/excludedPaths"] = [...excludedPaths];
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(merged, extra);
  }
  return schemaAttr({ valueType: ":db.type/idoc", extra: merged, ...schemaProps });
}

export function searchOptions({
  top = null,
  limit = null,
  offset = null,
  pagingCachePages = null,
  display = null,
  domains = null,
  proximityExpansion = null,
  proximityMaxDist = null,
  indexingMode = null,
  analyzer = null,
  queryAnalyzer = null,
  extra = null
} = {}) {
  const opts = {};
  if (top !== null && top !== undefined) {
    opts[":top"] = top;
  }
  if (limit !== null && limit !== undefined) {
    opts[":limit"] = limit;
  }
  if (offset !== null && offset !== undefined) {
    opts[":offset"] = offset;
  }
  if (pagingCachePages !== null && pagingCachePages !== undefined) {
    opts[":paging-cache-pages"] = pagingCachePages;
  }
  if (display !== null && display !== undefined) {
    opts[":display"] = keywordValue(display);
  }
  if (domains !== null && domains !== undefined) {
    opts[":domains"] = [...domains];
  }
  if (proximityExpansion !== null && proximityExpansion !== undefined) {
    opts[":proximity-expansion"] = proximityExpansion;
  }
  if (proximityMaxDist !== null && proximityMaxDist !== undefined) {
    opts[":proximity-max-dist"] = proximityMaxDist;
  }
  if (indexingMode !== null && indexingMode !== undefined) {
    opts[":indexing-mode"] = keywordValue(indexingMode);
  }
  if (analyzer !== null && analyzer !== undefined) {
    opts[":analyzer"] = analyzer;
  }
  if (queryAnalyzer !== null && queryAnalyzer !== undefined) {
    opts[":query-analyzer"] = queryAnalyzer;
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function searchDomain({
  domain = null,
  indexPosition = null,
  includeText = null,
  indexingMode = null,
  analyzer = null,
  queryAnalyzer = null,
  extra = null
} = {}) {
  const opts = {};
  if (domain !== null && domain !== undefined) {
    opts[":domain"] = domain;
  }
  if (indexPosition !== null && indexPosition !== undefined) {
    opts[":index-position?"] = Boolean(indexPosition);
  }
  if (includeText !== null && includeText !== undefined) {
    opts[":include-text?"] = Boolean(includeText);
  }
  if (indexingMode !== null && indexingMode !== undefined) {
    opts[":indexing-mode"] = keywordValue(indexingMode);
  }
  if (analyzer !== null && analyzer !== undefined) {
    opts[":analyzer"] = analyzer;
  }
  if (queryAnalyzer !== null && queryAnalyzer !== undefined) {
    opts[":query-analyzer"] = queryAnalyzer;
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function vectorOptions({
  dimensions = null,
  metricType = null,
  quantization = null,
  connectivity = null,
  expansionAdd = null,
  expansionSearch = null,
  domain = null,
  indexingMode = null,
  extra = null
} = {}) {
  const opts = {};
  if (dimensions !== null && dimensions !== undefined) {
    opts[":dimensions"] = dimensions;
  }
  if (metricType !== null && metricType !== undefined) {
    opts[":metric-type"] = keywordValue(metricType);
  }
  if (quantization !== null && quantization !== undefined) {
    opts[":quantization"] = keywordValue(quantization);
  }
  if (connectivity !== null && connectivity !== undefined) {
    opts[":connectivity"] = connectivity;
  }
  if (expansionAdd !== null && expansionAdd !== undefined) {
    opts[":expansion-add"] = expansionAdd;
  }
  if (expansionSearch !== null && expansionSearch !== undefined) {
    opts[":expansion-search"] = expansionSearch;
  }
  if (domain !== null && domain !== undefined) {
    opts[":domain"] = domain;
  }
  if (indexingMode !== null && indexingMode !== undefined) {
    opts[":indexing-mode"] = keywordValue(indexingMode);
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function embeddingOptions({
  provider = null,
  model = null,
  baseUrl = null,
  endpoint = null,
  apiKey = null,
  apiKeyEnv = null,
  headers = null,
  timeoutMs = null,
  queryPrefix = null,
  documentPrefix = null,
  requestDimensions = null,
  embeddingMetadata = null,
  dimensions = null,
  metricType = null,
  indexingMode = null,
  extra = null
} = {}) {
  const opts = {};
  if (provider !== null && provider !== undefined) {
    opts[":provider"] = keywordValue(provider);
  }
  if (model !== null && model !== undefined) {
    opts[":model"] = model;
  }
  if (baseUrl !== null && baseUrl !== undefined) {
    opts[":base-url"] = baseUrl;
  }
  if (endpoint !== null && endpoint !== undefined) {
    opts[":endpoint"] = endpoint;
  }
  if (apiKey !== null && apiKey !== undefined) {
    opts[":api-key"] = apiKey;
  }
  if (apiKeyEnv !== null && apiKeyEnv !== undefined) {
    opts[":api-key-env"] = apiKeyEnv;
  }
  if (headers !== null && headers !== undefined) {
    opts[":headers"] = { ...headers };
  }
  if (timeoutMs !== null && timeoutMs !== undefined) {
    opts[":timeout-ms"] = timeoutMs;
  }
  if (queryPrefix !== null && queryPrefix !== undefined) {
    opts[":query-prefix"] = queryPrefix;
  }
  if (documentPrefix !== null && documentPrefix !== undefined) {
    opts[":document-prefix"] = documentPrefix;
  }
  if (requestDimensions !== null && requestDimensions !== undefined) {
    opts[":request-dimensions"] = requestDimensions;
  }
  if (embeddingMetadata !== null && embeddingMetadata !== undefined) {
    opts[":embedding-metadata"] = { ...embeddingMetadata };
  }
  if (dimensions !== null && dimensions !== undefined) {
    opts[":dimensions"] = dimensions;
  }
  if (metricType !== null && metricType !== undefined) {
    opts[":metric-type"] = keywordValue(metricType);
  }
  if (indexingMode !== null && indexingMode !== undefined) {
    opts[":indexing-mode"] = keywordValue(indexingMode);
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function idocDomain({ indexedPaths = null, excludedPaths = null, extra = null } = {}) {
  const opts = {};
  if (indexedPaths !== null && indexedPaths !== undefined) {
    opts[":indexed-paths"] = [...indexedPaths];
  }
  if (excludedPaths !== null && excludedPaths !== undefined) {
    opts[":excluded-paths"] = [...excludedPaths];
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function idocOptions({ domains = null, extra = null } = {}) {
  const opts = {};
  if (domains !== null && domains !== undefined) {
    opts[":domains"] = [...domains];
  }
  if (extra !== null && extra !== undefined) {
    Object.assign(opts, extra);
  }
  return opts;
}

export function txEntity(dbId = null, attrs = {}) {
  const entity = { ...attrs };
  if (dbId !== null && dbId !== undefined) {
    entity[":db/id"] = dbId;
  }
  return entity;
}

export function txAdd(entityId, attr, value) {
  return [":db/add", entityId, attrKey(attr), value];
}

export function txRetract(entityId, attr, value) {
  return [":db/retract", entityId, attrKey(attr), value];
}

export function txRetractEntity(entityId) {
  return [":db/retractEntity", entityId];
}

export function txEnsure(predicate, ...args) {
  return [":db/ensure", predicate, ...args];
}

export function datom(e, attr, value, tx = undefined, added = undefined) {
  if (added !== undefined && tx === undefined) {
    throw new TypeError("tx is required when added is provided");
  }
  if (added !== undefined) {
    return [e, attr, value, tx, added];
  }
  if (tx !== undefined) {
    return [e, attr, value, tx];
  }
  return [e, attr, value];
}

export function datomIs(value) {
  if (Array.isArray(value)) {
    return value.length >= 3 && value.length <= 5;
  }
  return value !== null
    && typeof value === "object"
    && datomMapValue(value, "e") !== null
    && datomMapValue(value, "a") !== null
    && datomMapValue(value, "v") !== null;
}

export function datomE(value) {
  return datomField(value, "e", 0);
}

export function datomA(value) {
  return datomField(value, "a", 1);
}

export function datomV(value) {
  return datomField(value, "v", 2);
}

export function datomTx(value) {
  return datomField(value, "tx", 3);
}

export function datomAdded(value) {
  return datomField(value, "added", 4);
}

function attrKey(attr) {
  return typeof attr === "string" && attr.startsWith(":") ? attr : `:${attr}`;
}

function keywordValue(value) {
  const text = String(value);
  return text.startsWith(":") ? text : `:${text}`;
}

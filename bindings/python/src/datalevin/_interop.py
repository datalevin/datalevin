"""Public form constructors and connection operations."""

from __future__ import annotations

from ._forms import Keyword, Symbol
from ._rust_backend import Connection, _native

_MISSING = object()


def read_edn(edn):
    return _native().read_edn(edn)


def write_edn(value):
    return _native().write_edn(value)


def keyword(value):
    return Keyword(value)


def symbol(value):
    return Symbol(value)


def schema_attr(
    *,
    value_type=None,
    cardinality=None,
    unique=None,
    index=None,
    no_index=None,
    fulltext=None,
    is_component=None,
    no_history=None,
    doc=None,
    tuple_type=None,
    tuple_types=None,
    tuple_attrs=None,
    attr_preds=None,
    fulltext_domains=None,
    fulltext_auto_domain=None,
    embedding=None,
    embedding_domains=None,
    embedding_auto_domain=None,
    vector_domains=None,
    idoc_format=None,
    idoc_domain=None,
    idoc_indexed_paths=None,
    idoc_excluded_paths=None,
    extra=None,
):
    """Build one schema attribute map using the public Python data convention."""

    spec = {}
    if value_type is not None:
        spec[":db/valueType"] = value_type
    if cardinality is not None:
        spec[":db/cardinality"] = cardinality
    if unique is not None:
        spec[":db/unique"] = unique
    if index is not None:
        spec[":db/index"] = bool(index)
    if no_index is not None:
        spec[":db/noindex"] = bool(no_index)
    if fulltext is not None:
        spec[":db/fulltext"] = bool(fulltext)
    if is_component is not None:
        spec[":db/isComponent"] = bool(is_component)
    if no_history is not None:
        spec[":db/noHistory"] = bool(no_history)
    if doc is not None:
        spec[":db/doc"] = doc
    if tuple_type is not None:
        spec[":db/tupleType"] = tuple_type
    if tuple_types is not None:
        spec[":db/tupleTypes"] = list(tuple_types)
    if tuple_attrs is not None:
        spec[":db/tupleAttrs"] = list(tuple_attrs)
    if attr_preds is not None:
        spec[":db.attr/preds"] = attr_preds
    if fulltext_domains is not None:
        spec[":db.fulltext/domains"] = list(fulltext_domains)
    if fulltext_auto_domain is not None:
        spec[":db.fulltext/autoDomain"] = bool(fulltext_auto_domain)
    if embedding is not None:
        spec[":db/embedding"] = bool(embedding)
    if embedding_domains is not None:
        spec[":db.embedding/domains"] = list(embedding_domains)
    if embedding_auto_domain is not None:
        spec[":db.embedding/autoDomain"] = bool(embedding_auto_domain)
    if vector_domains is not None:
        spec[":db.vec/domains"] = list(vector_domains)
    if idoc_format is not None:
        spec[":db/idocFormat"] = _keyword_value(idoc_format)
    if idoc_domain is not None:
        spec[":db/domain"] = idoc_domain
    if idoc_indexed_paths is not None:
        spec[":db.idoc/indexedPaths"] = list(idoc_indexed_paths)
    if idoc_excluded_paths is not None:
        spec[":db.idoc/excludedPaths"] = list(idoc_excluded_paths)
    if extra:
        spec.update(extra)
    return spec


def fulltext_attr(
    *,
    value_type=":db.type/string",
    domains=None,
    auto_domain=None,
    extra=None,
    **schema_kwargs,
):
    """Build a full-text indexed schema attribute."""

    merged = {":db/fulltext": True}
    if domains is not None:
        merged[":db.fulltext/domains"] = list(domains)
    if auto_domain is not None:
        merged[":db.fulltext/autoDomain"] = bool(auto_domain)
    if extra:
        merged.update(extra)
    return schema_attr(value_type=value_type, extra=merged, **schema_kwargs)


def embedding_attr(
    *,
    value_type=":db.type/string",
    domains=None,
    auto_domain=None,
    extra=None,
    **schema_kwargs,
):
    """Build an embedding-indexed text schema attribute."""

    merged = {":db/embedding": True}
    if domains is not None:
        merged[":db.embedding/domains"] = list(domains)
    if auto_domain is not None:
        merged[":db.embedding/autoDomain"] = bool(auto_domain)
    if extra:
        merged.update(extra)
    return schema_attr(value_type=value_type, extra=merged, **schema_kwargs)


def vector_attr(*, domains=None, extra=None, **schema_kwargs):
    """Build a vector schema attribute."""

    merged = {}
    if domains is not None:
        merged[":db.vec/domains"] = list(domains)
    if extra:
        merged.update(extra)
    return schema_attr(value_type=":db.type/vec", extra=merged, **schema_kwargs)


def idoc_attr(
    *,
    format=None,
    domain=None,
    indexed_paths=None,
    excluded_paths=None,
    extra=None,
    **schema_kwargs,
):
    """Build an indexed-document schema attribute."""

    merged = {}
    if format is not None:
        merged[":db/idocFormat"] = _keyword_value(format)
    if domain is not None:
        merged[":db/domain"] = domain
    if indexed_paths is not None:
        merged[":db.idoc/indexedPaths"] = list(indexed_paths)
    if excluded_paths is not None:
        merged[":db.idoc/excludedPaths"] = list(excluded_paths)
    if extra:
        merged.update(extra)
    return schema_attr(value_type=":db.type/idoc", extra=merged, **schema_kwargs)


def search_options(
    *,
    top=None,
    limit=None,
    offset=None,
    paging_cache_pages=None,
    display=None,
    domains=None,
    proximity_expansion=None,
    proximity_max_dist=None,
    indexing_mode=None,
    analyzer=None,
    query_analyzer=None,
    extra=None,
):
    """Build full-text query/default options."""

    opts = {}
    if top is not None:
        opts[":top"] = top
    if limit is not None:
        opts[":limit"] = limit
    if offset is not None:
        opts[":offset"] = offset
    if paging_cache_pages is not None:
        opts[":paging-cache-pages"] = paging_cache_pages
    if display is not None:
        opts[":display"] = _keyword_value(display)
    if domains is not None:
        opts[":domains"] = list(domains)
    if proximity_expansion is not None:
        opts[":proximity-expansion"] = proximity_expansion
    if proximity_max_dist is not None:
        opts[":proximity-max-dist"] = proximity_max_dist
    if indexing_mode is not None:
        opts[":indexing-mode"] = _keyword_value(indexing_mode)
    if analyzer is not None:
        opts[":analyzer"] = analyzer
    if query_analyzer is not None:
        opts[":query-analyzer"] = query_analyzer
    if extra:
        opts.update(extra)
    return opts


def search_domain(
    *,
    domain=None,
    index_position=None,
    include_text=None,
    indexing_mode=None,
    analyzer=None,
    query_analyzer=None,
    extra=None,
):
    """Build a full-text domain option map."""

    opts = {}
    if domain is not None:
        opts[":domain"] = domain
    if index_position is not None:
        opts[":index-position?"] = bool(index_position)
    if include_text is not None:
        opts[":include-text?"] = bool(include_text)
    if indexing_mode is not None:
        opts[":indexing-mode"] = _keyword_value(indexing_mode)
    if analyzer is not None:
        opts[":analyzer"] = analyzer
    if query_analyzer is not None:
        opts[":query-analyzer"] = query_analyzer
    if extra:
        opts.update(extra)
    return opts


def vector_options(
    *,
    dimensions=None,
    metric_type=None,
    quantization=None,
    connectivity=None,
    expansion_add=None,
    expansion_search=None,
    domain=None,
    indexing_mode=None,
    extra=None,
):
    """Build vector index/domain/default options."""

    opts = {}
    if dimensions is not None:
        opts[":dimensions"] = dimensions
    if metric_type is not None:
        opts[":metric-type"] = _keyword_value(metric_type)
    if quantization is not None:
        opts[":quantization"] = _keyword_value(quantization)
    if connectivity is not None:
        opts[":connectivity"] = connectivity
    if expansion_add is not None:
        opts[":expansion-add"] = expansion_add
    if expansion_search is not None:
        opts[":expansion-search"] = expansion_search
    if domain is not None:
        opts[":domain"] = domain
    if indexing_mode is not None:
        opts[":indexing-mode"] = _keyword_value(indexing_mode)
    if extra:
        opts.update(extra)
    return opts


def embedding_options(
    *,
    provider=None,
    model=None,
    base_url=None,
    endpoint=None,
    api_key=None,
    api_key_env=None,
    headers=None,
    timeout_ms=None,
    query_prefix=None,
    document_prefix=None,
    request_dimensions=None,
    embedding_metadata=None,
    dimensions=None,
    metric_type=None,
    indexing_mode=None,
    extra=None,
):
    """Build embedding provider/domain/default options."""

    opts = {}
    if provider is not None:
        opts[":provider"] = _keyword_value(provider)
    if model is not None:
        opts[":model"] = model
    if base_url is not None:
        opts[":base-url"] = base_url
    if endpoint is not None:
        opts[":endpoint"] = endpoint
    if api_key is not None:
        opts[":api-key"] = api_key
    if api_key_env is not None:
        opts[":api-key-env"] = api_key_env
    if headers is not None:
        opts[":headers"] = dict(headers)
    if timeout_ms is not None:
        opts[":timeout-ms"] = timeout_ms
    if query_prefix is not None:
        opts[":query-prefix"] = query_prefix
    if document_prefix is not None:
        opts[":document-prefix"] = document_prefix
    if request_dimensions is not None:
        opts[":request-dimensions"] = request_dimensions
    if embedding_metadata is not None:
        opts[":embedding-metadata"] = dict(embedding_metadata)
    if dimensions is not None:
        opts[":dimensions"] = dimensions
    if metric_type is not None:
        opts[":metric-type"] = _keyword_value(metric_type)
    if indexing_mode is not None:
        opts[":indexing-mode"] = _keyword_value(indexing_mode)
    if extra:
        opts.update(extra)
    return opts


def idoc_domain(*, indexed_paths=None, excluded_paths=None, extra=None):
    """Build an idoc domain/default option map."""

    opts = {}
    if indexed_paths is not None:
        opts[":indexed-paths"] = list(indexed_paths)
    if excluded_paths is not None:
        opts[":excluded-paths"] = list(excluded_paths)
    if extra:
        opts.update(extra)
    return opts


def idoc_options(*, domains=None, extra=None):
    """Build idoc-match query options."""

    opts = {}
    if domains is not None:
        opts[":domains"] = list(domains)
    if extra:
        opts.update(extra)
    return opts


def tx_entity(db_id=None, attrs=None, **values):
    """Build an entity-map transaction item."""

    entity = {}
    if db_id is not None:
        entity[":db/id"] = db_id
    if attrs:
        entity.update(attrs)
    for attr, value in values.items():
        entity[_attr_key(attr)] = value
    return entity


def tx_add(entity_id, attr, value):
    """Build a :db/add transaction form."""

    return [":db/add", entity_id, _attr_key(attr), value]


def tx_retract(entity_id, attr, value):
    """Build a :db/retract transaction form."""

    return [":db/retract", entity_id, _attr_key(attr), value]


def tx_retract_entity(entity_id):
    """Build a :db/retractEntity transaction form."""

    return [":db/retractEntity", entity_id]


def tx_ensure(predicate, *args):
    """Build a :db/ensure transaction form."""

    return [":db/ensure", predicate, *args]


def transact(conn: Connection, tx_data, tx_meta=None):
    """Run a Datalevin transaction and block until it commits."""

    return conn.transact(tx_data, tx_meta)


def transact_async(conn: Connection, tx_data, tx_meta=None):
    """Start an async transaction and return a concurrent.futures.Future."""

    return conn.transact_async(tx_data, tx_meta)


def listen_db(conn: Connection, callback, key=None):
    """Subscribe to committed changes to a remote database."""
    return conn.listen_db(callback, key)


def unlisten_db(conn: Connection, key):
    """Stop a remote database subscription."""
    return conn.unlisten_db(key)


def datalog_kv(conn):
    return conn.datalog_kv()


def max_eid(conn: Connection):
    """Return the highest allocated entity id for a connection."""

    return conn.max_eid()


def with_transaction(target, fn, timeout_ms=_MISSING):
    """Run a callback inside a KV or Datalog write transaction."""

    if timeout_ms is _MISSING:
        return target.with_transaction(fn)
    return target.with_transaction(fn, timeout_ms=timeout_ms)



def datom(e, attr, value, tx=_MISSING, added=_MISSING):
    """Create Datom-shaped data for `init_db()` or `fill_db()`."""

    if added is not _MISSING and tx is _MISSING:
        raise TypeError("tx is required when added is provided")
    if added is not _MISSING:
        return (e, attr, value, tx, added)
    if tx is not _MISSING:
        return (e, attr, value, tx)
    return (e, attr, value)


def datom_is(value):
    if isinstance(value, dict):
        return all(k in value or ":" + k in value for k in ("e", "a", "v"))
    return isinstance(value, (tuple, list)) and 3 <= len(value) <= 5


def _field(value, index, key):
    if isinstance(value, dict):
        return value.get(":" + key, value.get(key))
    return value[index] if index < len(value) else None


def datom_e(value):
    return _field(value, 0, "e")


def datom_a(value):
    return _field(value, 1, "a")


def datom_v(value):
    return _field(value, 2, "v")


def datom_tx(value):
    return _field(value, 3, "tx")


def datom_added(value):
    return _field(value, 4, "added")


def _attr_key(attr):
    if isinstance(attr, str) and attr.startswith(":"):
        return attr
    return f":{attr}"


def _keyword_value(value):
    text = str(value)
    return text if text.startswith(":") else f":{text}"



def index_attr(conn, attr):
    return conn.index_attr(attr)


def cardinality(conn, attr):
    return conn.cardinality(attr)


def analyze(conn, attr=None):
    return conn.analyze(attr)


def api_info():
    from . import __version__
    return {"datalevin-version": __version__}



def update_kv(kv, dbi_name, key, fn, k_type=":data", v_type=":data", *args):
    return kv.update(dbi_name, key, fn, k_type, v_type, *args)


def tx_data_to_simulated_report(conn, tx_data):
    return conn.tx_data_to_simulated_report(tx_data)


def abort_transact(conn):
    return conn.abort_transact()

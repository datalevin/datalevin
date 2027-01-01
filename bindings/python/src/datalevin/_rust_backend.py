"""Local and remote Datalevin resources backed by the native extension."""

from __future__ import annotations

import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from uuid import uuid4
from weakref import WeakSet

from ._forms import Keyword
from ._codec import BoundHandle
from . import _services as services
from ._resource import ResourceWrapper
from .errors import DatalevinConfigurationError, DatalevinError

_ASYNC = ThreadPoolExecutor(thread_name_prefix="datalevin")
DEFAULT_PORT = 8898
_LIVE_CLIENTS = WeakSet()


def _kw(value):
    if isinstance(value, (tuple, list)):
        return [_kw(item) for item in value]
    return Keyword(value) if isinstance(value, str) else value


def _window(rows, limit, offset):
    return rows[offset:None if limit is None else offset + limit]


def _range_arg(bounds):
    return [_kw(bounds[0]), *bounds[1:]]


def _option(opts, name):
    if not opts:
        return None
    for key in (f":{name}", name):
        if key in opts:
            return opts[key]
    return None


def selected(opts=None) -> bool:
    """Whether a call with these options runs on the native backend."""

    backend = _option(opts, "backend")
    if backend is None:
        backend = os.environ.get("DATALEVIN_BACKEND")
    if backend is None:
        return True
    name = str(backend).lstrip(":").lower()
    if name in ("native", "rust"):
        return True
    raise DatalevinConfigurationError(f"Unknown Datalevin backend: {backend!r}")


def _native():
    try:
        from . import _rust
    except ImportError as exc:
        raise DatalevinConfigurationError(
            "The native backend is not built into this installation of the "
            "Datalevin binding."
        ) from exc
    return _rust


def _parse_uri(uri):
    if not isinstance(uri, str) or not uri.startswith("dtlv://"):
        raise DatalevinConfigurationError(
            "This native operation requires a remote dtlv:// URI."
        )
    parts = urlsplit(uri)
    host = parts.hostname or "localhost"
    port = parts.port or DEFAULT_PORT
    name = unquote(parts.path.lstrip("/")) or None
    username = unquote(parts.username) if parts.username is not None else None
    password = unquote(parts.password) if parts.password is not None else None
    return f"{host}:{port}", username, password, name


def _without(opts, *names):
    if not opts:
        return None
    dropped = {f":{name}" for name in names} | set(names)
    rest = {key: value for key, value in opts.items() if key not in dropped}
    return rest or None


def _check_transaction_callback(fn, timeout_ms):
    if not callable(fn):
        raise TypeError("transaction callback must be callable.")
    if timeout_ms is not None:
        raise DatalevinConfigurationError(
            "Native transaction callbacks require timeout_ms=None."
        )


def _run_transaction(begin, fn, timeout_ms):
    _check_transaction_callback(fn, timeout_ms)
    with begin() as tx:
        tx._managed = True
        result = fn(tx)
        if tx.active():
            tx._finish(True)
        return result


class _Transaction:
    _managed = False

    def active(self):
        handle = self._handle
        return handle is not None and (self._local or handle.transaction_active())

    def _finish(self, commit):
        handle = self._require_open()
        self._handle = None
        if self._local:
            handle.finish_embedded(commit)
            return ":committed" if commit else ":aborted"
        return handle.finish_transaction(commit)

    def commit(self):
        if self._managed:
            raise DatalevinConfigurationError(
                "with_transaction commits after its callback returns."
            )
        return self._finish(True)

    def abort(self):
        return self._finish(False)

    def close(self):
        if self.active():
            self.abort()

    def __exit__(self, exc_type, exc, tb):
        try:
            self.close()
        except Exception:
            if exc_type is None:
                raise

    def with_transaction(self, fn, timeout_ms=None):
        _check_transaction_callback(fn, timeout_ms)
        return self._call_in_transaction(fn)

    def _call_in_transaction(self, fn):
        self._require_open()
        managed = self._managed
        self._managed = True
        try:
            return fn(self)
        finally:
            self._managed = managed


class Connection(ResourceWrapper):
    """A Datalog connection on the native backend."""

    _local = False

    def __init__(self, conn, db) -> None:
        super().__init__(db, lambda _db: conn.close(), lambda _db: conn.closed(), "connection")
        self._conn = conn
        self._db_listeners = {}
        self._listeners = {}

    def close(self):
        try:
            super().close()
        finally:
            subscriptions = list(self._db_listeners.values())
            self._db_listeners.clear()
            for subscription in subscriptions:
                subscription.stop()

    def listen_db(self, callback, key=None):
        key = uuid4() if key is None else key
        hash(key)
        subscription = self._require_open().listen_db(callback)
        try:
            self._require_open()
            previous = self._db_listeners.get(key)
            self._db_listeners[key] = subscription
        except BaseException:
            subscription.stop()
            raise
        if previous is not None:
            previous.stop()
        return key

    def unlisten_db(self, key):
        subscription = self._db_listeners.pop(key, None)
        if subscription is not None:
            subscription.stop()

    def datalog_kv(self):
        view = KV(self._conn, self._require_open().datalog_kv(), owned=False)
        view._local = self._local
        view._dir = self._dir
        return view

    def with_transaction(self, fn, timeout_ms=None):
        def begin():
            handle = self._require_open()
            if self._local:
                return _DatalogTransaction(handle.begin_embedded(), self)
            return _DatalogTransaction(handle.begin_transaction())

        return _run_transaction(begin, fn, timeout_ms)

    def _query(self, query, inputs, opts=None):
        data = list(inputs)
        sources = []
        for i, value in enumerate(inputs):
            if isinstance(value, Connection):
                sources.append((i, BoundHandle.unwrap(value._require_open())))
                data[i] = None
        return self._require_open().query(query, data, opts, sources)

    def query(self, query, *inputs):
        return self._query(query, inputs)

    def explain(self, query, *inputs, opts=None):
        return self._query(query, inputs, opts or {})

    def tx_data_to_simulated_report(self, tx_data):
        view, report = self._require_open().simulate(tx_data)
        report[":db-after"] = Database(self, view)
        return report

    def pull(self, selector, eid):
        return self._require_open().pull(selector, eid)

    def schema(self):
        return self._require_open().schema()

    def max_eid(self):
        return self.db_info()[":max-eid"]

    def opts(self):
        return self.db_info()[":opts"]

    def register_type(self, name, definition):
        return self._db("register-type", _kw(name), services.options(definition))

    def _db(self, op, *args):
        return self._require_open().embedded(op, args)

    def update_schema(self, schema_update, del_attrs=None, rename_map=None):
        patch = {
            _kw(a): {_kw(k): _kw(v) if isinstance(v, str) and v.startswith(":")
                     else v for k, v in properties.items()}
            for a, properties in (schema_update or {}).items()
        }
        renames = {_kw(k): _kw(v) for k, v in (rename_map or {}).items()}
        return self._db("update-schema", patch, _kw(del_attrs), renames)

    def clear(self):
        self._db("clear")
        self.close()

    def index_attr(self, attr):
        return self._db("index-attr", _kw(attr))

    def cardinality(self, attr):
        return self._db("cardinality", _kw(attr))

    def analyze(self, attr=None):
        return self._db("analyze") if attr is None else self._db("analyze", _kw(attr))

    def datalog_index_cache_limit(self, limit=None):
        if limit is not None:
            self._db("datalog-index-cache-limit", limit)
        return self._db("datalog-index-cache-limit")

    def entid(self, eid):
        result = self.entity_map(eid)
        return result.get(":db/id") if result else None

    def _scan(self, op, index, components, limit, offset):
        parts = list(components)
        attr_index = 1 if str(index).lstrip(":") == "eav" else 0
        if len(parts) > attr_index and parts[attr_index] is not None:
            parts[attr_index] = _kw(parts[attr_index])
        rows = self._db(op, _kw(index), *parts)
        return _window(rows, limit, offset)

    def datoms(self, index, *components, limit=None, offset=0):
        return self._scan("datoms", index, components, limit, offset)

    def seek_datoms(self, index, *components, limit=None, offset=0):
        return self._scan("seek-datoms", index, components, limit, offset)

    def rseek_datoms(self, index, *components, limit=None, offset=0):
        return self._scan("rseek-datoms", index, components, limit, offset)

    def search_datoms(self, entity=None, attr=None, value=None, limit=None, offset=0):
        rows = self._db("search-datoms", entity, _kw(attr), value)
        return _window(rows, limit, offset)

    def count_datoms(self, entity=None, attr=None, value=None):
        return self._db("count-datoms", entity, _kw(attr), value)

    def index_range(self, attr, start, end, limit=None, offset=0):
        return _window(self._db("index-range", _kw(attr), start, end), limit, offset)

    def fulltext_datoms(self, query, opts=None, limit=None, offset=0):
        options = {_kw(k): v for k, v in (opts or {}).items()}
        rows = self._db("fulltext-datoms", query, options)
        return _window(rows, limit, offset)

    def pull_many(self, selector, eids):
        return [self.pull(selector, eid) for eid in eids]

    def entity(self, eid):
        from .entity import Entity

        data = self.entity_map(eid)
        return Entity(self, data, self.schema()) if data is not None else None

    def entity_map(self, eid):
        return self._require_open().entity_map(eid)

    def prepare_query(self, query):
        from .prepared import PreparedRead

        if self._local:
            return PreparedRead(lambda args: self.query(query, *args))
        handle = self._require_open().prepare_query(query)
        return PreparedRead(handle)

    def prepare_pull(self, selector, opts=None):
        from .prepared import PreparedRead

        if self._local:
            if opts:
                raise DatalevinConfigurationError("Unsupported local pull options")
            return PreparedRead(lambda view, eid: view.pull(selector, eid), owner=self)
        handle = self._require_open().prepare_pull(selector, opts)
        return PreparedRead(handle)

    def listen(self, callback, key=None):
        self._require_open()
        key = uuid4() if key is None else key
        self._listeners[key] = callback
        return key

    def unlisten(self, key):
        self._listeners.pop(key, None)

    def transact(self, tx_data, tx_meta=None):
        report = self._require_open().transact(tx_data)
        report[":tx-meta"] = tx_meta
        for callback in list(self._listeners.values()):
            callback(report)
        return report

    def transact_async(self, tx_data, tx_meta=None):
        return _ASYNC.submit(self.transact, tx_data, tx_meta)

    def transact_ack(self, tx_data, tx_meta=None):
        if self._listeners:
            self.transact(tx_data, tx_meta)
            return ":transacted"
        return self._require_open().transact_ack(tx_data)

    def db_info(self):
        return self._require_open().info()

    def fill_db(self, datoms):
        return fill_db(self, datoms)


class Database(Connection):
    """Read-only simulated view, valid until its connection closes."""

    def __init__(self, owner, view):
        ResourceWrapper.__init__(self, view, lambda _: None,
                                 lambda _: owner is not None and owner.closed(),
                                 "database")
        self._local = True
        self._owner = owner
        self._listeners = {}
        self._db_listeners = {}


class _DatalogTransaction(_Transaction, Connection):
    def __init__(self, handle, owner=None):
        self._local = owner is not None
        self._owner = owner
        ResourceWrapper.__init__(
            self, handle, lambda _: self.abort(),
            lambda _: not self.active(), "Datalog transaction",
        )
        self._db_listeners = {}
        self._listeners = {}

    def datalog_kv(self):
        if self._local:
            view = KV(self._owner._conn, self._require_open().datalog_kv(), owned=False)
            view._local = view._transaction_view = True
            view._dir = self._owner._dir
            return view
        return KV(None, self._require_open().datalog_kv(), owned=False)

    def abort_transact(self):
        self.abort()


class KV(ResourceWrapper):
    """A key-value store on the native backend."""

    _local = False

    def __init__(self, conn, store, *, owned=True):
        def close(handle):
            if owned:
                try:
                    handle.close()
                finally:
                    conn.close()

        def closed(handle):
            if conn is None:
                return not handle.transaction_active()
            return conn.closed()

        super().__init__(store, close, closed, "KV store")
        self._transaction_view = conn is None

    def dir(self):
        return self._dir

    def begin_transaction(self):
        handle = self._require_open()
        if self._local:
            return _KVTransaction(handle.begin_embedded(), self)
        return _KVTransaction(handle.begin_transaction())

    def transaction(self):
        return self.begin_transaction()

    def with_transaction(self, fn, timeout_ms=None):
        if self._transaction_view:
            _check_transaction_callback(fn, timeout_ms)
            self._require_open()
            return fn(self)
        return _run_transaction(self.begin_transaction, fn, timeout_ms)

    def update(self, dbi_name, key, fn, k_type=":data", v_type=":data", *args):
        if not callable(fn):
            raise DatalevinConfigurationError("Native updates require a callable.")

        def apply(tx):
            old = tx.get_value(dbi_name, key, k_type, v_type, True)
            try:
                value = fn(old, *args)
            except Exception as exc:
                raise DatalevinError(str(exc), cause=exc) from exc
            if value is None:
                raise DatalevinConfigurationError("A KV update must return a value.")
            return tx.transact([[":put", key, value]], dbi_name, k_type, v_type)

        return self.with_transaction(apply)

    def open_dbi(self, name, opts=None):
        self._require_open().open_dbi(name, opts)

    def open_list_dbi(self, name, opts=None):
        options = dict(opts or {})
        flags = _option(options, "flags")
        options = _without(options, "flags") or {}
        flags = flags if flags is not None else [":create", ":counted"]
        options[":flags"] = {*flags, Keyword("dupsort")}
        self.open_dbi(name, options)

    def list_dbis(self):
        return self._require_open().list_dbis()

    def entries(self, dbi_name):
        return self._require_open().entries(dbi_name)

    def transact(self, txs, dbi_name=None, k_type=None, v_type=None):
        if dbi_name is None and (k_type is not None or v_type is not None):
            raise ValueError(
                "k_type and v_type require dbi_name for KV transact()."
            )
        if v_type is not None and k_type is None:
            raise ValueError("v_type requires k_type for KV transact().")
        return self._require_open().transact(txs, dbi_name, k_type, v_type)

    def get_value(
        self, dbi_name, key, k_type=None, v_type=None, ignore_key=False,
    ):
        if (k_type is None) != (v_type is None):
            raise ValueError(
                "k_type and v_type must be provided together for "
                "KV get_value()."
            )
        return self._require_open().get_value(
            dbi_name, key, k_type, v_type, k_type is None or bool(ignore_key),
        )

    def register_type(self, name, definition):
        return self._kv("register-type", _kw(name), services.options(definition))

    new_search_engine = services.new_search_engine
    new_vector_index = services.new_vector_index
    search_index_writer = services.search_index_writer

    def _kv(self, op, *args):
        return self._require_open().embedded(op, args)

    def get_range(self, name, key_range, k_type=None, v_type=None,
                  limit=None, offset=0, ignore_key=False):
        if (k_type is None) != (v_type is None):
            raise ValueError("Provide both key and value types")
        k_type, v_type = k_type or ":data", v_type or ":data"
        rows = self._kv("get-range", name, _range_arg(key_range),
                        _kw(k_type), _kw(v_type), ignore_key)
        return _window(rows, limit, offset)

    def get_first(self, name, key_range, k_type=":data", v_type=":data", ignore_key=False):
        return self._kv("get-first", name, _range_arg(key_range),
                        _kw(k_type), _kw(v_type), ignore_key)

    def get_first_n(self, name, n, key_range, k_type=":data", v_type=":data", ignore_key=False):
        return self._kv("get-first-n", name, n, _range_arg(key_range),
                        _kw(k_type), _kw(v_type), ignore_key)

    def visit(self, name, fn, *args):
        for key, value in self.get_range(name, *args):
            fn(key, value)

    def list_range(self, name, k_range, k_type, v_range, v_type, limit=None, offset=0):
        if k_type is None or v_type is None:
            raise ValueError("List ranges require both key and value types")
        rows = self._kv("list-range", name, _range_arg(k_range), _kw(k_type),
                        _range_arg(v_range), _kw(v_type))
        return _window(rows, limit, offset)

    def list_range_count(self, name, k_range, k_type, *args):
        if k_type is None:
            raise ValueError("A list range requires a key type")
        return self._kv("list-range-count", name, _range_arg(k_range), _kw(k_type), *args)

    def visit_list_range(self, name, fn, *args):
        for row in self.list_range(name, *args):
            fn(*row)

    def list_range_filter(self, name, fn, *args, limit=None, offset=0):
        rows = [row for row in self.list_range(name, *args) if fn(*row)]
        return _window(rows, limit, offset)

    def list_range_filter_count(self, name, fn, *args):
        return len(self.list_range_filter(name, fn, *args))

    def list_range_keep(self, name, fn, *args):
        return [v for row in self.list_range(name, *args) if (v := fn(*row)) is not None]

    def list_range_some(self, name, fn, *args):
        return next((v for row in self.list_range(name, *args) if (v := fn(*row))), None)

    def visit_key_range(self, name, fn, *args):
        for key in self.key_range(name, *args):
            fn(key)

    def visit_list(self, name, fn, *args):
        for value in self.get_list(name, *args):
            fn(value)

    def list_range_first(self, name, kr, kt, vr, vt):
        return self._kv("list-range-first", name, _range_arg(kr), _kw(kt),
                        _range_arg(vr), _kw(vt))

    def list_range_first_n(self, name, n, kr, kt, vr, vt):
        return self._kv("list-range-first-n", name, n, _range_arg(kr), _kw(kt),
                        _range_arg(vr), _kw(vt))

    key_range_list_count = list_range_count

    def key_range(self, name, key_range, k_type=":data", limit=None, offset=0):
        rows = self._kv("key-range", name, _range_arg(key_range), _kw(k_type))
        return _window(rows, limit, offset)

    def key_range_count(self, name, key_range, k_type=":data"):
        return self._kv("key-range-count", name, _range_arg(key_range), _kw(k_type))

    def range_count(self, name, key_range, k_type=":data"):
        return self._kv("range-count", name, _range_arg(key_range), _kw(k_type))

    def sync(self):
        self._kv("sync")

    def get_env_flags(self):
        return self._kv("get-env-flags")

    def set_env_flags(self, flags, enabled):
        self._kv("set-env-flags", {_kw(flag) for flag in flags}, enabled)

    def copy(self, dest, compact=False):
        self._kv("copy", os.fspath(dest), compact)

    def tx_log_watermarks(self):
        return self._kv("txlog-watermarks")

    def open_tx_log(self, from_lsn, upto_lsn=None, limit=None, offset=0):
        args = [] if upto_lsn is None else [upto_lsn]
        return _window(self._kv("open-tx-log", from_lsn, *args), limit, offset)

    def list_snapshots(self):
        return self._kv("list-snapshots")

    def create_snapshot(self):
        return self._kv("create-snapshot")

    def gc_tx_log_segments(self, *args):
        return self._kv("gc-txlog-segments", *args)

    def stat(self, name):
        return self._kv("stat", name)

    def clear_dbi(self, name):
        self._kv("clear-dbi", name)

    def drop_dbi(self, name):
        self._kv("drop-dbi", name)

    def put_list_items(self, name, key, values, k_type=":data", v_type=":data"):
        if k_type is None or v_type is None:
            raise ValueError("Provide both key and value types")
        return self._kv("put-list-items", name, key, values, _kw(k_type), _kw(v_type))

    def del_list_items(self, name, key, k_type=":data", values=None, v_type=":data"):
        if values is None:
            return self._kv("del-list-items", name, key, _kw(k_type))
        return self._kv("del-list-items", name, key, values, _kw(k_type), _kw(v_type))

    def get_list(self, name, key, k_type=":data", v_type=":data", limit=None, offset=0):
        rows = self._kv("get-list", name, key, _kw(k_type), _kw(v_type))
        return _window(rows or [], limit, offset)

    def list_count(self, name, key, k_type=":data"):
        return self._kv("list-count", name, key, _kw(k_type))

    def in_list(self, name, key, value, k_type=":data", v_type=":data"):
        return self._kv("in-list?", name, key, value, _kw(k_type), _kw(v_type))

    def get_rank(self, name, key, k_type=":data"):
        return self._kv("get-rank", name, key, _kw(k_type))

    def get_by_rank(self, name, rank, k_type=None, v_type=None, ignore_key=True):
        if k_type is None or v_type is None:
            raise ValueError("Rank lookup requires both key and value types")
        return self._kv("get-by-rank", name, rank, _kw(k_type), _kw(v_type), ignore_key)

    def get_entry_by_rank(self, name, rank, k_type=None, v_type=None):
        return self.get_by_rank(name, rank, k_type, v_type, False)

    def sample_kv(self, name, count, k_type=":data", v_type=":data", ignore_key=False):
        return self._kv("sample-kv", name, count, _kw(k_type), _kw(v_type), ignore_key)

    def prepare_get_value(
        self, dbi_name, k_type=None, v_type=None, ignore_key=True,
    ):
        from .prepared import PreparedRead

        if self._local:
            return PreparedRead(lambda view, key: view.get_value(
                dbi_name, key, k_type or ":data", v_type or ":data", ignore_key,
            ), owner=self)
        handle = self._require_open().prepare_get_value(
            dbi_name, k_type, v_type, ignore_key,
        )
        return PreparedRead(handle)


class _KVTransaction(_Transaction, KV):
    def __init__(self, handle, owner=None):
        self._local = owner is not None
        self._owner = owner
        ResourceWrapper.__init__(
            self, handle, lambda _: self.abort(),
            lambda _: not self.active(), "KV transaction",
        )


class Client(ResourceWrapper):
    """A remote admin client on the native backend."""

    _kind = "Client"

    def __init__(self, conn) -> None:
        super().__init__(conn, lambda c: c.close(), lambda c: c.closed(), "client")
        self._client_id = None
        self._remotely_disconnected = False
        _LIVE_CLIENTS.add(self)

    def _call(self, op, *args):
        return self._require_open().request(op, list(args))

    def disconnect(self) -> None:
        self.close()

    def disconnected(self) -> bool:
        return self._remotely_disconnected or self.closed()

    def client_id(self):
        if self._client_id is None:
            self._client_id = self._require_open().client_id()
        return self._client_id

    def open_database(self, name, db_type, schema=None, opts=None, info=False):
        if str(db_type).lstrip(":") != "datalog":
            raise DatalevinConfigurationError(
                f"Client.open_database for {db_type!r} databases is not available "
                "on the native backend yet."
            )
        db = self._require_open().open_database(name, schema, opts)
        return db.info() if info else None

    def close_database(self, name) -> None:
        self._call("close-database", name)

    def create_database(self, name, db_type) -> None:
        self._call("create-database", name, _native().database_type(db_type))

    def drop_database(self, name) -> None:
        self._call("drop-database", name)

    def list_databases(self):
        return self._call("list-databases")

    def list_databases_in_use(self):
        return self._call("list-databases-in-use")

    def replica_status(self, db_name):
        return self._call("replica-status", db_name)

    def create_user(self, username, password) -> None:
        self._call("create-user", username, password)

    def drop_user(self, username) -> None:
        self._call("drop-user", username)

    def reset_password(self, username, password) -> None:
        self._call("reset-password", username, password)

    def list_users(self):
        return self._call("list-users")

    def create_role(self, role) -> None:
        self._call("create-role", Keyword(role))

    def drop_role(self, role) -> None:
        self._call("drop-role", Keyword(role))

    def list_roles(self):
        return self._call("list-roles")

    def assign_role(self, role, username) -> None:
        self._call("assign-role", Keyword(role), username)

    def withdraw_role(self, role, username) -> None:
        self._call("withdraw-role", Keyword(role), username)

    def list_user_roles(self, username):
        return self._call("list-user-roles", username)

    def grant_permission(self, role, act, obj, tgt=None) -> None:
        self._call("grant-permission", *self._permission(role, act, obj, tgt))

    def revoke_permission(self, role, act, obj, tgt=None) -> None:
        self._call("revoke-permission", *self._permission(role, act, obj, tgt))

    @staticmethod
    def _permission(role, act, obj, tgt):
        target = None if tgt is None else _native().permission_target(obj, tgt)
        return Keyword(role), Keyword(act), Keyword(obj), target

    def list_role_permissions(self, role):
        return self._call("list-role-permissions", Keyword(role))

    def list_user_permissions(self, username):
        return self._call("list-user-permissions", username)

    def query_system(self, query, *args):
        return self._require_open().query_system(query, list(args))

    def show_clients(self):
        return self._call("show-clients")

    def disconnect_client(self, client_id) -> None:
        self._call("disconnect-client", client_id)
        target = str(client_id)
        for client in list(_LIVE_CLIENTS):
            if client._handle is not None and str(client.client_id()) == target:
                client._remotely_disconnected = True
                client._handle = None


def _open(uri, opts):
    selected(opts)
    client_opts = _option(opts, "client-opts")
    if isinstance(uri, os.PathLike):
        uri = os.fspath(uri)
    if isinstance(uri, str) and uri.startswith("dtlv://"):
        addr, username, password, name = _parse_uri(uri)
        if name is None:
            raise DatalevinConfigurationError("The URI names no database.")
        return _native().RemoteConnection.connect(
            addr, username, password, client_opts,
        ), name, False
    if not isinstance(uri, str) or not uri or "://" in uri:
        raise DatalevinConfigurationError("Expected a directory or dtlv:// URI.")
    if client_opts is not None:
        raise DatalevinConfigurationError("client-opts require a server.")
    return _native().RemoteConnection.open_embedded(uri, _library()), ".", True


def _library():
    suffix = {"darwin": "dylib", "win32": "dll"}.get(sys.platform, "so")
    image = Path(__file__).resolve().with_name(f"libdatalevin.{suffix}")
    return str(image) if image.is_file() else None


def _open_options(opts, local):
    opts = _without(opts, "client-opts", "backend")
    runtime = _option(opts, "runtime-opts")
    registry = _option(runtime, "udf-registry")
    if registry is None:
        return opts, None
    if not local:
        return _without(opts, "runtime-opts"), registry
    runtime = dict(_without(runtime, "udf-registry") or {})
    runtime[":udf-registry"] = registry._handle.id()
    opts = dict(_without(opts, "runtime-opts") or {})
    opts[":runtime-opts"] = runtime
    return opts, registry


def connect(dir=None, schema=None, opts=None, *, shared=False):
    """Open a Datalog directory or a remote database."""
    if shared:
        raise DatalevinConfigurationError("Shared connections are unsupported.")
    return _database(dir, schema, opts, None)


def init_db(datoms, dir=None, schema=None, opts=None):
    """Initialize a store from trusted datoms in one transaction."""
    return _database(dir, schema, opts, _datom_list(datoms))


def _database(directory, schema, opts, datoms):
    temp = TemporaryDirectory(prefix="datalevin-") if directory is None else None
    conn, name, local = _open(temp.name if temp else directory, opts)
    try:
        options, registry = _open_options(opts, local)
        if registry and datoms is not None:
            datoms = registry._codecs.outgoing(datoms)
        db = conn.open_database(name, schema, options, datoms)
        result = Connection(conn, BoundHandle(db, registry) if registry else db)
        result._registry = registry
        result._local = local
        result._dir = temp.name if temp else os.fspath(directory)
        result._temp = temp
        return result
    except BaseException:
        conn.close()
        raise


def open_kv(dir, opts=None):
    """Open a local or remote key-value store."""
    conn, name, local = _open(dir, opts)
    try:
        options, registry = _open_options(opts, local)
        store = conn.open_kv(name, options)
        result = KV(conn, BoundHandle(store, registry) if registry else store)
        result._registry = registry
        result._local = local
        result._dir = os.fspath(dir)
        return result
    except BaseException:
        conn.close()
        raise


def fill_db(conn, datoms):
    """Load datoms into a native connection's database."""

    conn._require_open().load_datoms(_datom_list(datoms))
    return conn


def _datom_list(datoms):
    # Each datom is an (e, a, v[, tx[, added]]) collection or an
    # :e/:a/:v mapping; generators are read once.
    return datoms if isinstance(datoms, (list, tuple)) else list(datoms)


def new_client(uri, opts=None):
    """Open a remote admin client on the native backend."""

    selected(opts)
    addr, username, password, _ = _parse_uri(uri)
    conn = _native().RemoteConnection.connect(
        addr, username, password, _without(opts, "backend")
    )
    return Client(conn)

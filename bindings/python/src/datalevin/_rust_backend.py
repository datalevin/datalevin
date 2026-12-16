"""The native backend: remote databases through the Rust core, with no JVM.

It is opt-in while it lacks the JVM backend's full surface. Select it
with ``DATALEVIN_BACKEND=native`` in the environment, or with
``":backend": ":native"`` in the options of ``connect``, ``open_kv`` or
``new_client``. It serves ``dtlv://`` URIs. Embedded databases use the JVM
backend.

Methods the native backend does not have yet raise
``DatalevinConfigurationError`` naming the method, rather than falling
back to the JVM.
"""

from __future__ import annotations

import os
from urllib.parse import unquote, urlsplit
from uuid import uuid4
from weakref import WeakSet

from ._forms import Keyword
from ._resource import ResourceWrapper
from .errors import DatalevinConfigurationError

DEFAULT_PORT = 8898
_LIVE_CLIENTS = WeakSet()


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
        return False
    name = str(backend).lstrip(":").lower()
    if name in ("native", "rust"):
        return True
    if name in ("jvm", "java", ""):
        return False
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
            "The native backend opens only remote databases (dtlv:// URIs) "
            "until embedded mode arrives; use the JVM backend for "
            f"{uri!r}."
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


def _unsupported(kind, name):
    def method(self, *args, **kwargs):
        raise DatalevinConfigurationError(
            f"{kind}.{name} is not available on the native backend yet."
        )

    method.__name__ = name
    return method


class _Unsupported:
    """Name the method a caller reached for that the backend lacks."""

    _kind = "object"
    _jvm_class = None

    def __getattr__(self, name):
        jvm_class = type(self)._jvm_class
        if not name.startswith("_") and jvm_class is not None and hasattr(jvm_class, name):
            return _unsupported(self._kind, name).__get__(self)
        raise AttributeError(name)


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
        return handle is not None and handle.transaction_active()

    def _finish(self, commit):
        handle = self._require_open()
        self._handle = None
        handle.finish_transaction(commit)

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


class Connection(_Unsupported, ResourceWrapper):
    """A remote Datalog connection on the native backend."""

    _kind = "Connection"

    def __init__(self, conn, db) -> None:
        super().__init__(db, lambda _db: conn.close(), lambda _db: conn.closed(), "connection")
        self._conn = conn
        self._db_listeners = {}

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
        return KV(self._conn, self._require_open().datalog_kv(), owned=False)

    def with_transaction(self, fn, timeout_ms=None):
        def begin():
            return _DatalogTransaction(self._require_open().begin_transaction())

        return _run_transaction(begin, fn, timeout_ms)

    def query(self, query, *inputs):
        return self._require_open().query(query, list(inputs))

    def pull(self, selector, eid):
        return self._require_open().pull(selector, eid)

    def prepare_query(self, query):
        from .prepared import PreparedRead

        handle = self._require_open().prepare_query(query)
        return PreparedRead(handle, native=True)

    def prepare_pull(self, selector, opts=None):
        from .prepared import PreparedRead

        handle = self._require_open().prepare_pull(selector, opts)
        return PreparedRead(handle, native=True)

    def transact(self, tx_data, tx_meta=None):
        if tx_meta is not None:
            raise DatalevinConfigurationError(
                "Connection.transact with tx_meta is not available on the native backend yet."
            )
        return self._require_open().transact(tx_data)

    def transact_ack(self, tx_data, tx_meta=None):
        """Commit a remote transaction with an acknowledgement-only reply."""
        return self._require_open().transact_ack(tx_data)

    def db_info(self):
        return self._require_open().info()

    def fill_db(self, datoms):
        return fill_db(self, datoms)


class _DatalogTransaction(_Transaction, Connection):
    def __init__(self, handle):
        ResourceWrapper.__init__(
            self, handle, lambda tx: tx.finish_transaction(False),
            lambda tx: not tx.transaction_active(), "Datalog transaction",
        )
        self._db_listeners = {}

    def datalog_kv(self):
        return KV(None, self._require_open().datalog_kv(), owned=False)

    def abort_transact(self):
        self.abort()


class KV(_Unsupported, ResourceWrapper):
    """A remote key-value store on the native backend."""

    _kind = "KV"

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

    def begin_transaction(self):
        return _KVTransaction(self._require_open().begin_transaction())

    def transaction(self):
        return self.begin_transaction()

    def with_transaction(self, fn, timeout_ms=None):
        if self._transaction_view:
            _check_transaction_callback(fn, timeout_ms)
            self._require_open()
            return fn(self)
        return _run_transaction(self.begin_transaction, fn, timeout_ms)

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

    def prepare_get_value(
        self, dbi_name, k_type=None, v_type=None, ignore_key=True,
    ):
        from .prepared import PreparedRead

        handle = self._require_open().prepare_get_value(
            dbi_name, k_type, v_type, ignore_key,
        )
        return PreparedRead(handle, native=True)


class _KVTransaction(_Transaction, KV):
    def __init__(self, handle):
        ResourceWrapper.__init__(
            self, handle, lambda tx: tx.finish_transaction(False),
            lambda tx: not tx.transaction_active(), "KV transaction",
        )


class Client(_Unsupported, ResourceWrapper):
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


def _jvm_classes():
    # Resolved lazily: the JVM classes import JPype.
    from . import client, connection, kv

    Connection._jvm_class = connection.Connection
    Client._jvm_class = client.Client
    KV._jvm_class = kv.KV


def connect(uri, schema=None, opts=None):
    """Open a remote Datalog database on the native backend."""

    _jvm_classes()
    addr, username, password, name = _parse_uri(uri)
    if name is None:
        raise DatalevinConfigurationError(f"The URI names no database: {uri!r}")
    client_opts = _option(opts, "client-opts")
    conn = _native().RemoteConnection.connect(
        addr, username, password, client_opts,
    )
    try:
        db = conn.open_database(name, schema, _without(opts, "client-opts", "backend"))
    except BaseException:
        conn.close()
        raise
    return Connection(conn, db)


def init_db(datoms, uri, schema=None, opts=None):
    """Open a remote Datalog database and load datoms into it, all
    committed together, on the native backend."""

    conn = connect(uri, schema, opts)
    try:
        conn._require_open().load_datoms(_datom_list(datoms), True)
    except BaseException:
        conn.close()
        raise
    return conn


def open_kv(uri, opts=None):
    """Open a remote key-value store on the native backend."""
    _jvm_classes()
    addr, username, password, name = _parse_uri(uri)
    if name is None:
        raise DatalevinConfigurationError(f"The URI names no database: {uri!r}")
    client_opts = _option(opts, "client-opts")
    conn = _native().RemoteConnection.connect(addr, username, password, client_opts)
    try:
        store = conn.open_kv(name, _without(opts, "client-opts", "backend"))
    except BaseException:
        conn.close()
        raise
    return KV(conn, store)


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

    _jvm_classes()
    addr, username, password, _ = _parse_uri(uri)
    conn = _native().RemoteConnection.connect(
        addr, username, password, _without(opts, "backend")
    )
    return Client(conn)

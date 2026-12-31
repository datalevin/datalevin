"""Reusable native reads."""

from .errors import DatalevinConfigurationError


class PreparedRead:
    def __init__(self, handle, *, owner=None):
        self._owner = owner
        self._handle = handle

    def raw_handle(self):
        return self._handle

    def execute(self, *args):
        if self._owner is not None and len(args) in (1, 2):
            view = self._owner if len(args) == 1 else args[0]
            return self._handle(view, args[-1])
        if len(args) != 1:
            raise DatalevinConfigurationError(
                "Prepared reads take one input and reject an explicit view."
            )
        if callable(self._handle):
            return self._handle(args[0])
        return self._handle.execute(args[0])

    __call__ = execute


def prepare_pull(database, selector, opts=None):
    return database.prepare_pull(selector, opts)


def prepare_query(database, query):
    return database.prepare_query(query)


def prepare_get_value(kv, dbi_name, k_type=None, v_type=None, ignore_key=True):
    return kv.prepare_get_value(dbi_name, k_type, v_type, ignore_key)


def execute_prepared(prepared, *args):
    """Execute with input, or with an explicit local view followed by input."""
    return prepared.execute(*args)


def transact_ack(conn, tx_data, tx_meta=None):
    """Transact synchronously and return :transacted; listeners retain reports."""
    return conn.transact_ack(tx_data, tx_meta)

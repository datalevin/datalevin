"""Descriptor construction for stored functions."""

from ._udf_value import UdfDescriptor, descriptor_data


def udf_descriptor(udf_id=None, *, kind=":query-fn", lang=":java", version=None):
    """Create the legacy colon-string descriptor dictionary.

    Use :class:`UdfDescriptor` when composing with the typed ``q`` and ``tx``
    APIs.  This function retains its existing dictionary shape for callers of
    the EDN/list compatibility API.
    """

    return descriptor_data(udf_id, kind=kind, lang=lang, version=version)


class UdfRegistry:
    """Bindings are scoped to local stores opened with this registry."""

    def __init__(self):
        from ._services import service
        from ._codec import Codecs
        self._codecs = Codecs()
        self._native_types = self._codecs.types
        self._functions = self._codecs.functions
        self._handle = service("registry", callback=self._codecs.invoke)

    def bind_native_type(self, name, cls, definition):
        self._codecs.bind(name, cls, definition)
        return self

    def register(self, descriptor, fn=None):
        if fn is None:
            def install(callback):
                self.register(descriptor, callback)
                return callback
            return install
        if not callable(fn):
            raise TypeError("Expected a callable")
        desc = UdfDescriptor.from_value(descriptor)
        self._handle.call("register", [desc])
        self._functions[desc] = fn
        return self

    def unregister(self, descriptor):
        desc = UdfDescriptor.from_value(descriptor)
        self._handle.call("unregister", [desc])
        self._functions.pop(desc, None)
        return self

    def registered(self, descriptor):
        return UdfDescriptor.from_value(descriptor) in self._functions

    def close(self):
        self._handle.close()
        self._functions.clear()

    def _decorator(kind):
        def register(self, name, fn=None, **opts):
            desc = UdfDescriptor.of(kind, name, **opts)

            def install(callback):
                self.register(desc, callback)
                return callback

            return install if fn is None else install(fn)
        return register

    query_udf = _decorator("query-fn")
    predicate_udf = _decorator("predicate")
    tx_udf = _decorator("tx-fn")
    analyzer_udf = _decorator("analyzer")
    query_analyzer_udf = _decorator("query-analyzer")
    order_udf = _decorator("order-fn")
    serializer_udf = _decorator("serializer")
    deserializer_udf = _decorator("deserializer")


def create_udf_registry():
    return UdfRegistry()

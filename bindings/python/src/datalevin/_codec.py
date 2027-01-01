"""Keep host type bindings local to the registry that opened a store."""
from collections.abc import Mapping
from uuid import uuid4

from ._forms import EdnList, Form
from ._udf_value import UdfDescriptor
from .errors import DatalevinError


class Binding:
    def __init__(self, name, cls, definition, functions):
        self.name = name
        self.cls = cls
        self.functions = functions
        self.id = str(uuid4())
        payload = definition.get("payload", definition.get(":payload", {}))
        self.serialize = UdfDescriptor.from_value(
            payload.get("serialize", payload.get(":serialize")))
        self.deserialize = UdfDescriptor.from_value(
            payload.get("deserialize", payload.get(":deserialize")))

    def _call(self, desc, value):
        if desc not in self.functions:
            raise DatalevinError(f"Missing UDF binding for {desc}")
        return self.functions[desc](value)

    def dump(self, value):
        payload = self._call(self.serialize, value)
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("Custom serializer must return a byte array")
        return bytes(payload)

    def load(self, payload):
        value = self._call(self.deserialize, payload)
        if type(value) is not self.cls:
            raise TypeError(f"Deserializer must return {self.cls.__name__}")
        return value

    def wrap(self, value):
        return Snapshot(self, self.dump(value))


class Snapshot:
    def __init__(self, binding, payload):
        self._binding = binding
        self._payload = payload

    def payload(self):
        return bytearray(self._payload)

    def codecId(self):
        return self._binding.id

    def hashCode(self):
        return 0

    def equals(self, other):
        return (self._binding.name == other._binding.name and
                self._binding.load(self._payload) == other._binding.load(other._payload))


class Codecs:
    def __init__(self):
        self.types = {}
        self.names = {}
        self.functions = {}

    def bind(self, name, cls, definition):
        name = ":" + name.lstrip(":")
        binding = Binding(name, cls, definition, self.functions)
        if cls in self.types:
            old = self.types[cls]
            if (old.name, old.serialize, old.deserialize) != (
                    name, binding.serialize, binding.deserialize):
                raise ValueError("Class has a different native type binding")
            return
        if name in self.names:
            raise ValueError("Name bound to a different native type")
        self.names[name] = self.types[cls] = binding

    def incoming(self, value):
        from ._rust import Snapshot
        if isinstance(value, Snapshot):
            if value.name not in self.names:
                raise DatalevinError(f"Missing native type binding for {value.name}")
            return self.names[value.name].load(value.payload)
        if isinstance(value, list):
            return [self.incoming(v) for v in value]
        if isinstance(value, dict):
            return {self.incoming(k): self.incoming(v) for k, v in value.items()}
        return value

    def outgoing(self, value):
        from ._rust import Snapshot
        binding = self.types.get(type(value))
        if binding:
            return Snapshot(binding.name, binding.dump(value))
        if isinstance(value, EdnList):
            return EdnList(*self.outgoing(value.items))
        if isinstance(value, Form):
            return self.outgoing(value.to_form())
        if isinstance(value, Mapping):
            return {self.outgoing(k): self.outgoing(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self.outgoing(v) for v in value]
        if isinstance(value, (set, frozenset)):
            return {self.outgoing(v) for v in value}
        if isinstance(value, BoundHandle):
            return value.handle
        return value

    def invoke(self, request):
        from ._rust import Snapshot
        descriptor, args, *tokens = request
        if tokens:
            from ._rust import Service
            from ._rust_backend import Database
            view = Service.callback_view(tokens[0])
            db = Database(None, BoundHandle(view, codecs=self))
            try:
                fn = self.functions[UdfDescriptor.from_value(descriptor)]
                return self.outgoing(fn(db, *self.incoming(args)))
            finally:
                db.close()
        if descriptor == ":equal":
            left, right = args
            return (left.name == right.name and
                    self.incoming(left) == self.incoming(right))
        desc = UdfDescriptor.from_value(descriptor)
        fn = self.functions[desc]
        if desc.kind == ":serializer" and isinstance(args[0], Snapshot):
            if self.names[args[0].name].serialize == desc:
                return args[0].payload
        value = fn(*self.incoming(args))
        if desc.kind == ":deserializer":
            binding = self.types.get(type(value))
            if binding and binding.deserialize == desc:
                return Snapshot(binding.name, args[0])
            for binding in self.names.values():
                if binding.deserialize == desc:
                    raise TypeError(f"Deserializer must return {binding.cls.__name__}")
        return self.outgoing(value)


class BoundHandle:
    """Apply a single registry to a native handle and all derived views."""

    def __init__(self, handle, registry=None, *, codecs=None):
        self.handle = handle
        self.registry = registry
        self.codecs = registry._codecs if registry is not None else codecs

    @staticmethod
    def unwrap(handle):
        return handle.handle if isinstance(handle, BoundHandle) else handle

    def __getattr__(self, name):
        fn = getattr(self.handle, name)
        codec = self.codecs

        def call(*args):
            if codec.types:
                if name == "query":
                    # Source positions contain native handle tuples.
                    args = (args[0], *codec.outgoing(args[1:3]), *args[3:])
                else:
                    args = codec.outgoing(args)
            result = fn(*args)
            if name in ("begin_embedded", "begin_transaction", "datalog_kv"):
                return BoundHandle(result, self.registry, codecs=codec)
            if name == "simulate":
                view, report = result
                return (BoundHandle(view, self.registry, codecs=codec),
                        codec.incoming(report))
            return codec.incoming(result) if codec.types else result
        return call

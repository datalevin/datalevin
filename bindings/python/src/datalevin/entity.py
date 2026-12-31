"""An entity materialized by the native engine."""

from collections.abc import Mapping


class Entity(Mapping):
    def __init__(self, owner, data, schema):
        self._owner = owner
        self._schema = schema
        self._data = data

    @property
    def id(self):
        return self._data[":db/id"]

    def touch(self):
        return self._data.copy()

    def __getitem__(self, attr):
        value = self._data[attr]
        descriptor = self._schema.get(attr, {})
        many = descriptor.get(":db/cardinality") == ":db.cardinality/many"
        if descriptor.get(":db/valueType") == ":db.type/ref":
            def resolve(ref):
                return self._owner.entity(ref[":db/id"] if isinstance(ref, dict) else ref)
            return {resolve(ref) for ref in value} if many else resolve(value)
        if not many:
            return value
        try:
            return set(value)
        except TypeError:
            # Maps and host classes can be unhashable.
            return list(value)

    def __hash__(self):
        return hash((self._owner, self.id))

    def __eq__(self, other):
        return isinstance(other, Entity) and self._owner is other._owner and self.id == other.id

    def __iter__(self):
        return iter(self._data)

    def __len__(self):
        return len(self._data)

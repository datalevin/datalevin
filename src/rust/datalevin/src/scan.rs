//! Client-side index access: the JVM's `datalevin.db` index reads over
//! a remote store. The client resolves components to datom bounds
//! against the store's schema, and the server runs the slice.

use crate::{
    Database, Datom, Error, ErrorKind, Keyword, Result, Transaction, Value, client_request,
    datom_vec, to_nippy,
};
use datalevin_client::Client;
use datalevin_codec::bits::{self, IndexInput, TupleElement};
use datalevin_codec::nippy::Value as NippyValue;
use datalevin_codec::value::SchemaType;

/// A datom index. Components are given in index order: entity,
/// attribute, value for `Eav`; attribute, value, entity for `Ave`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Index {
    Eav,
    Ave,
}

impl Index {
    fn keyword(self) -> NippyValue {
        NippyValue::Keyword(Keyword::from(match self {
            Index::Eav => "eav",
            Index::Ave => "ave",
        }))
    }
}

/// Which end of the index an absent component stands for.
#[derive(Clone, Copy)]
enum Bound {
    Low,
    High,
}

impl Bound {
    fn entity(self) -> i64 {
        match self {
            Bound::Low => 0,
            Bound::High => i64::MAX,
        }
    }

    fn value(self) -> Value {
        Value::Keyword(Keyword::from(match self {
            Bound::Low => "db.value/sysMin",
            Bound::High => "db.value/sysMax",
        }))
    }
}

/// Index components by role; `Value::Nil` is an absent one.
struct Components {
    entity: Value,
    attribute: Value,
    value: Value,
}

impl Components {
    fn new(index: Index, components: &[Value]) -> Result<Self> {
        if components.len() > 3 {
            let message = "An index scan takes at most 3 components";
            return Err(Error::new(ErrorKind::Protocol(message.into()), message));
        }
        let get = |i: usize| components.get(i).cloned().unwrap_or(Value::Nil);
        Ok(match index {
            Index::Eav => Self {
                entity: get(0),
                attribute: get(1),
                value: get(2),
            },
            Index::Ave => Self {
                entity: get(2),
                attribute: get(0),
                value: get(1),
            },
        })
    }
}

/// Index reads on one store, outside or inside an explicit transaction.
struct Reader<'a> {
    client: &'a Client,
    db: &'a str,
    writing: bool,
}

impl Reader<'_> {
    fn call(&self, op: &str, args: Vec<NippyValue>) -> Result<Value> {
        let req = client_request(op, self.db, Some(NippyValue::Vector(args))).writing(self.writing);
        self.client.call(&req).map_err(Error::from)
    }

    fn schema(&self) -> Result<Value> {
        self.call("schema", Vec::new())
    }

    fn pull_many(&self, pattern: &Value, entities: &[Value]) -> Result<Vec<Value>> {
        let entities = entities.iter().map(to_nippy).collect::<Result<_>>()?;
        let args = vec![
            to_nippy(pattern)?,
            NippyValue::Vector(entities),
            NippyValue::Null,
        ];
        match self.call("pull-many", args)? {
            Value::Vector(items) | Value::List(items) => Ok(items),
            other => Err(Error::new(
                ErrorKind::Protocol(format!("expected pulled entities, got {other:?}")),
                "Unexpected pull-many result shape",
            )),
        }
    }

    fn entid(&self, entity: &Value) -> Result<Option<i64>> {
        match entity {
            Value::Long(id) if *id >= 0 => Ok(Some(*id)),
            Value::Keyword(_) => self.lookup(&Keyword::from("db/ident"), entity),
            Value::Vector(items) | Value::List(items) => {
                let [attr, value] = items.as_slice() else {
                    return Err(entity_error(
                        "lookup-ref/syntax",
                        "Lookup ref should contain 2 elements: ",
                        entity,
                    ));
                };
                let unique = match attr {
                    Value::Keyword(attr) if has_property(&self.schema()?, attr, "db/unique") => {
                        attr
                    }
                    _ => {
                        return Err(entity_error(
                            "lookup-ref/unique",
                            "Lookup ref attribute should be marked as :db/unique: ",
                            entity,
                        ));
                    }
                };
                match value {
                    Value::Nil => Ok(None),
                    value => self.lookup(unique, value),
                }
            }
            _ => Err(entity_error(
                "entity-id/syntax",
                "Expected number or lookup ref for entity id, got ",
                entity,
            )),
        }
    }

    fn lookup(&self, attr: &Keyword, value: &Value) -> Result<Option<i64>> {
        let args = vec![NippyValue::Keyword(attr.clone()), to_nippy(value)?];
        match self.call("av-first-e", args)? {
            Value::Nil => Ok(None),
            Value::Long(id) => Ok(Some(id)),
            other => Err(Error::new(
                ErrorKind::Protocol(format!("expected an entity id, got {other:?}")),
                "Unexpected entity lookup result",
            )),
        }
    }

    fn entid_strict(&self, entity: &Value) -> Result<i64> {
        self.entid(entity)?.ok_or_else(|| {
            entity_error("entity-id/missing", "Nothing found for entity id ", entity)
        })
    }

    /// Resolve entity ids and reference values once, so both bounds of
    /// a scan name the same entities.
    fn resolve(&self, schema: &Value, mut parts: Components) -> Result<Components> {
        if !matches!(parts.attribute, Value::Nil | Value::Keyword(_)) {
            let attribute = &parts.attribute;
            return Err(raised(
                "transact/syntax",
                format!(
                    "Bad entity attribute {}, expected keyword",
                    display(attribute)
                ),
                ("attribute", attribute),
            ));
        }
        // `entid-some` treats nil and false as absent.
        parts.entity = match parts.entity {
            Value::Nil | Value::Bool(false) => Value::Nil,
            entity => Value::Long(self.entid_strict(&entity)?),
        };
        if parts.value != Value::Nil
            && value_type(schema, &parts.attribute) == Some(&SchemaType::Ref.keyword().into())
        {
            parts.value = Value::Long(self.entid_strict(&parts.value)?);
        }
        Ok(parts)
    }

    fn prepare(&self, index: Index, components: &[Value]) -> Result<(Value, Components)> {
        let parts = Components::new(index, components)?;
        let schema = self.schema()?;
        if index == Index::Ave {
            validate_indexed(&schema, &parts.attribute)?;
        }
        let parts = self.resolve(&schema, parts)?;
        Ok((schema, parts))
    }

    fn slice(
        &self,
        op: &str,
        index: Index,
        from: NippyValue,
        to: NippyValue,
        limit: Option<usize>,
    ) -> Result<Vec<Datom>> {
        let mut args = vec![index.keyword(), from, to];
        if let Some(limit) = limit {
            args.push(NippyValue::Long(i64::try_from(limit).unwrap_or(i64::MAX)));
        }
        datom_vec(self.call(op, args)?)
    }

    fn datoms(
        &self,
        index: Index,
        components: &[Value],
        limit: Option<usize>,
    ) -> Result<Vec<Datom>> {
        let (schema, parts) = self.prepare(index, components)?;
        // The index holds only a prefix of a long value, so a slice for
        // one can return its neighbors. Compare whole values, and apply
        // the limit after that.
        let exact = parts.value != Value::Nil && needs_full_match(&schema, &parts);
        let mut datoms = self.slice(
            "slice",
            index,
            bound(&parts, Bound::Low)?,
            bound(&parts, Bound::High)?,
            limit.filter(|_| !exact),
        )?;
        if exact {
            datoms.retain(|datom| datom.value == parts.value);
            datoms.truncate(limit.unwrap_or(usize::MAX));
        }
        Ok(datoms)
    }

    fn seek_datoms(
        &self,
        index: Index,
        components: &[Value],
        limit: Option<usize>,
    ) -> Result<Vec<Datom>> {
        let (_, parts) = self.prepare(index, components)?;
        self.slice(
            "slice",
            index,
            bound(&parts, Bound::Low)?,
            end_bound(&parts, Bound::High)?,
            limit,
        )
    }

    fn rseek_datoms(
        &self,
        index: Index,
        components: &[Value],
        limit: Option<usize>,
    ) -> Result<Vec<Datom>> {
        let (_, parts) = self.prepare(index, components)?;
        self.slice(
            "rslice",
            index,
            bound(&parts, Bound::High)?,
            end_bound(&parts, Bound::Low)?,
            limit,
        )
    }

    fn index_range(&self, attr: &Keyword, start: &Value, end: &Value) -> Result<Vec<Datom>> {
        let schema = self.schema()?;
        let attribute = Value::Keyword(attr.clone());
        validate_indexed(&schema, &attribute)?;
        let edge = |value: &Value, edge: Bound| {
            let parts = Components {
                entity: Value::Nil,
                attribute: attribute.clone(),
                value: value.clone(),
            };
            bound(&self.resolve(&schema, parts)?, edge)
        };
        self.slice(
            "slice",
            Index::Ave,
            edge(start, Bound::Low)?,
            edge(end, Bound::High)?,
            None,
        )
    }
}

fn datom(entity: i64, attribute: &Value, value: &Value) -> Result<NippyValue> {
    // The transaction id is not part of the index order; the JVM's
    // three-argument `datom` uses tx0.
    to_nippy(&Value::Datom(Box::new(Datom {
        entity,
        attribute: attribute.clone(),
        value: value.clone(),
        tx: 1,
    })))
}

/// One end of the range that matches every given component.
fn bound(parts: &Components, edge: Bound) -> Result<NippyValue> {
    let entity = match parts.entity {
        Value::Long(id) => id,
        _ => edge.entity(),
    };
    match &parts.value {
        Value::Nil => datom(entity, &parts.attribute, &edge.value()),
        value => datom(entity, &parts.attribute, value),
    }
}

/// The far end of a seek, which keeps only the attribute.
fn end_bound(parts: &Components, edge: Bound) -> Result<NippyValue> {
    datom(edge.entity(), &parts.attribute, &edge.value())
}

fn entry<'a>(map: &'a Value, key: &Value) -> Option<&'a Value> {
    match map {
        Value::Map(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
        _ => None,
    }
}

fn property<'a>(schema: &'a Value, attr: &Value, name: &str) -> Option<&'a Value> {
    entry(entry(schema, attr)?, &Value::Keyword(Keyword::from(name)))
}

fn has_property(schema: &Value, attr: &Keyword, name: &str) -> bool {
    !matches!(
        property(schema, &Value::Keyword(attr.clone()), name),
        None | Some(Value::Nil | Value::Bool(false))
    )
}

fn value_type<'a>(schema: &'a Value, attr: &Value) -> Option<&'a Value> {
    property(schema, attr, "db/valueType")
}

fn validate_indexed(schema: &Value, attr: &Value) -> Result<()> {
    match attr {
        Value::Keyword(name) if has_property(schema, name, "db/noindex") => Err(raised(
            "query/unindexed-attribute",
            format!(
                "Attribute {} has :db/noindex true; call index-attr to enable value \
                 searches, or bind the entity before reading the attribute",
                display(attr)
            ),
            ("attribute", attr),
        )),
        _ => Ok(()),
    }
}

/// The JVM's `full-index-value-match?`: custom types, and values whose
/// encoding is cut in the index.
fn needs_full_match(schema: &Value, parts: &Components) -> bool {
    let data = Value::Keyword(Keyword::from("data"));
    let declared = value_type(schema, &parts.attribute).unwrap_or(&data);
    let types = match declared {
        Value::Keyword(name) if name.as_ref() == "db.type/tuple" => {
            match (
                property(schema, &parts.attribute, "db/tupleTypes"),
                property(schema, &parts.attribute, "db/tupleType"),
            ) {
                (Some(types), _) => types.clone(),
                (None, Some(kind)) => Value::Vector(vec![kind.clone()]),
                (None, None) => data,
            }
        }
        Value::Keyword(name) if name.as_ref() != "data" => {
            if SchemaType::from_keyword(name).is_none() {
                return true;
            }
            declared.clone()
        }
        _ => data,
    };
    let encoded = || -> Result<bool> {
        let input = match (&types, &parts.value) {
            (Value::Vector(_), Value::Vector(items) | Value::List(items)) => IndexInput::Tuple {
                elements: items
                    .iter()
                    .map(|item| Ok(TupleElement::Value(to_nippy(item)?)))
                    .collect::<Result<_>>()?,
                count: items.len(),
            },
            (_, value) => IndexInput::Value(to_nippy(value)?),
        };
        bits::indexable(&to_nippy(&types)?, &input)
            .map(|index| index.cut)
            .map_err(|_| Error::unsupported_feature("index encoding"))
    };
    // Comparing whole values is right for any value that reaches the
    // index uncoerced, which all variable-width ones do.
    encoded().unwrap_or(true)
}

/// Text of a value inside an error message, as Clojure's `str` gives it.
fn display(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        value => datalevin_codec::edn::write_string(value),
    }
}

/// An error the JVM client raises itself, with the same `ex-data`.
fn raised(kind: &str, message: String, data: (&str, &Value)) -> Error {
    let kind = Keyword::from(kind);
    Error {
        kind: ErrorKind::Server(kind.clone()),
        message,
        data: vec![
            (Keyword::from("error"), Value::Keyword(kind)),
            (Keyword::from(data.0), data.1.clone()),
        ],
    }
}

fn entity_error(kind: &str, message: &str, entity: &Value) -> Error {
    raised(
        kind,
        format!("{message}{}", display(entity)),
        ("entity-id", entity),
    )
}

macro_rules! index_reads {
    ($store:ty) => {
        /// Index reads. Each call fetches the store's schema first when
        /// it needs one, so it costs an extra round trip.
        impl $store {

            /// Resolve an entity id, lookup ref or `:db/ident` keyword.
            /// A lookup that matches nothing gives `None`.
            pub fn entid(&self, entity: &Value) -> Result<Option<i64>> {
                self.reader()?.entid(entity)
            }

            /// Datoms matching leading index components, in index
            /// order, at most `limit` of them. `Value::Nil` leaves a
            /// component open; entities and reference values may be
            /// lookup refs.
            pub fn datoms(
                &self,
                index: Index,
                components: &[Value],
                limit: Option<usize>,
            ) -> Result<Vec<Datom>> {
                self.reader()?.datoms(index, components, limit)
            }

            /// Datoms from the given components to the end of the
            /// index, or of the attribute when one is given.
            pub fn seek_datoms(
                &self,
                index: Index,
                components: &[Value],
                limit: Option<usize>,
            ) -> Result<Vec<Datom>> {
                self.reader()?.seek_datoms(index, components, limit)
            }

            /// `seek_datoms` in reverse, towards the start of the
            /// index or attribute.
            pub fn rseek_datoms(
                &self,
                index: Index,
                components: &[Value],
                limit: Option<usize>,
            ) -> Result<Vec<Datom>> {
                self.reader()?.rseek_datoms(index, components, limit)
            }

            /// Datoms of one attribute with values from `start` to
            /// `end`, both inclusive. `Value::Nil` leaves an end open.
            pub fn index_range(
                &self,
                attr: &Keyword,
                start: &Value,
                end: &Value,
            ) -> Result<Vec<Datom>> {
                self.reader()?.index_range(attr, start, end)
            }

            /// Pull several entities with one pattern, in order.
            pub fn pull_many(&self, pattern: &Value, entities: &[Value]) -> Result<Vec<Value>> {
                self.reader()?.pull_many(pattern, entities)
            }
        }
    };
}

index_reads!(Database);
index_reads!(Transaction);

impl Transaction {
    pub fn schema(&self) -> Result<Value> {
        self.reader()?.schema()
    }
}

impl Database {
    pub fn schema(&self) -> Result<Value> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            return Ok(Value::try_from(db.call("schema", [])?)?);
        }
        self.reader()?.schema()
    }

    fn reader(&self) -> Result<Reader<'_>> {
        Ok(Reader {
            client: self.conn.client()?,
            db: &self.name,
            writing: false,
        })
    }
}

impl Transaction {
    fn reader(&self) -> Result<Reader<'_>> {
        Ok(Reader {
            client: &self.client,
            db: &self.db.name,
            writing: true,
        })
    }
}

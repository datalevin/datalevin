//! The Datalevin value model shared by runtimes.
//!
//! [`Value`] is Datalevin's data model, the one the `datalevin` facade
//! re-exports (see `doc/rust-api.md`, "Values"). It is distinct from
//! [`nippy::Value`], which covers every Nippy type so the wire and storage
//! layers can carry anything the JVM produces.
//!
//! The model aims at data interoperability and API parity, not at mirroring
//! the JVM object model. Reading a Nippy value follows one rule: normalize
//! when Clojure `=` holds between the JVM value and the result, otherwise
//! refuse with [`ValueError::Refused`] naming the JVM class. Writing uses one
//! canonical Nippy encoding per variant, so round trips are equal by Clojure
//! `=`, not byte-identical.
//!
//! Refuse, never guess: conversions fail with [`ConvertError`] or
//! [`ValueError`] instead of panicking or coercing across kinds.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};

use num_traits::Zero;

use crate::nippy;
pub use crate::nippy::Keyword;

/// A Datalevin value.
///
/// Equality is Clojure `=`: `Long` equals a `BigInt` of the same value,
/// `Float` equals a `Double` of the same value, decimals compare by value
/// (`1.0M = 1.00M`), vectors equal lists with the same elements, and sets
/// and maps ignore order. Unlike IEEE, NaN equals NaN, as the one `##NaN`
/// object does in Clojure, which keeps equality reflexive. Bytes and float
/// vectors compare by content. [`Hash`] agrees with equality.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Value {
    Nil,
    Bool(bool),
    Char(char),
    Long(i64),
    Float(f32),
    Double(f64),
    BigInt(BigInt),
    BigDec(BigDec),
    Ratio(BigInt, BigInt),
    String(String),
    Keyword(Keyword),
    Symbol(Symbol),
    Uuid([u8; 16]),
    /// `java.util.Date`, `:db.type/instant`: milliseconds since the epoch.
    Instant(i64),
    Bytes(Vec<u8>),
    /// A dense `float[]`, as `:db.type/vec` stores it.
    Floats(Vec<f32>),
    Vector(Vec<Value>),
    List(Vec<Value>),
    Set(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Datom(Box<Datom>),
    /// Host wire snapshot. Logical equality belongs to the receiving
    /// registry. Transport compares snapshots only, like byte arrays.
    Native(String, Vec<u8>),
}

/// Arbitrary-precision integer: big-endian two's complement in its shortest
/// form, as `java.math.BigInteger.toByteArray` produces.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BigInt(Vec<u8>);

impl BigInt {
    /// Fails on empty input; redundant sign bytes are removed.
    pub fn from_be_bytes(bytes: impl Into<Vec<u8>>) -> Result<Self, ValueError> {
        let mut bytes = bytes.into();
        if bytes.is_empty() {
            return Err(ValueError::Invalid {
                reason: "empty big integer",
            });
        }
        let redundant = bytes
            .windows(2)
            .take_while(|w| {
                (w[0] == 0x00 && w[1] & 0x80 == 0) || (w[0] == 0xff && w[1] & 0x80 != 0)
            })
            .count();
        bytes.drain(..redundant);
        Ok(Self(bytes))
    }

    pub fn as_be_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The value as an `i64`, when it fits.
    pub fn to_i64(&self) -> Option<i64> {
        if self.0.len() > 8 {
            return None;
        }
        let fill = if self.0[0] & 0x80 != 0 { 0xff } else { 0x00 };
        let mut buf = [fill; 8];
        buf[8 - self.0.len()..].copy_from_slice(&self.0);
        Some(i64::from_be_bytes(buf))
    }
}

impl From<i64> for BigInt {
    fn from(value: i64) -> Self {
        Self::from_be_bytes(value.to_be_bytes().to_vec()).expect("eight bytes")
    }
}

/// Arbitrary-precision decimal: `unscaled * 10^-scale`, as
/// `java.math.BigDecimal`. Equality and hashing are by numeric value, as
/// `compareTo` is, so `1.0` equals `1.00`.
#[derive(Clone, Debug)]
pub struct BigDec {
    pub unscaled: BigInt,
    pub scale: i32,
}

/// Immutable symbol name, stored as its printable form (`ns/name`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Symbol(String);

impl Symbol {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for Symbol {
    fn from(name: &str) -> Self {
        Self(name.to_owned())
    }
}

impl From<String> for Symbol {
    fn from(name: String) -> Self {
        Self(name)
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for Symbol {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// A datom: entity, attribute, value and transaction. Equality and hashing
/// use entity, attribute and value, not the transaction, as Datalevin's
/// datom does. The attribute is a keyword in a database, but like the JVM
/// datom's it may hold any value.
#[derive(Clone, Debug)]
pub struct Datom {
    pub entity: i64,
    pub attribute: Value,
    pub value: Value,
    pub tx: i64,
}

impl Datom {
    /// A datom with a keyword attribute, as a database holds; build one with
    /// another attribute value through the public fields.
    pub fn new(
        entity: i64,
        attribute: impl Into<Keyword>,
        value: impl Into<Value>,
        tx: i64,
    ) -> Self {
        Self {
            entity,
            attribute: Value::Keyword(attribute.into()),
            value: value.into(),
            tx,
        }
    }
}

impl From<Datom> for Value {
    fn from(datom: Datom) -> Self {
        Value::Datom(Box::new(datom))
    }
}

/// A `:db.type/*` schema value type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SchemaType {
    Keyword,
    Symbol,
    Text,
    Boolean,
    Long,
    Double,
    Float,
    Ref,
    BigInt,
    BigDec,
    Instant,
    Uuid,
    Bytes,
    Tuple,
    Vec,
    Idoc,
}

impl SchemaType {
    pub fn from_keyword(keyword: &Keyword) -> Option<Self> {
        Some(match keyword.as_ref() {
            "db.type/keyword" => Self::Keyword,
            "db.type/symbol" => Self::Symbol,
            "db.type/string" => Self::Text,
            "db.type/boolean" => Self::Boolean,
            "db.type/long" => Self::Long,
            "db.type/double" => Self::Double,
            "db.type/float" => Self::Float,
            "db.type/ref" => Self::Ref,
            "db.type/bigint" => Self::BigInt,
            "db.type/bigdec" => Self::BigDec,
            "db.type/instant" => Self::Instant,
            "db.type/uuid" => Self::Uuid,
            "db.type/bytes" => Self::Bytes,
            "db.type/tuple" => Self::Tuple,
            "db.type/vec" => Self::Vec,
            "db.type/idoc" => Self::Idoc,
            _ => return None,
        })
    }

    pub fn keyword(self) -> Keyword {
        Keyword::from(match self {
            Self::Keyword => "db.type/keyword",
            Self::Symbol => "db.type/symbol",
            Self::Text => "db.type/string",
            Self::Boolean => "db.type/boolean",
            Self::Long => "db.type/long",
            Self::Double => "db.type/double",
            Self::Float => "db.type/float",
            Self::Ref => "db.type/ref",
            Self::BigInt => "db.type/bigint",
            Self::BigDec => "db.type/bigdec",
            Self::Instant => "db.type/instant",
            Self::Uuid => "db.type/uuid",
            Self::Bytes => "db.type/bytes",
            Self::Tuple => "db.type/tuple",
            Self::Vec => "db.type/vec",
            Self::Idoc => "db.type/idoc",
        })
    }
}

/// How a custom type's payload is produced and ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CustomPayload {
    /// Payload is plain Nippy bytes; readable and writable from Rust.
    Nippy,
    /// A host (Clojure) serialization function produces the payload.
    HostSerialized,
    /// A host function orders values of this type.
    HostOrdered,
}

/// Descriptor for a registered custom type.
///
/// Rust refuses, by name, to operate on a value whose descriptor needs a
/// host function unless a Rust implementation is registered for the type
/// (see `../dtlvtest/doc/rust-core-plan.md` section 6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomTypeDescriptor {
    pub name: Keyword,
    pub payload: CustomPayload,
}

impl CustomTypeDescriptor {
    pub fn new(name: Keyword, payload: CustomPayload) -> Self {
        Self { name, payload }
    }

    pub fn nippy(name: Keyword) -> Self {
        Self::new(name, CustomPayload::Nippy)
    }

    /// Whether Rust can read and write values of this type as-is.
    pub fn rust_supported(&self) -> bool {
        self.payload == CustomPayload::Nippy
    }
}

/// A failed conversion between [`Value`] and a Rust type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConvertError {
    pub expected: &'static str,
    pub actual: &'static str,
}

impl fmt::Display for ConvertError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "expected {}, got {}", self.expected, self.actual)
    }
}

impl std::error::Error for ConvertError {}

/// A failed conversion between [`Value`] and [`nippy::Value`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueError {
    /// A JVM value outside Datalevin's data model, named by its class.
    Refused { class: String },
    /// A value that cannot be represented on the other side.
    Invalid { reason: &'static str },
    /// Nippy decoding or encoding failed.
    Nippy(nippy::Error),
}

impl fmt::Display for ValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { class } => {
                write!(f, "{class} is not part of the Datalevin data model")
            }
            Self::Invalid { reason } => write!(f, "invalid value: {reason}"),
            Self::Nippy(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ValueError {}

impl From<nippy::Error> for ValueError {
    fn from(error: nippy::Error) -> Self {
        Self::Nippy(error)
    }
}

// ---------------------------------------------------------------------------
// Equality and hashing (Clojure `=`)

impl BigInt {
    pub(crate) fn to_num(&self) -> num_bigint::BigInt {
        num_bigint::BigInt::from_signed_bytes_be(&self.0)
    }

    pub(crate) fn from_num(value: &num_bigint::BigInt) -> Self {
        Self::from_be_bytes(value.to_signed_bytes_be()).expect("non-empty")
    }
}

/// The Mersenne prime 2^61 - 1, prime to 10, for hashing decimals.
const DEC_PRIME: u64 = (1 << 61) - 1;

fn mul_mod(a: u64, b: u64) -> u64 {
    ((u128::from(a) * u128::from(b)) % u128::from(DEC_PRIME)) as u64
}

fn pow_mod(mut base: u64, mut exp: u64) -> u64 {
    let mut result = 1;
    while exp > 0 {
        if exp & 1 == 1 {
            result = mul_mod(result, base);
        }
        base = mul_mod(base, base);
        exp >>= 1;
    }
    result
}

impl BigDec {
    /// `unscaled * 10^-scale` modulo [`DEC_PRIME`]: equal values have equal
    /// residues whatever their scales, and it takes time linear in the
    /// size of the unscaled part, however many trailing zeros it has.
    fn residue(&self) -> u64 {
        use num_integer::Integer;
        let unscaled = self.unscaled.to_num();
        let prime = num_bigint::BigInt::from(DEC_PRIME);
        let r =
            num_traits::ToPrimitive::to_u64(&unscaled.mod_floor(&prime)).expect("below the prime");
        let scale = i64::from(self.scale);
        // 10^-1 is 10^(p - 2) by Fermat; 10 has order dividing p - 1.
        let ten = if scale >= 0 {
            pow_mod(pow_mod(10, DEC_PRIME - 2), scale.unsigned_abs())
        } else {
            pow_mod(10, scale.unsigned_abs())
        };
        mul_mod(r, ten)
    }
}

impl PartialEq for BigDec {
    fn eq(&self, other: &Self) -> bool {
        if self.scale == other.scale {
            return self.unscaled == other.unscaled;
        }
        let (x, y) = (self.unscaled.to_num(), other.unscaled.to_num());
        if x.is_zero() || y.is_zero() {
            return x.is_zero() && y.is_zero();
        }
        if x.sign() != y.sign() || self.residue() != other.residue() {
            return false;
        }
        // `small * 10^d == large`, where `small` has the smaller scale. As
        // `|small| >= 1`, `10^d` can be no longer than `large`.
        let (small, large, d) = if self.scale < other.scale {
            (x, y, i64::from(other.scale) - i64::from(self.scale))
        } else {
            (y, x, i64::from(self.scale) - i64::from(other.scale))
        };
        // 10^d has more than 3.3 * d bits.
        if d as f64 * std::f64::consts::LOG2_10 > large.bits() as f64 + 1.0 {
            return false;
        }
        let power = num_bigint::BigInt::from(10).pow(d as u32);
        small * power == large
    }
}

impl Eq for BigDec {}

impl Hash for BigDec {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.residue().hash(state);
    }
}

impl PartialEq for Datom {
    fn eq(&self, other: &Self) -> bool {
        self.entity == other.entity
            && self.attribute == other.attribute
            && self.value == other.value
    }
}

impl Eq for Datom {}

impl Hash for Datom {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.entity.hash(state);
        self.attribute.hash(state);
        self.value.hash(state);
    }
}

fn floating(value: &Value) -> Option<f64> {
    match value {
        Value::Float(v) => Some(f64::from(*v)),
        Value::Double(v) => Some(*v),
        _ => None,
    }
}

fn integer_eq(a: &Value, b: &Value) -> Option<bool> {
    Some(match (a, b) {
        (Value::Long(x), Value::Long(y)) => x == y,
        (Value::Long(x), Value::BigInt(y)) | (Value::BigInt(y), Value::Long(x)) => {
            y.to_i64() == Some(*x)
        }
        (Value::BigInt(x), Value::BigInt(y)) => x == y,
        _ => return None,
    })
}

fn sequential(value: &Value) -> Option<&[Value]> {
    match value {
        Value::Vector(items) | Value::List(items) => Some(items),
        _ => None,
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        if let Some(eq) = integer_eq(self, other) {
            return eq;
        }
        if let (Some(x), Some(y)) = (floating(self), floating(other)) {
            // Shared numeric contract: numeric equality promotes across
            // float/double, signed zeros compare equal, and NaNs equate
            // only within the same floating type (query-key semantics).
            return x == y
                || (x.is_nan()
                    && y.is_nan()
                    && matches!(
                        (self, other),
                        (Value::Float(_), Value::Float(_)) | (Value::Double(_), Value::Double(_))
                    ));
        }
        if let (Some(x), Some(y)) = (sequential(self), sequential(other)) {
            return x == y;
        }
        match (self, other) {
            (Value::Nil, Value::Nil) => true,
            (Value::Bool(x), Value::Bool(y)) => x == y,
            (Value::Char(x), Value::Char(y)) => x == y,
            (Value::BigDec(x), Value::BigDec(y)) => x == y,
            (Value::Ratio(n1, d1), Value::Ratio(n2, d2)) => n1 == n2 && d1 == d2,
            (Value::String(x), Value::String(y)) => x == y,
            (Value::Keyword(x), Value::Keyword(y)) => x == y,
            (Value::Symbol(x), Value::Symbol(y)) => x == y,
            (Value::Uuid(x), Value::Uuid(y)) => x == y,
            (Value::Instant(x), Value::Instant(y)) => x == y,
            (Value::Native(k, a), Value::Native(l, b)) => k == l && a == b,
            (Value::Bytes(x), Value::Bytes(y)) => x == y,
            (Value::Floats(x), Value::Floats(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(a, b)| a.to_bits() == b.to_bits())
            }
            (Value::Set(x), Value::Set(y)) => same_elements(set_view(x), set_view(y)),
            (Value::Map(x), Value::Map(y)) => same_elements(map_view(x), map_view(y)),
            (Value::Datom(x), Value::Datom(y)) => x == y,
            _ => false,
        }
    }
}

impl Eq for Value {}

/// Whether `x` and `y` hold the same elements, counted with
/// multiplicity, in any order. A view holds equal elements only where
/// they hold arrays.
fn same_elements<T: Hash + Eq>(x: Vec<T>, y: Vec<T>) -> bool {
    if x.len() != y.len() {
        return false;
    }
    let mut counts: HashMap<T, usize> = HashMap::with_capacity(y.len());
    for b in y {
        *counts.entry(b).or_default() += 1;
    }
    x.into_iter().all(|a| match counts.get_mut(&a) {
        Some(n) if *n > 0 => {
            *n -= 1;
            true
        }
        _ => false,
    })
}

/// Whether the value holds a byte or float array. The JVM compares arrays
/// by identity, so separately made ones, as every read and thaw makes
/// them, are never duplicates in a set or map, though `==` here compares
/// their contents.
fn holds_array(value: &Value) -> bool {
    match value {
        Value::Bytes(_) | Value::Floats(_) | Value::Native(..) => true,
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            items.iter().any(holds_array)
        }
        Value::Map(entries) => entries
            .iter()
            .any(|(k, v)| holds_array(k) || holds_array(v)),
        // A datom compares its value with `QueryKey/equiv`, byte arrays by
        // content, and its attribute with `=`.
        Value::Datom(d) => holds_array(&d.attribute),
        _ => false,
    }
}

/// Whether the value holds a NaN. Every NaN Nippy thaws on the JVM is a
/// new `Double` or `Float`, unequal by `=` to any other, so a thawed
/// element holding one is never a duplicate; the EDN reader's `##NaN`, by
/// contrast, is one object, a duplicate of itself.
fn holds_nan(value: &Value) -> bool {
    match value {
        Value::Float(v) => v.is_nan(),
        Value::Double(v) => v.is_nan(),
        Value::Vector(items) | Value::List(items) | Value::Set(items) => {
            items.iter().any(holds_nan)
        }
        Value::Map(entries) => entries.iter().any(|(k, v)| holds_nan(k) || holds_nan(v)),
        Value::Datom(d) => holds_nan(&d.attribute) || holds_nan(&d.value),
        _ => false,
    }
}

/// The first item equal by Clojure `=` to an earlier one, as the JVM's
/// EDN reader finds it: items holding arrays are never duplicates.
pub(crate) fn first_duplicate<'v>(mut items: impl Iterator<Item = &'v Value>) -> Option<&'v Value> {
    let mut seen: HashSet<&Value> = HashSet::new();
    items.find(|item| !holds_array(item) && !seen.insert(item))
}

/// For each item, the index of the first item equal to it by Clojure `=`,
/// as Nippy's thaw finds it: items holding arrays or NaNs are their own.
/// `None` when there are no duplicates. Also each item's hash, computed once, so that hashing a
/// nested set costs time linear in its size.
fn hashed_first_indices<'v>(
    items: impl Iterator<Item = &'v Value>,
) -> (Vec<u64>, Option<Vec<usize>>) {
    let items: Vec<&Value> = items.collect();
    let hashes: Vec<u64> = items.iter().map(hash_of).collect();
    let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut duplicates = false;
    let firsts = (0..items.len())
        .map(|i| {
            if holds_array(items[i]) || holds_nan(items[i]) {
                return i;
            }
            let distinct = seen.entry(hashes[i]).or_default();
            match distinct.iter().find(|&&j| items[j] == items[i]) {
                Some(&j) => {
                    duplicates = true;
                    j
                }
                None => {
                    distinct.push(i);
                    i
                }
            }
        })
        .collect();
    (hashes, duplicates.then_some(firsts))
}

fn first_indices<'v>(items: impl Iterator<Item = &'v Value>) -> Option<Vec<usize>> {
    hashed_first_indices(items).1
}

/// A set's elements as Clojure holds them: `(into #{} items)`, which keeps
/// the first of elements equal by `=`, as Nippy thaws a set on the JVM.
pub(crate) fn set_view(items: &[Value]) -> Vec<&Value> {
    match first_indices(items.iter()) {
        None => items.iter().collect(),
        Some(firsts) => items
            .iter()
            .enumerate()
            .filter(|(i, _)| firsts[*i] == *i)
            .map(|(_, item)| item)
            .collect(),
    }
}

/// A map's entries as Clojure holds them: `(into {} entries)`, which
/// keeps the first of keys equal by `=` with the last value given for it,
/// as Nippy thaws a map on the JVM.
pub(crate) fn map_view(entries: &[(Value, Value)]) -> Vec<(&Value, &Value)> {
    match first_indices(entries.iter().map(|(k, _)| k)) {
        None => entries.iter().map(|(k, v)| (k, v)).collect(),
        Some(firsts) => {
            let mut last = (0..entries.len()).collect::<Vec<_>>();
            for (i, first) in firsts.iter().enumerate() {
                last[*first] = i;
            }
            entries
                .iter()
                .enumerate()
                .filter(|(i, _)| firsts[*i] == *i)
                .map(|(i, (k, _))| (k, &entries[last[i]].1))
                .collect()
        }
    }
}

/// [`set_view`], owned.
fn distinct_set(items: Vec<Value>) -> Value {
    match first_indices(items.iter()) {
        None => Value::Set(items),
        Some(firsts) => Value::Set(
            items
                .into_iter()
                .enumerate()
                .filter(|(i, _)| firsts[*i] == *i)
                .map(|(_, item)| item)
                .collect(),
        ),
    }
}

/// [`map_view`], owned.
fn distinct_map(entries: Vec<(Value, Value)>) -> Value {
    let Some(firsts) = first_indices(entries.iter().map(|(k, _)| k)) else {
        return Value::Map(entries);
    };
    let mut keys = Vec::new();
    let mut values: Vec<Option<Value>> = Vec::new();
    let mut slot = vec![0; entries.len()];
    for (i, (k, v)) in entries.into_iter().enumerate() {
        if firsts[i] == i {
            slot[i] = keys.len();
            keys.push(k);
            values.push(Some(v));
        } else {
            values[slot[firsts[i]]] = Some(v);
        }
    }
    Value::Map(
        keys.into_iter()
            .zip(values)
            .map(|(k, v)| (k, v.expect("every key has a value")))
            .collect(),
    )
}

impl Value {
    /// `numerator / denominator` as Clojure divides integers: a reduced
    /// `Ratio` with a positive denominator, or an integer when the
    /// quotient is whole (`Long` when it fits, else `BigInt`).
    pub fn ratio(numerator: BigInt, denominator: BigInt) -> Result<Value, ValueError> {
        use num_integer::Integer;
        let (mut n, mut d) = (numerator.to_num(), denominator.to_num());
        if d.is_zero() {
            return Err(ValueError::Invalid {
                reason: "ratio with a zero denominator",
            });
        }
        if d < num_bigint::BigInt::zero() {
            (n, d) = (-n, -d);
        }
        let gcd = n.gcd(&d);
        let (n, d) = (&n / &gcd, &d / &gcd);
        if d == num_bigint::BigInt::from(1) {
            return Ok(match num_traits::ToPrimitive::to_i64(&n) {
                Some(v) => Value::Long(v),
                None => Value::BigInt(BigInt::from_num(&n)),
            });
        }
        Ok(Value::Ratio(BigInt::from_num(&n), BigInt::from_num(&d)))
    }
}

fn hash_of(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Nil => state.write_u8(0),
            Value::Bool(v) => (1_u8, v).hash(state),
            Value::Char(v) => (2_u8, v).hash(state),
            Value::Long(v) => (3_u8, v).hash(state),
            Value::BigInt(v) => match v.to_i64() {
                Some(long) => (3_u8, long).hash(state),
                None => (4_u8, v).hash(state),
            },
            Value::Float(_) | Value::Double(_) => {
                let x = floating(self).expect("floating");
                // NaN payloads are immaterial (contract); signed zero
                // hashes as +0. NaN hashes by type so Float-NaN and
                // Double-NaN stay in distinct buckets, matching eq.
                let (tag, bits) = if x.is_nan() {
                    match self {
                        Value::Float(_) => (21_u8, f64::NAN.to_bits()),
                        _ => (22_u8, f64::NAN.to_bits()),
                    }
                } else if x == 0.0 {
                    (5_u8, 0)
                } else {
                    (5_u8, x.to_bits())
                };
                (tag, bits).hash(state);
            }
            Value::BigDec(v) => (6_u8, v).hash(state),
            Value::Ratio(n, d) => (7_u8, n, d).hash(state),
            Value::String(v) => (8_u8, v).hash(state),
            Value::Keyword(v) => (9_u8, v).hash(state),
            Value::Symbol(v) => (10_u8, v).hash(state),
            Value::Uuid(v) => (11_u8, v).hash(state),
            Value::Instant(v) => (12_u8, v).hash(state),
            Value::Bytes(v) => (13_u8, v).hash(state),
            Value::Floats(v) => {
                state.write_u8(14);
                v.len().hash(state);
                for f in v {
                    f.to_bits().hash(state);
                }
            }
            Value::Vector(items) | Value::List(items) => (15_u8, items).hash(state),
            Value::Set(items) => {
                let (hashes, firsts) = hashed_first_indices(items.iter());
                let (mut len, mut sum) = (0_usize, 0_u64);
                for (i, h) in hashes.into_iter().enumerate() {
                    if firsts.as_ref().is_none_or(|f| f[i] == i) {
                        len += 1;
                        sum = sum.wrapping_add(h);
                    }
                }
                (16_u8, len, sum).hash(state);
            }
            Value::Map(entries) => {
                let (hashes, firsts) = hashed_first_indices(entries.iter().map(|(k, _)| k));
                let mut last: Vec<usize> = (0..entries.len()).collect();
                if let Some(firsts) = &firsts {
                    for (i, first) in firsts.iter().enumerate() {
                        last[*first] = i;
                    }
                }
                let (mut len, mut sum) = (0_usize, 0_u64);
                for (i, h) in hashes.into_iter().enumerate() {
                    if firsts.as_ref().is_none_or(|f| f[i] == i) {
                        len += 1;
                        let entry = hash_of(&(h, hash_of(&entries[last[i]].1)));
                        sum = sum.wrapping_add(entry);
                    }
                }
                (17_u8, len, sum).hash(state);
            }
            Value::Native(k, b) => (19_u8, k, b).hash(state),
            Value::Datom(v) => (18_u8, v).hash(state),
        }
    }
}

/// Short kind name of a value, for conversion errors.
pub fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Nil => "nil",
        Value::Bool(_) => "boolean",
        Value::Char(_) => "char",
        Value::Long(_) => "long",
        Value::Float(_) => "float",
        Value::Double(_) => "double",
        Value::BigInt(_) => "bigint",
        Value::BigDec(_) => "bigdec",
        Value::Ratio(..) => "ratio",
        Value::String(_) => "string",
        Value::Keyword(_) => "keyword",
        Value::Symbol(_) => "symbol",
        Value::Uuid(_) => "uuid",
        Value::Instant(_) => "instant",
        Value::Bytes(_) => "bytes",
        Value::Floats(_) => "floats",
        Value::Vector(_) => "vector",
        Value::List(_) => "list",
        Value::Set(_) => "set",
        Value::Map(_) => "map",
        Value::Native(..) => "native",
        Value::Datom(_) => "datom",
    }
}

fn convert_error(expected: &'static str, value: &Value) -> ConvertError {
    ConvertError {
        expected,
        actual: value_kind(value),
    }
}

// ---------------------------------------------------------------------------
// Nippy boundary

fn refused(class: &str) -> ValueError {
    ValueError::Refused {
        class: class.to_owned(),
    }
}

fn values(items: Vec<nippy::Value>) -> Result<Vec<Value>, ValueError> {
    items.into_iter().map(Value::try_from).collect()
}

fn entries(items: Vec<(nippy::Value, nippy::Value)>) -> Result<Vec<(Value, Value)>, ValueError> {
    items
        .into_iter()
        .map(|(k, v)| Ok((Value::try_from(k)?, Value::try_from(v)?)))
        .collect()
}

/// Spillable maps travel as a sequence of entries; older payloads as a map.
fn spilled_map(inner: nippy::Value) -> Result<Value, ValueError> {
    match Value::try_from(inner)? {
        map @ Value::Map(_) => Ok(map),
        Value::Vector(items) | Value::List(items) => items
            .into_iter()
            .map(|entry| match entry {
                Value::Vector(mut kv) if kv.len() == 2 => {
                    let v = kv.pop().expect("two");
                    let k = kv.pop().expect("two");
                    Ok((k, v))
                }
                _ => Err(ValueError::Invalid {
                    reason: "spillable map entry is not a pair",
                }),
            })
            .collect::<Result<_, _>>()
            .map(distinct_map),
        _ => Err(ValueError::Invalid {
            reason: "spillable map payload is not a map or entry sequence",
        }),
    }
}

/// Spillable sets travel as a sequence of items; older payloads as a set.
fn spilled_set(inner: nippy::Value) -> Result<Value, ValueError> {
    match Value::try_from(inner)? {
        Value::Set(items) | Value::Vector(items) | Value::List(items) => Ok(distinct_set(items)),
        _ => Err(ValueError::Invalid {
            reason: "spillable set payload is not a set or sequence",
        }),
    }
}

fn big(bytes: Vec<u8>) -> Result<BigInt, ValueError> {
    BigInt::from_be_bytes(bytes)
}

impl TryFrom<nippy::Value> for Value {
    type Error = ValueError;

    /// Normalize when Clojure `=` holds; refuse otherwise.
    fn try_from(value: nippy::Value) -> Result<Self, Self::Error> {
        use nippy::Value as N;
        Ok(match value {
            N::Null => Value::Nil,
            N::Bool(v) => Value::Bool(v),
            N::Char(unit) => match char::from_u32(u32::from(unit)) {
                Some(c) => Value::Char(c),
                None => {
                    return Err(ValueError::Invalid {
                        reason: "lone UTF-16 surrogate char",
                    });
                }
            },
            N::Byte(v) => Value::Long(i64::from(v)),
            N::Short(v) => Value::Long(i64::from(v)),
            N::Integer(v) => Value::Long(i64::from(v)),
            N::Long(v) => Value::Long(v),
            N::Float(bits) => Value::Float(f32::from_bits(bits)),
            N::Double(bits) => Value::Double(f64::from_bits(bits)),
            N::BigInt(bytes) | N::BigInteger(bytes) => Value::BigInt(big(bytes)?),
            N::BigDecimal { unscaled, scale } => Value::BigDec(BigDec {
                unscaled: big(unscaled)?,
                scale,
            }),
            N::Ratio {
                numerator,
                denominator,
            } => {
                // Inert preservation, as on the JVM: Nippy thaws crafted
                // bytes into a Ratio object verbatim (even 1/0), and the
                // model keeps the form. `Value::ratio` remains the
                // checked construction path for programmatic values.
                Value::Ratio(big(numerator)?, big(denominator)?)
            }
            N::Text(s) => Value::String(s),
            N::Keyword(k) => Value::Keyword(k),
            N::Symbol(s) => Value::Symbol(Symbol(s)),
            N::Bytes(b) => Value::Bytes(b),
            N::Uuid(u) => Value::Uuid(u),
            N::Date(ms) => Value::Instant(ms),
            N::FloatArray(bits) => Value::Floats(bits.into_iter().map(f32::from_bits).collect()),
            N::Vector(items) => Value::Vector(values(items)?),
            N::List(items) | N::Seq(items) | N::Queue(items) => Value::List(values(items)?),
            N::Set(items) | N::SortedSet(items) => distinct_set(values(items)?),
            N::Map(items) | N::SortedMap(items) => distinct_map(entries(items)?),
            N::MapEntry(pair) => {
                let (k, v) = *pair;
                Value::Vector(vec![Value::try_from(k)?, Value::try_from(v)?])
            }
            N::SpillableVector(items) => Value::Vector(values(items)?),
            N::SpillableMap(inner) => spilled_map(*inner)?,
            N::SpillableSet(inner) => spilled_set(*inner)?,
            // Metadata is not part of Clojure `=`.
            N::Meta { value, .. } => Value::try_from(*value)?,
            N::Native(inner) => {
                let error = || ValueError::Invalid { reason: "invalid native wire value" };
                let N::Vector(pair) = *inner else { return Err(error()) };
                let Ok([N::Text(name), N::Bytes(payload)]) = <[_; 2]>::try_from(pair)
                    else { return Err(error()) };
                Value::Native(name, payload)
            }
            N::Datom {
                entity,
                attribute,
                value,
                tx,
            } => {
                let N::Long(tx) = *tx else {
                    return Err(ValueError::Invalid {
                        reason: "datom tx is not a long",
                    });
                };
                Value::Datom(Box::new(Datom {
                    entity,
                    attribute: Value::try_from(*attribute)?,
                    value: Value::try_from(*value)?,
                    tx,
                }))
            }
            // Nippy's EDN fallback: a value the JVM could not freeze natively,
            // written with `pr-str` and read back as EDN.
            N::Reader(text) => match crate::edn::read_string(&text) {
                Ok(value) => value,
                Err(error) => match error.kind {
                    crate::edn::EdnErrorKind::Value(error) => return Err(error),
                    crate::edn::EdnErrorKind::Syntax(_) => {
                        return Err(ValueError::Invalid {
                            reason: "unreadable Nippy EDN fallback",
                        });
                    }
                },
            },
            N::Record { class, .. } | N::Deftype { class, .. } | N::Serializable { class, .. } => {
                return Err(ValueError::Refused { class });
            }
            N::Regex(_) => return Err(refused("java.util.regex.Pattern")),
            N::Uri(_) => return Err(refused("java.net.URI")),
            N::SqlDate(_) => return Err(refused("java.sql.Date")),
            N::Instant { .. } => return Err(refused("java.time.Instant")),
            N::Duration { .. } => return Err(refused("java.time.Duration")),
            N::Period { .. } => return Err(refused("java.time.Period")),
            N::IntArray(_) => return Err(refused("int[]")),
            N::BooleanArray(_) => return Err(refused("boolean[]")),
            N::ShortArray(_) => return Err(refused("short[]")),
            N::CharArray(_) => return Err(refused("char[]")),
            N::LongArray(_) => return Err(refused("long[]")),
            N::DoubleArray(_) => return Err(refused("double[]")),
            N::StringArray(_) => return Err(refused("java.lang.String[]")),
            N::ObjectArray(_) => return Err(refused("java.lang.Object[]")),
            N::Entity(_) => return Err(refused("datalevin.entity.Entity")),
            N::InterpretedFunction(_) => return Err(refused("datalevin.interpret function")),
            N::Bitmap(_) => return Err(refused("org.roaringbitmap.RoaringBitmap")),
            N::GrowingIntArray(_) => return Err(refused("datalevin.utl.GrowingIntArray")),
            N::SparseIntArray { .. } => {
                return Err(refused("datalevin.sparselist.SparseIntArrayList"));
            }
            N::MetaProtocolKey => return Err(refused("nippy meta protocol key")),
        })
    }
}

fn nippy_values(items: &[Value]) -> Result<Vec<nippy::Value>, ValueError> {
    items.iter().map(nippy::Value::try_from).collect()
}

impl TryFrom<&Value> for nippy::Value {
    type Error = ValueError;

    /// One canonical Nippy encoding per variant.
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        use nippy::Value as N;
        Ok(match value {
            Value::Nil => N::Null,
            Value::Bool(v) => N::Bool(*v),
            Value::Char(c) => {
                let mut units = [0_u16; 2];
                match c.encode_utf16(&mut units) {
                    [unit] => N::Char(*unit),
                    _ => {
                        return Err(ValueError::Invalid {
                            reason: "char outside the Basic Multilingual Plane",
                        });
                    }
                }
            }
            Value::Long(v) => N::Long(*v),
            Value::Float(v) => N::Float(v.to_bits()),
            Value::Double(v) => N::Double(v.to_bits()),
            Value::BigInt(v) => N::BigInteger(v.0.clone()),
            Value::BigDec(v) => N::BigDecimal {
                unscaled: v.unscaled.0.clone(),
                scale: v.scale,
            },
            Value::Ratio(n, d) => N::Ratio {
                numerator: n.0.clone(),
                denominator: d.0.clone(),
            },
            Value::String(s) => N::Text(s.clone()),
            Value::Keyword(k) => N::Keyword(k.clone()),
            Value::Symbol(s) => N::Symbol(s.0.clone()),
            Value::Uuid(u) => N::Uuid(*u),
            Value::Instant(ms) => N::Date(*ms),
            Value::Bytes(b) => N::Bytes(b.clone()),
            Value::Floats(f) => N::FloatArray(f.iter().map(|v| v.to_bits()).collect()),
            Value::Vector(items) => N::Vector(nippy_values(items)?),
            Value::List(items) => N::List(nippy_values(items)?),
            // Written as Clojure holds them, so both runtimes read the same.
            Value::Set(items) => N::Set(
                set_view(items)
                    .into_iter()
                    .map(N::try_from)
                    .collect::<Result<_, ValueError>>()?,
            ),
            Value::Map(items) => N::Map(
                map_view(items)
                    .into_iter()
                    .map(|(k, v)| Ok((N::try_from(k)?, N::try_from(v)?)))
                    .collect::<Result<_, ValueError>>()?,
            ),
            Value::Native(name, bytes) => N::Native(Box::new(N::Vector(vec![
                N::Text(name.clone()), N::Bytes(bytes.clone()),
            ]))),
            Value::Datom(d) => N::Datom {
                entity: d.entity,
                attribute: Box::new(N::try_from(&d.attribute)?),
                value: Box::new(N::try_from(&d.value)?),
                tx: Box::new(N::Long(d.tx)),
            },
        })
    }
}

impl TryFrom<Value> for nippy::Value {
    type Error = ValueError;

    /// Consuming conversion: payloads move instead of cloning the whole
    /// subtree (the reference impl above remains for borrowed use).
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        use nippy::Value as N;
        Ok(match value {
            Value::Nil => N::Null,
            Value::Bool(v) => N::Bool(v),
            Value::Char(c) => {
                let mut units = [0_u16; 2];
                match c.encode_utf16(&mut units) {
                    [unit] => N::Char(*unit),
                    _ => {
                        return Err(ValueError::Invalid {
                            reason: "char outside the Basic Multilingual Plane",
                        });
                    }
                }
            }
            Value::Long(v) => N::Long(v),
            Value::Float(v) => N::Float(v.to_bits()),
            Value::Double(v) => N::Double(v.to_bits()),
            Value::BigInt(v) => N::BigInteger(v.0),
            Value::BigDec(v) => N::BigDecimal {
                unscaled: v.unscaled.0,
                scale: v.scale,
            },
            Value::Ratio(n, d) => N::Ratio {
                numerator: n.0,
                denominator: d.0,
            },
            Value::String(s) => N::Text(s),
            Value::Keyword(k) => N::Keyword(k),
            Value::Symbol(s) => N::Symbol(s.0),
            Value::Uuid(u) => N::Uuid(u),
            Value::Instant(ms) => N::Date(ms),
            Value::Bytes(b) => N::Bytes(b),
            Value::Floats(f) => N::FloatArray(f.into_iter().map(|v| v.to_bits()).collect()),
            Value::Vector(items) => N::Vector(
                items
                    .into_iter()
                    .map(N::try_from)
                    .collect::<Result<_, _>>()?,
            ),
            Value::List(items) => N::List(
                items
                    .into_iter()
                    .map(N::try_from)
                    .collect::<Result<_, _>>()?,
            ),
            Value::Set(items) => N::Set(
                set_owned(items)
                    .into_iter()
                    .map(N::try_from)
                    .collect::<Result<_, ValueError>>()?,
            ),
            Value::Map(items) => N::Map(
                map_owned(items)
                    .into_iter()
                    .map(|(k, v)| Ok((N::try_from(k)?, N::try_from(v)?)))
                    .collect::<Result<_, ValueError>>()?,
            ),
            Value::Native(name, bytes) => N::Native(Box::new(N::Vector(vec![
                N::Text(name), N::Bytes(bytes),
            ]))),
            Value::Datom(d) => N::Datom {
                entity: d.entity,
                attribute: Box::new(N::try_from(d.attribute)?),
                value: Box::new(N::try_from(d.value)?),
                tx: Box::new(N::Long(d.tx)),
            },
        })
    }
}

/// Owned set dedup via the shared `first_indices` view (see `set_view`).
fn set_owned(items: Vec<Value>) -> Vec<Value> {
    match distinct_set(items) {
        Value::Set(items) => items,
        _ => unreachable!("distinct_set preserves the Set variant"),
    }
}

/// Owned map dedup via the shared `first_indices` view (see `map_view`).
fn map_owned(items: Vec<(Value, Value)>) -> Vec<(Value, Value)> {
    match distinct_map(items) {
        Value::Map(items) => items,
        _ => unreachable!("distinct_map preserves the Map variant"),
    }
}

/// Decode headerless Nippy bytes into the data model.
pub fn fast_thaw(bytes: &[u8]) -> Result<Value, ValueError> {
    Value::try_from(nippy::fast_thaw(bytes)?)
}

/// Encode a value as headerless Nippy bytes.
pub fn fast_freeze(value: &Value) -> Result<Vec<u8>, ValueError> {
    Ok(nippy::fast_freeze(&nippy::Value::try_from(value)?)?)
}

/// Consuming variant: payloads move into the Nippy tree instead of
/// deep-cloning the whole value first.
pub fn fast_freeze_owned(value: Value) -> Result<Vec<u8>, ValueError> {
    Ok(nippy::fast_freeze(&nippy::Value::try_from(value)?)?)
}

// ---------------------------------------------------------------------------
// Rust conversions

macro_rules! from_into_long {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(value: $t) -> Self {
                Value::Long(i64::from(value))
            }
        }
    )*};
}

from_into_long!(i8, i16, i32, i64, u8, u16, u32);

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Bool(value)
    }
}

impl From<char> for Value {
    fn from(value: char) -> Self {
        Value::Char(value)
    }
}

impl From<f32> for Value {
    fn from(value: f32) -> Self {
        Value::Float(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Double(value)
    }
}

impl From<BigInt> for Value {
    fn from(value: BigInt) -> Self {
        Value::BigInt(value)
    }
}

impl From<BigDec> for Value {
    fn from(value: BigDec) -> Self {
        Value::BigDec(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::String(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::String(value)
    }
}

impl From<&String> for Value {
    fn from(value: &String) -> Self {
        Value::String(value.clone())
    }
}

impl From<Keyword> for Value {
    fn from(value: Keyword) -> Self {
        Value::Keyword(value)
    }
}

impl From<&Keyword> for Value {
    fn from(value: &Keyword) -> Self {
        Value::Keyword(value.clone())
    }
}

impl From<Symbol> for Value {
    fn from(value: Symbol) -> Self {
        Value::Symbol(value)
    }
}

impl From<&Symbol> for Value {
    fn from(value: &Symbol) -> Self {
        Value::Symbol(value.clone())
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Value::Bytes(value)
    }
}

impl From<&[u8]> for Value {
    fn from(value: &[u8]) -> Self {
        Value::Bytes(value.to_vec())
    }
}

impl From<[u8; 16]> for Value {
    fn from(value: [u8; 16]) -> Self {
        Value::Uuid(value)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        value.map_or(Value::Nil, Into::into)
    }
}

macro_rules! try_from_value {
    ($t:ty, $expected:literal, $($pat:pat => $out:expr),+) => {
        impl TryFrom<&Value> for $t {
            type Error = ConvertError;

            fn try_from(value: &Value) -> Result<Self, Self::Error> {
                match value {
                    $($pat => Ok($out),)+
                    other => Err(convert_error($expected, other)),
                }
            }
        }

        impl TryFrom<Value> for $t {
            type Error = ConvertError;

            fn try_from(value: Value) -> Result<Self, Self::Error> {
                <$t>::try_from(&value)
            }
        }
    };
}

try_from_value!(bool, "boolean", Value::Bool(v) => *v);
try_from_value!(char, "char", Value::Char(v) => *v);
try_from_value!(i64, "long", Value::Long(v) => *v);
try_from_value!(f32, "float", Value::Float(v) => *v);
try_from_value!(f64, "double", Value::Double(v) => *v);
try_from_value!(Keyword, "keyword", Value::Keyword(v) => v.clone());
try_from_value!(Symbol, "symbol", Value::Symbol(v) => v.clone());
try_from_value!([u8; 16], "uuid", Value::Uuid(v) => *v);

// Payload-carrying extractions move instead of clone-then-drop.
impl TryFrom<&Value> for BigInt {
    type Error = ConvertError;
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::BigInt(v) => Ok(v.clone()),
            other => Err(convert_error("bigint", other)),
        }
    }
}
impl TryFrom<Value> for BigInt {
    type Error = ConvertError;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::BigInt(v) => Ok(v),
            other => Err(convert_error("bigint", &other)),
        }
    }
}
impl TryFrom<&Value> for BigDec {
    type Error = ConvertError;
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::BigDec(v) => Ok((*v).clone()),
            other => Err(convert_error("bigdec", other)),
        }
    }
}
impl TryFrom<Value> for BigDec {
    type Error = ConvertError;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::BigDec(v) => Ok(v),
            other => Err(convert_error("bigdec", &other)),
        }
    }
}
impl TryFrom<&Value> for String {
    type Error = ConvertError;
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::String(v) => Ok(v.clone()),
            other => Err(convert_error("string", other)),
        }
    }
}
impl TryFrom<Value> for String {
    type Error = ConvertError;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::String(v) => Ok(v),
            other => Err(convert_error("string", &other)),
        }
    }
}
impl TryFrom<&Value> for Vec<u8> {
    type Error = ConvertError;
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Bytes(v) => Ok(v.clone()),
            other => Err(convert_error("bytes", other)),
        }
    }
}
impl TryFrom<Value> for Vec<u8> {
    type Error = ConvertError;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Bytes(v) => Ok(v),
            other => Err(convert_error("bytes", &other)),
        }
    }
}
impl TryFrom<&Value> for Datom {
    type Error = ConvertError;
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Datom(d) => Ok((**d).clone()),
            other => Err(convert_error("datom", other)),
        }
    }
}
impl TryFrom<Value> for Datom {
    type Error = ConvertError;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Datom(d) => Ok(*d),
            other => Err(convert_error("datom", &other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nippy::Value as N;

    fn read(value: N) -> Result<Value, ValueError> {
        Value::try_from(value)
    }

    #[test]
    fn primitive_conversions() {
        assert_eq!(Value::from(true), Value::Bool(true));
        assert_eq!(Value::from(7_i8), Value::Long(7));
        assert_eq!(Value::from(7_i32), Value::Long(7));
        assert_eq!(Value::from(7_u32), Value::Long(7));
        assert_eq!(Value::from(1.5_f64), Value::Double(1.5));
        assert_eq!(Value::from(1.5_f32), Value::Float(1.5));
        assert_eq!(Value::from("x"), Value::String("x".to_owned()));
        assert_eq!(Value::from(vec![1_u8, 2]), Value::Bytes(vec![1, 2]));
        assert_eq!(Value::from([3_u8; 16]), Value::Uuid([3; 16]));
        assert_eq!(Value::from(Option::<i64>::None), Value::Nil);
        assert_eq!(i64::try_from(&Value::from(7_i32)).unwrap(), 7);
        assert_eq!(String::try_from(Value::from("x")).unwrap(), "x");
    }

    #[test]
    fn wrong_kind_conversions_fail_without_panicking() {
        let error = Keyword::try_from(&Value::Long(1)).unwrap_err();
        assert_eq!(error.expected, "keyword");
        assert_eq!(error.actual, "long");
        // No numeric coercion across kinds.
        assert!(i64::try_from(&Value::Double(1.0)).is_err());
        assert!(f64::try_from(&Value::Float(1.0)).is_err());
        assert!(String::try_from(&Value::Nil).is_err());
        assert!(Datom::try_from(&Value::Nil).is_err());
    }

    #[test]
    fn named_values_convert() {
        let keyword = Keyword::from("user/name");
        assert_eq!(
            Keyword::try_from(&Value::from(keyword.clone())).unwrap(),
            keyword
        );
        let symbol = Symbol::new("user/name");
        assert_eq!(
            Symbol::try_from(&Value::from(symbol.clone())).unwrap(),
            symbol
        );
        assert_eq!(
            read(N::Symbol("a/b".into())).unwrap(),
            Value::Symbol(Symbol::new("a/b"))
        );
    }

    #[test]
    fn big_integers_are_canonical() {
        let a = BigInt::from_be_bytes(vec![0, 0, 1]).unwrap();
        let b = BigInt::from_be_bytes(vec![1]).unwrap();
        assert_eq!(a, b);
        assert_eq!(
            BigInt::from_be_bytes(vec![0xff, 0xff, 0x80])
                .unwrap()
                .as_be_bytes(),
            [0x80]
        );
        assert_eq!(
            BigInt::from_be_bytes(vec![0, 0x80]).unwrap().as_be_bytes(),
            [0, 0x80]
        );
        assert!(BigInt::from_be_bytes(Vec::new()).is_err());
        for v in [0, 1, -1, 127, 128, -128, -129, i64::MAX, i64::MIN] {
            assert_eq!(BigInt::from(v).to_i64(), Some(v));
        }
        let wide = BigInt::from_be_bytes(vec![1, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap();
        assert_eq!(wide.to_i64(), None);
        // Clojure BigInt and java.math.BigInteger are `=`.
        assert_eq!(
            read(N::BigInt(vec![5])).unwrap(),
            read(N::BigInteger(vec![0, 5])).unwrap()
        );
    }

    #[test]
    fn jvm_values_normalize_when_clojure_equal() {
        assert_eq!(read(N::Byte(-3)).unwrap(), Value::Long(-3));
        assert_eq!(read(N::Short(300)).unwrap(), Value::Long(300));
        assert_eq!(read(N::Integer(1 << 20)).unwrap(), Value::Long(1 << 20));
        assert_eq!(read(N::Char(u16::from(b'a'))).unwrap(), Value::Char('a'));
        assert_eq!(read(N::Date(1_000)).unwrap(), Value::Instant(1_000));
        let one = || N::Long(1);
        for list in [
            N::Seq(vec![one()]),
            N::Queue(vec![one()]),
            N::List(vec![one()]),
        ] {
            assert_eq!(read(list).unwrap(), Value::List(vec![Value::Long(1)]));
        }
        assert_eq!(
            read(N::SortedSet(vec![one()])).unwrap(),
            Value::Set(vec![Value::Long(1)])
        );
        assert_eq!(
            read(N::SortedMap(vec![(one(), one())])).unwrap(),
            Value::Map(vec![(Value::Long(1), Value::Long(1))])
        );
        assert_eq!(
            read(N::MapEntry(Box::new((one(), N::Text("x".into()))))).unwrap(),
            Value::Vector(vec![Value::Long(1), Value::from("x")])
        );
        assert_eq!(
            read(N::Meta {
                metadata: Box::new(N::Map(vec![])),
                value: Box::new(N::Vector(vec![one()])),
            })
            .unwrap(),
            Value::Vector(vec![Value::Long(1)])
        );
        assert_eq!(
            read(N::FloatArray(vec![1.5_f32.to_bits()])).unwrap(),
            Value::Floats(vec![1.5])
        );
    }

    #[test]
    fn spillable_collections_become_plain_ones() {
        let one = || N::Long(1);
        assert_eq!(
            read(N::SpillableVector(vec![one()])).unwrap(),
            Value::Vector(vec![Value::Long(1)])
        );
        let pair = Value::Map(vec![(Value::Long(1), Value::from("x"))]);
        let entry = N::MapEntry(Box::new((one(), N::Text("x".into()))));
        assert_eq!(
            read(N::SpillableMap(Box::new(N::Vector(vec![entry])))).unwrap(),
            pair
        );
        let vector_entry = N::Vector(vec![one(), N::Text("x".into())]);
        assert_eq!(
            read(N::SpillableMap(Box::new(N::Vector(vec![vector_entry])))).unwrap(),
            pair
        );
        assert_eq!(
            read(N::SpillableMap(Box::new(N::Map(vec![(
                one(),
                N::Text("x".into())
            )]))))
            .unwrap(),
            pair
        );
        assert!(read(N::SpillableMap(Box::new(N::Vector(vec![one()])))).is_err());
        assert_eq!(
            read(N::SpillableSet(Box::new(N::Vector(vec![one()])))).unwrap(),
            Value::Set(vec![Value::Long(1)])
        );
    }

    #[test]
    fn datoms_take_any_attribute_and_need_long_tx() {
        let datom = |attribute: N, tx: N| N::Datom {
            entity: 42,
            attribute: Box::new(attribute),
            value: Box::new(N::Integer(7)),
            tx: Box::new(tx),
        };
        assert_eq!(
            read(datom(N::Keyword("user/age".into()), N::Long(9))).unwrap(),
            Value::from(Datom::new(42, "user/age", 7, 9))
        );
        assert_eq!(
            read(datom(N::Long(3), N::Long(9))).unwrap(),
            Value::from(Datom {
                entity: 42,
                attribute: Value::Long(3),
                value: Value::Long(7),
                tx: 9,
            })
        );
        assert!(read(datom(N::Keyword("user/age".into()), N::Null)).is_err());
    }

    #[test]
    fn jvm_object_model_is_refused_by_class() {
        let class = |value: N| match read(value) {
            Err(ValueError::Refused { class }) => class,
            other => panic!("expected refusal, got {other:?}"),
        };
        assert_eq!(class(N::Regex("a+".into())), "java.util.regex.Pattern");
        assert_eq!(class(N::Uri("x:y".into())), "java.net.URI");
        assert_eq!(class(N::SqlDate(0)), "java.sql.Date");
        assert_eq!(
            class(N::Instant {
                seconds: 0,
                nanos: 0
            }),
            "java.time.Instant"
        );
        assert_eq!(class(N::LongArray(vec![1])), "long[]");
        assert_eq!(
            class(N::Record {
                class: "my.Rec".into(),
                fields: Box::new(N::Map(vec![])),
            }),
            "my.Rec"
        );
        assert_eq!(
            class(N::Serializable {
                class: "java.util.Locale".into(),
                bytes: vec![],
            }),
            "java.util.Locale"
        );
        // Refusal propagates out of collections.
        assert_eq!(
            class(N::Vector(vec![N::Long(1), N::Uri("x:y".into())])),
            "java.net.URI"
        );
        assert!(matches!(
            read(N::Char(0xd800)),
            Err(ValueError::Invalid { .. })
        ));
    }

    #[test]
    fn writes_use_one_canonical_encoding() {
        assert_eq!(N::try_from(&Value::Long(1)).unwrap(), N::Long(1));
        assert_eq!(N::try_from(&Value::Instant(5)).unwrap(), N::Date(5));
        assert_eq!(
            N::try_from(&Value::BigInt(BigInt::from(5))).unwrap(),
            N::BigInteger(vec![5])
        );
        assert!(N::try_from(&Value::Char('😀')).is_err());
        assert_eq!(N::try_from(&Value::Char('é')).unwrap(), N::Char(0xe9));
    }

    #[test]
    fn nippy_bytes_round_trip() {
        let value = Value::Map(vec![
            (
                Value::from(Keyword::from("a/b")),
                Value::Vector(vec![Value::Long(1), Value::Nil]),
            ),
            (
                Value::from("s"),
                Value::Set(vec![Value::Double(2.5), Value::Char('z')]),
            ),
            (
                Value::from(Symbol::new("sym")),
                Value::List(vec![
                    Value::Instant(1_700_000_000_000),
                    Value::Uuid([7; 16]),
                    Value::Floats(vec![0.25, -1.0]),
                    Value::BigDec(BigDec {
                        unscaled: BigInt::from(12345),
                        scale: 2,
                    }),
                    Value::Ratio(BigInt::from(1), BigInt::from(3)),
                    Value::Bytes(vec![1, 2, 3]),
                ]),
            ),
            (
                Value::from("datom"),
                Value::from(Datom::new(1, "user/name", "alice", 536_870_913)),
            ),
        ]);
        let bytes = fast_freeze(&value).unwrap();
        assert_eq!(fast_thaw(&bytes).unwrap(), value);
    }

    #[test]
    fn integers_read_back_as_longs() {
        let bytes = nippy::fast_freeze(&N::Vector(vec![N::Integer(3), N::Short(4)])).unwrap();
        assert_eq!(
            fast_thaw(&bytes).unwrap(),
            Value::Vector(vec![Value::Long(3), Value::Long(4)])
        );
    }

    #[test]
    fn schema_types_round_trip_keywords() {
        for kind in [
            SchemaType::Keyword,
            SchemaType::Symbol,
            SchemaType::Text,
            SchemaType::Boolean,
            SchemaType::Long,
            SchemaType::Double,
            SchemaType::Float,
            SchemaType::Ref,
            SchemaType::BigInt,
            SchemaType::BigDec,
            SchemaType::Instant,
            SchemaType::Uuid,
            SchemaType::Bytes,
            SchemaType::Tuple,
            SchemaType::Vec,
            SchemaType::Idoc,
        ] {
            assert_eq!(SchemaType::from_keyword(&kind.keyword()), Some(kind));
        }
        assert_eq!(
            SchemaType::from_keyword(&Keyword::from("db.type/nope")),
            None
        );
    }

    #[test]
    fn custom_descriptors_report_host_support() {
        let name = Keyword::from("my/type");
        assert!(CustomTypeDescriptor::nippy(name.clone()).rust_supported());
        assert!(
            !CustomTypeDescriptor::new(name.clone(), CustomPayload::HostSerialized)
                .rust_supported()
        );
        assert!(!CustomTypeDescriptor::new(name, CustomPayload::HostOrdered).rust_supported());
    }

    #[test]
    fn host_snapshot_transports_only_type_and_payload() {
        let snapshot = Value::Native(":example/item".into(), vec![1, 0, 255]);
        let wire = fast_freeze(&snapshot).unwrap();
        assert_eq!(fast_thaw(&wire).unwrap(), snapshot);
        assert!(read(N::Native(Box::new(N::Null))).is_err());
    }

    #[test]
    fn nippy_edn_fallback_is_read_as_edn() {
        assert_eq!(
            read(N::Reader("#{1 2}".into())).unwrap(),
            Value::Set(vec![Value::Long(1), Value::Long(2)])
        );
        assert!(matches!(
            read(N::Reader("#foo/bar 1".into())),
            Err(ValueError::Invalid { .. })
        ));
        assert!(matches!(
            read(N::Reader("#datalevin/regex \"a\"".into())),
            Err(ValueError::Refused { .. })
        ));
    }

    #[test]
    fn equal_arrays_stay_distinct_in_sets_and_maps() {
        let bytes = || Value::Bytes(vec![1]);
        // The JVM's fast-freeze of a set read from two equal byte arrays.
        let thawed = fast_thaw(&[0x62, 0x82, 7, 1, 1, 7, 1, 1]).unwrap();
        let set = Value::Set(vec![bytes(), bytes()]);
        assert_eq!(thawed, set);
        assert_eq!(fast_thaw(&fast_freeze(&set).unwrap()).unwrap(), set);
        assert_ne!(set, Value::Set(vec![bytes()]));
        assert_eq!(hash_of(&set), hash_of(&Value::Set(vec![bytes(), bytes()])));
        let floats = Value::Map(vec![
            (Value::Floats(vec![1.0]), Value::Long(1)),
            (Value::Floats(vec![1.0]), Value::Long(2)),
        ]);
        assert_eq!(
            map_view(match &floats {
                Value::Map(entries) => entries,
                _ => unreachable!(),
            })
            .len(),
            2
        );
    }

    #[test]
    fn decimals_with_many_trailing_zeros_compare_quickly() {
        let dec = |unscaled: num_bigint::BigInt, scale| {
            Value::BigDec(BigDec {
                unscaled: BigInt::from_num(&unscaled),
                scale,
            })
        };
        let ten = num_bigint::BigInt::from(10);
        let huge = dec(ten.pow(300_000), 0);
        let set = Value::Set(vec![huge.clone(), Value::Long(2), huge.clone()]);
        assert!(
            matches!(distinct_set(vec![huge.clone(), huge.clone()]), Value::Set(v) if v.len() == 1)
        );
        assert_eq!(hash_of(&set), hash_of(&set.clone()));
        let one = dec(num_bigint::BigInt::from(1), -300_000);
        assert_eq!(huge, one);
        assert_eq!(hash_of(&huge), hash_of(&one));
        assert_ne!(huge, dec(num_bigint::BigInt::from(1), -299_999));
        assert_ne!(dec(num_bigint::BigInt::from(-1), -300_000), one);
        assert_eq!(
            dec(num_bigint::BigInt::from(0), 5),
            dec(num_bigint::BigInt::from(0), -7)
        );
        assert_eq!(
            dec(num_bigint::BigInt::from(150), 2),
            dec(num_bigint::BigInt::from(15), 1)
        );
        assert_ne!(
            dec(num_bigint::BigInt::from(1), i32::MIN),
            dec(num_bigint::BigInt::from(1), i32::MAX)
        );
    }

    #[test]
    fn large_and_deep_collections_compare_quickly() {
        let map = |n: i64| Value::Map((0..n).map(|i| (Value::Long(i), Value::Long(-i))).collect());
        let (mut x, y) = (map(50_000), map(50_000));
        assert_eq!(x, y);
        if let Value::Map(entries) = &mut x {
            entries.reverse();
        }
        assert_eq!(x, y);
        let mut set = Value::Set(vec![Value::Long(1)]);
        for _ in 0..128 {
            set = Value::Set(vec![set, Value::Long(2)]);
        }
        assert_eq!(set, set.clone());
        assert_eq!(hash_of(&set), hash_of(&set.clone()));
    }

    #[test]
    fn equality_is_clojure_equality_and_hash_agrees() {
        use std::collections::HashSet;
        let dec = |unscaled: i64, scale| {
            Value::BigDec(BigDec {
                unscaled: BigInt::from(unscaled),
                scale,
            })
        };
        let long_list = Value::List(vec![Value::Long(1)]);
        let equal = [
            (Value::Long(1), Value::BigInt(BigInt::from(1))),
            (Value::Float(1.5), Value::Double(1.5)),
            (Value::Double(0.0), Value::Double(-0.0)),
            // NaNs equate within the same floating type (query-key
            // semantics, doc/query.md numeric aggregate contract).
            (Value::Double(f64::NAN), Value::Double(f64::NAN)),
            (dec(10, 1), dec(100, 2)),
            (dec(0, 3), dec(0, -2)),
            (Value::Vector(vec![Value::Long(1)]), long_list.clone()),
            (
                Value::Set(vec![Value::Long(1), Value::Long(2)]),
                Value::Set(vec![Value::Long(2), Value::Long(1)]),
            ),
            (
                Value::Map(vec![
                    (Value::Long(1), Value::Nil),
                    (Value::Long(2), Value::Nil),
                ]),
                Value::Map(vec![
                    (Value::Long(2), Value::Nil),
                    (Value::Long(1), Value::Nil),
                ]),
            ),
            (
                Value::from(Datom::new(1, "a/b", 2, 3)),
                Value::from(Datom::new(1, "a/b", 2, 4)),
            ),
        ];
        for (a, b) in &equal {
            assert_eq!(a, b);
            assert_eq!(hash_of(a), hash_of(b), "{a:?} {b:?}");
        }
        let unequal = [
            // Cross-type NaNs never equate (same-type rule above).
            (Value::Double(f64::NAN), Value::Float(f32::NAN)),
            (Value::Long(1), Value::Double(1.0)),
            (Value::Long(1), dec(1, 0)),
            (Value::Float(0.1), Value::Double(0.1)),
            (Value::String("a".into()), Value::Char('a')),
            (
                Value::Keyword(Keyword::from("a")),
                Value::Symbol(Symbol::new("a")),
            ),
            (Value::Vector(vec![]), Value::Set(vec![])),
        ];
        for (a, b) in &unequal {
            assert_ne!(a, b);
        }
        let set: HashSet<Value> = equal
            .iter()
            .flat_map(|(a, b)| [a.clone(), b.clone()])
            .collect();
        assert_eq!(set.len(), equal.len());
    }

    #[test]
    fn duplicates_mean_what_clojure_holds() {
        let set = |items: &[i64]| Value::Set(items.iter().map(|v| Value::Long(*v)).collect());
        // #{1 1} holds what #{1} holds; equality is symmetric and agrees
        // with the hash.
        assert_eq!(set(&[1, 1]), set(&[1]));
        assert_eq!(hash_of(&set(&[1, 1])), hash_of(&set(&[1])));
        assert_ne!(set(&[1, 1]), set(&[1, 2]));
        assert_ne!(set(&[1, 2]), set(&[1, 1]));
        assert_eq!(set(&[1, 1, 2]), set(&[1, 2, 2]));
        // A map keeps the first key with the last value.
        let map = |entries: &[(i64, &str)]| {
            Value::Map(
                entries
                    .iter()
                    .map(|(k, v)| (Value::Long(*k), Value::from(*v)))
                    .collect(),
            )
        };
        assert_eq!(map(&[(1, "a"), (1, "b")]), map(&[(1, "b")]));
        assert_ne!(map(&[(1, "a"), (1, "b")]), map(&[(1, "a")]));
        assert_eq!(
            hash_of(&map(&[(1, "a"), (2, "c"), (1, "b")])),
            hash_of(&map(&[(2, "c"), (1, "b")]))
        );
    }

    #[test]
    fn duplicates_collapse_and_ratios_keep_their_form_through_nippy() {
        // As Nippy thaws on the JVM: (into #{} ...) and (into {} ...).
        let set = read(N::Set(vec![N::Integer(1), N::Long(1), N::Long(2)])).unwrap();
        assert!(matches!(&set, Value::Set(items) if items.len() == 2));
        let map = read(N::Map(vec![
            (N::Integer(1), N::Text("a".into())),
            (N::Long(1), N::Text("b".into())),
        ]))
        .unwrap();
        assert_eq!(
            format!("{map:?}"),
            format!("{:?}", Value::Map(vec![(Value::Long(1), Value::from("b"))]))
        );
        let spilled = read(N::SpillableSet(Box::new(N::Vector(vec![
            N::Long(1),
            N::Long(1),
        ]))))
        .unwrap();
        assert!(matches!(&spilled, Value::Set(items) if items.len() == 1));
        // Writing collapses too, so the JVM and Rust read the same value.
        let dup_map = Value::Map(vec![
            (Value::Long(1), Value::from("a")),
            (Value::BigInt(BigInt::from(1)), Value::from("b")),
        ]);
        let again = fast_thaw(&fast_freeze(&dup_map).unwrap()).unwrap();
        assert!(matches!(&again, Value::Map(entries) if entries.len() == 1));
        assert_eq!(again, dup_map);
        // clojure.lang.Ratio keeps the form it was built with.
        for (n, d) in [(2, 4), (1, -2), (3, 1), (1, 0)] {
            let value = Value::Ratio(BigInt::from(n), BigInt::from(d));
            let again = fast_thaw(&fast_freeze(&value).unwrap()).unwrap();
            assert!(
                matches!(&again, Value::Ratio(a, b) if *a == BigInt::from(n) && *b == BigInt::from(d)),
                "{n}/{d}"
            );
        }
        assert_ne!(
            Value::Ratio(BigInt::from(2), BigInt::from(4)),
            Value::Ratio(BigInt::from(1), BigInt::from(2))
        );
        assert_ne!(
            Value::Ratio(BigInt::from(3), BigInt::from(1)),
            Value::Long(3)
        );
    }

    #[test]
    fn ratio_constructor_divides_as_clojure() {
        let ratio = |n: i64, d: i64| Value::ratio(BigInt::from(n), BigInt::from(d));
        assert_eq!(
            ratio(2, -4).unwrap(),
            Value::Ratio(BigInt::from(-1), BigInt::from(2))
        );
        assert_eq!(ratio(6, 3).unwrap(), Value::Long(2));
        assert!(ratio(1, 0).is_err());
        let whole = Value::ratio(BigInt::from(i64::MIN), BigInt::from(-1)).unwrap();
        assert!(matches!(whole, Value::BigInt(_)));
    }
}

#[cfg(test)]
mod float_contract_tests {
    use super::*;

    #[test]
    fn numeric_equality_matches_shared_contract() {
        // Cross-type promotion equates numerically equal values.
        assert_eq!(Value::Float(1.5), Value::Double(1.5));
        assert_eq!(Value::from(1.5_f32), Value::from(1.5_f64));
        // Signed zeros compare equal (JVM `=` and hash both say 0).
        assert_eq!(Value::Double(0.0), Value::Double(-0.0));
        assert_eq!(Value::Float(0.0), Value::Float(-0.0));
        assert_eq!(hash_of(&Value::Double(-0.0)), hash_of(&Value::Double(0.0)));
        // NaNs equate only within the same floating type (query keys).
        assert_eq!(Value::Double(f64::NAN), Value::Double(f64::NAN));
        assert_eq!(Value::Float(f32::NAN), Value::Float(f32::NAN));
        assert_ne!(Value::Float(f32::NAN), Value::Double(f64::NAN));
        assert_ne!(Value::Double(f64::NAN), Value::Double(1.0));
        // NaN payloads are immaterial for eq/hash within a type.
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0xfff8_0000_0000_0000);
        assert_eq!(Value::Double(nan_a), Value::Double(nan_b));
        assert_eq!(
            hash_of(&Value::Double(nan_a)),
            hash_of(&Value::Double(nan_b))
        );
        // Hash consistency: equal values hash equally.
        assert_eq!(hash_of(&Value::Float(1.5)), hash_of(&Value::Double(1.5)));
        assert_eq!(
            hash_of(&Value::Float(f32::NAN)),
            hash_of(&Value::Float(f32::NAN))
        );
    }
}

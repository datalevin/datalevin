//! Range and list reads over a remote KV store.

use crate::{
    Error, ErrorKind, Keyword, KvDatabase, KvTransaction, Result, Value, check_dbi_name,
    client_request, to_nippy,
};
use datalevin_client::Client;
use datalevin_codec::nippy::Value as NippyValue;
use std::ops::{Bound, RangeBounds};

/// Keys a `get_values` round trip carries, the JVM's wire batch size.
const KEY_BATCH: usize = 1000;

/// A range of keys, or of list values, with a direction. Build one from
/// a Rust range, or from the JVM's form (`[:closed 1 5]`) with
/// `try_from`:
///
/// ```
/// use datalevin::{KvRange, Value};
/// let up = KvRange::new(Value::Long(1)..=Value::Long(5));
/// let down = up.clone().backward();
/// assert_eq!(KvRange::try_from(&down.form()), Ok(down));
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct KvRange {
    low: Bound<Value>,
    high: Bound<Value>,
    backward: bool,
}

impl KvRange {
    pub fn new(bounds: impl RangeBounds<Value>) -> Self {
        Self {
            low: bounds.start_bound().cloned(),
            high: bounds.end_bound().cloned(),
            backward: false,
        }
    }

    pub fn all() -> Self {
        Self::new(..)
    }

    /// The single key `key`, which in a list DBI may hold many values.
    pub fn only(key: impl Into<Value>) -> Self {
        let key = key.into();
        Self::new(key.clone()..=key)
    }

    /// The same keys, read from the high end to the low end.
    pub fn backward(mut self) -> Self {
        self.backward = true;
        self
    }

    /// The JVM's range vector. A backward one names its high key first.
    pub fn form(&self) -> Value {
        use Bound::{Excluded, Included, Unbounded};
        let (start, stop) = if self.backward {
            (&self.high, &self.low)
        } else {
            (&self.low, &self.high)
        };
        let (name, keys) = match (&self.low, &self.high) {
            (Unbounded, Unbounded) => ("all", vec![]),
            (Included(k), Unbounded) => ("at-least", vec![k]),
            (Excluded(k), Unbounded) => ("greater-than", vec![k]),
            (Unbounded, Included(k)) => ("at-most", vec![k]),
            (Unbounded, Excluded(k)) => ("less-than", vec![k]),
            _ => match (start, stop) {
                (Included(a), Included(b)) => ("closed", vec![a, b]),
                (Included(a), Excluded(b)) => ("closed-open", vec![a, b]),
                (Excluded(a), Included(b)) => ("open-closed", vec![a, b]),
                (Excluded(a), Excluded(b)) => ("open", vec![a, b]),
                _ => unreachable!("one-sided ranges are matched above"),
            },
        };
        let name = format!("{name}{}", if self.backward { "-back" } else { "" });
        let mut form = vec![Value::Keyword(Keyword::from(name.as_str()))];
        form.extend(keys.into_iter().cloned());
        Value::Vector(form)
    }

    /// Continue a read from `key`, which has been seen.
    fn resume_at(&mut self, key: Value) {
        if self.backward {
            self.high = Bound::Included(key);
        } else {
            self.low = Bound::Included(key);
        }
    }
}

impl TryFrom<&Value> for KvRange {
    type Error = Error;

    fn try_from(form: &Value) -> Result<Self> {
        use Bound::{Excluded, Included, Unbounded};
        let unknown = || {
            let message = format!(
                "Unknown range type{}",
                datalevin_codec::edn::write_string(form)
            );
            Error::new(ErrorKind::Protocol(message.clone()), message)
        };
        let (Value::Vector(items) | Value::List(items)) = form else {
            return Err(unknown());
        };
        let Some((Value::Keyword(name), keys)) = items.split_first() else {
            return Err(unknown());
        };
        let name: &str = name.as_ref();
        let base = name.strip_suffix("-back");
        let backward = base.is_some();
        let key = |i: usize| keys.get(i).cloned().unwrap_or(Value::Nil);
        let ordered = |start, stop| {
            if backward {
                (stop, start)
            } else {
                (start, stop)
            }
        };
        let (low, high) = match base.unwrap_or(name) {
            "all" => (Unbounded, Unbounded),
            "at-least" => (Included(key(0)), Unbounded),
            "greater-than" => (Excluded(key(0)), Unbounded),
            "at-most" => (Unbounded, Included(key(0))),
            "less-than" => (Unbounded, Excluded(key(0))),
            "closed" => ordered(Included(key(0)), Included(key(1))),
            "closed-open" => ordered(Included(key(0)), Excluded(key(1))),
            "open-closed" => ordered(Excluded(key(0)), Included(key(1))),
            "open" => ordered(Excluded(key(0)), Excluded(key(1))),
            _ => return Err(unknown()),
        };
        Ok(Self {
            low,
            high,
            backward,
        })
    }
}

/// Reads on one store, outside or inside an explicit transaction.
#[derive(Clone, Copy)]
struct Reader<'a> {
    client: &'a Client,
    db: &'a str,
    writing: bool,
}

impl Reader<'_> {
    fn call(&self, op: &str, dbi: &str, args: &[&Value]) -> Result<Value> {
        check_dbi_name(dbi)?;
        let mut wire = vec![NippyValue::Text(dbi.to_string())];
        for arg in args {
            wire.push(to_nippy(arg)?);
        }
        let req = client_request(op, self.db, Some(NippyValue::Vector(wire))).writing(self.writing);
        self.client.call(&req).map_err(Error::from)
    }

    fn first_n(
        &self,
        dbi: &str,
        n: usize,
        range: &KvRange,
        k_type: &Value,
        v_type: &Value,
    ) -> Result<Vec<(Value, Value)>> {
        pairs(self.call(
            "get-first-n",
            dbi,
            &[
                &count_arg(n),
                &range.form(),
                k_type,
                v_type,
                &Value::Bool(false),
            ],
        )?)
    }

    fn get_values(
        &self,
        dbi: &str,
        keys: &[Value],
        k_type: &Value,
        v_type: &Value,
    ) -> Result<Vec<Option<Value>>> {
        check_dbi_name(dbi)?;
        let mut values = Vec::with_capacity(keys.len());
        for batch in keys.chunks(KEY_BATCH) {
            let calls = batch
                .iter()
                .map(|key| {
                    Ok(NippyValue::Vector(vec![
                        NippyValue::Keyword(Keyword::from("get-value")),
                        NippyValue::Text(dbi.to_string()),
                        to_nippy(key)?,
                        to_nippy(k_type)?,
                        to_nippy(v_type)?,
                        NippyValue::Bool(true),
                    ]))
                })
                .collect::<Result<_>>()?;
            let args = NippyValue::Vector(vec![NippyValue::Vector(calls)]);
            let req = client_request("batch-kv", self.db, Some(args)).writing(self.writing);
            let found = items(self.client.call(&req).map_err(Error::from)?)?;
            if found.len() != batch.len() {
                return Err(unexpected("batch-kv", &Value::Vector(found)));
            }
            values.extend(found.into_iter().map(|value| match value {
                Value::Nil => None,
                value => Some(value),
            }));
        }
        Ok(values)
    }
}

/// Iterator over a key range, fetching a page at a time. Returned by
/// `range_iter`.
///
/// Each page is its own read, so writes made during the iteration can
/// show up in later pages. Use a transaction's `range_iter`, or `range`,
/// when the whole range must come from one snapshot.
pub struct RangeIter<'a> {
    reader: Reader<'a>,
    dbi: String,
    range: KvRange,
    k_type: Value,
    v_type: Value,
    batch_size: usize,
    page: std::vec::IntoIter<(Value, Value)>,
    /// The last pair read, and how many pairs with its key came before
    /// it, itself included. A list DBI repeats a key for each value.
    last: Option<((Value, Value), usize)>,
    done: bool,
}

impl RangeIter<'_> {
    /// Pairs to return from each round trip; 100 unless set.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size.max(1);
        self
    }

    fn fetch(&mut self) -> Result<()> {
        // A later page starts at the last key read, so it repeats that
        // key's pairs. Ask for that many more, then drop them.
        let seen = self.last.as_ref().map_or(0, |(_, seen)| *seen);
        let n = seen.saturating_add(self.batch_size);
        let mut page =
            self.reader
                .first_n(&self.dbi, n, &self.range, &self.k_type, &self.v_type)?;
        self.done = page.len() < n;
        let read = match &self.last {
            None => 0,
            Some((last, seen)) => already_read(&page, last, *seen),
        };
        if let Some(pair) = page.last() {
            let same_key = page.iter().rev().take_while(|p| p.0 == pair.0).count();
            self.last = Some((pair.clone(), same_key));
            self.range.resume_at(pair.0.clone());
        }
        self.page = page.split_off(read).into_iter();
        Ok(())
    }
}

/// How many leading pairs of a page were in the page before, which
/// ended at `last`, the `seen`th pair of its key. The pairs move when
/// another writer changes the key's list between pages, so look for
/// `last` itself when it is not where it was.
fn already_read(page: &[(Value, Value)], last: &(Value, Value), seen: usize) -> usize {
    if page.get(seen - 1) == Some(last) {
        return seen;
    }
    let same_key = page.iter().take_while(|pair| pair.0 == last.0).count();
    match page[..same_key].iter().position(|pair| pair == last) {
        Some(at) => at + 1,
        None => same_key.min(seen - 1),
    }
}

impl Iterator for RangeIter<'_> {
    type Item = Result<(Value, Value)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(pair) = self.page.next() {
                return Some(Ok(pair));
            }
            if self.done {
                return None;
            }
            if let Err(error) = self.fetch() {
                self.done = true;
                return Some(Err(error));
            }
        }
    }
}

fn count_arg(n: usize) -> Value {
    Value::Long(i64::try_from(n).unwrap_or(i64::MAX))
}

fn unexpected(op: &str, value: &Value) -> Error {
    Error::new(
        ErrorKind::Protocol(format!("unexpected {op} result {value:?}")),
        format!("Unexpected {op} result"),
    )
}

fn items(value: Value) -> Result<Vec<Value>> {
    match value {
        Value::Nil => Ok(Vec::new()),
        Value::Vector(items) | Value::List(items) => Ok(items),
        other => Err(unexpected("range", &other)),
    }
}

fn pair(value: Value) -> Result<(Value, Value)> {
    match value {
        Value::Vector(items) | Value::List(items) if items.len() == 2 => {
            let mut items = items.into_iter();
            match (items.next(), items.next()) {
                (Some(key), Some(value)) => Ok((key, value)),
                _ => unreachable!("length checked above"),
            }
        }
        other => Err(unexpected("range", &other)),
    }
}

fn pairs(value: Value) -> Result<Vec<(Value, Value)>> {
    items(value)?.into_iter().map(pair).collect()
}

fn count(op: &str, value: Value) -> Result<u64> {
    match value {
        Value::Long(n) if n >= 0 => Ok(n as u64),
        Value::Nil => Ok(0),
        other => Err(unexpected(op, &other)),
    }
}

fn data_type() -> Value {
    Value::Keyword(Keyword::from("data"))
}

/// One `:put-list` or `:del-list` transaction.
fn list_tx(
    op: &str,
    dbi: &str,
    key: &Value,
    values: &[Value],
    k_type: &Value,
    v_type: &Value,
) -> Result<Value> {
    check_dbi_name(dbi)?;
    Ok(Value::Vector(vec![Value::Vector(vec![
        Value::Keyword(Keyword::from(op)),
        Value::from(dbi),
        key.clone(),
        Value::Vector(values.to_vec()),
        k_type.clone(),
        v_type.clone(),
    ])]))
}

macro_rules! range_reads {
    ($store:ty) => {
        /// Range, rank and list operations. `k_type` and `v_type` are the
        /// storage types of the DBI's keys and values, such as `:long`,
        /// `:string` or `:data`.
        impl $store {
            /// Read several keys, in order; an absent key gives `None`.
            pub fn get_values(
                &self,
                dbi: &str,
                keys: &[Value],
                k_type: &Value,
                v_type: &Value,
            ) -> Result<Vec<Option<Value>>> {
                self.reader()?.get_values(dbi, keys, k_type, v_type)
            }

            /// Every pair in a key range, as one read.
            pub fn range(
                &self,
                dbi: &str,
                range: &KvRange,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<Vec<(Value, Value)>> {
                pairs(self.reader()?.call(
                    "get-range",
                    dbi,
                    &[&range.form(), k_type, v_type, &Value::Bool(false)],
                )?)
            }

            /// Iterate over a key range without holding it in memory.
            pub fn range_iter(
                &self,
                dbi: &str,
                range: KvRange,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<RangeIter<'_>> {
                check_dbi_name(dbi)?;
                Ok(RangeIter {
                    reader: self.reader()?,
                    dbi: dbi.to_string(),
                    range,
                    k_type: k_type.clone(),
                    v_type: v_type.clone(),
                    batch_size: 100,
                    page: Vec::new().into_iter(),
                    last: None,
                    done: false,
                })
            }

            /// At most `n` pairs from the start of a key range.
            pub fn first_n(
                &self,
                dbi: &str,
                n: usize,
                range: &KvRange,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<Vec<(Value, Value)>> {
                self.reader()?.first_n(dbi, n, range, k_type, v_type)
            }

            /// Keys in a range, without reading values. A list DBI
            /// gives each key once.
            pub fn key_range(
                &self,
                dbi: &str,
                range: &KvRange,
                k_type: &Value,
            ) -> Result<Vec<Value>> {
                items(
                    self.reader()?
                        .call("key-range", dbi, &[&range.form(), k_type])?,
                )
            }

            /// Number of keys in a range.
            pub fn key_range_count(
                &self,
                dbi: &str,
                range: &KvRange,
                k_type: &Value,
            ) -> Result<u64> {
                let op = "key-range-count";
                count(op, self.reader()?.call(op, dbi, &[&range.form(), k_type])?)
            }

            /// Number of pairs in a key range.
            pub fn range_count(&self, dbi: &str, range: &KvRange, k_type: &Value) -> Result<u64> {
                let op = "range-count";
                count(op, self.reader()?.call(op, dbi, &[&range.form(), k_type])?)
            }

            /// Position of a key in key order, from 0.
            pub fn rank(&self, dbi: &str, key: &Value, k_type: &Value) -> Result<Option<u64>> {
                match self.reader()?.call("get-rank", dbi, &[key, k_type])? {
                    Value::Nil => Ok(None),
                    rank => count("get-rank", rank).map(Some),
                }
            }

            /// The pair at a position in key order, from 0.
            pub fn by_rank(
                &self,
                dbi: &str,
                rank: u64,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<Option<(Value, Value)>> {
                let rank = Value::Long(i64::try_from(rank).unwrap_or(i64::MAX));
                let args = [&rank, k_type, v_type, &Value::Bool(false)];
                match self.reader()?.call("get-by-rank", dbi, &args)? {
                    Value::Nil => Ok(None),
                    found => pair(found).map(Some),
                }
            }

            /// Add values to a key of a list DBI. A value the key
            /// already has is kept once.
            pub fn put_list_items(
                &self,
                dbi: &str,
                key: &Value,
                values: &[Value],
                k_type: &Value,
                v_type: &Value,
            ) -> Result<()> {
                let tx = list_tx("put-list", dbi, key, values, k_type, v_type)?;
                self.transact(None, &tx, &data_type(), &data_type())?;
                Ok(())
            }

            /// Remove values from a key of a list DBI.
            pub fn del_list_items(
                &self,
                dbi: &str,
                key: &Value,
                values: &[Value],
                k_type: &Value,
                v_type: &Value,
            ) -> Result<()> {
                let tx = list_tx("del-list", dbi, key, values, k_type, v_type)?;
                self.transact(None, &tx, &data_type(), &data_type())?;
                Ok(())
            }

            /// Every value of one key in a list DBI, in order.
            pub fn list(
                &self,
                dbi: &str,
                key: &Value,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<Vec<Value>> {
                items(
                    self.reader()?
                        .call("get-list", dbi, &[key, k_type, v_type])?,
                )
            }

            /// Number of values of one key in a list DBI.
            pub fn list_count(&self, dbi: &str, key: &Value, k_type: &Value) -> Result<u64> {
                let op = "list-count";
                count(op, self.reader()?.call(op, dbi, &[key, k_type])?)
            }

            /// Whether a key of a list DBI has a value.
            pub fn in_list(
                &self,
                dbi: &str,
                key: &Value,
                value: &Value,
                k_type: &Value,
                v_type: &Value,
            ) -> Result<bool> {
                let args = [key, value, k_type, v_type];
                let found = self.reader()?.call("in-list?", dbi, &args)?;
                Ok(!matches!(found, Value::Nil | Value::Bool(false)))
            }

            /// Pairs of a list DBI in a key range, with values in
            /// another range.
            pub fn list_range(
                &self,
                dbi: &str,
                k_range: &KvRange,
                k_type: &Value,
                v_range: &KvRange,
                v_type: &Value,
            ) -> Result<Vec<(Value, Value)>> {
                let (k_range, v_range) = (k_range.form(), v_range.form());
                let args = [&k_range, k_type, &v_range, v_type];
                pairs(self.reader()?.call("list-range", dbi, &args)?)
            }

            /// At most `n` pairs from the start of a `list_range`.
            pub fn list_range_first_n(
                &self,
                dbi: &str,
                n: usize,
                k_range: &KvRange,
                k_type: &Value,
                v_range: &KvRange,
                v_type: &Value,
            ) -> Result<Vec<(Value, Value)>> {
                let (n, k_range, v_range) = (count_arg(n), k_range.form(), v_range.form());
                let args = [&n, &k_range, k_type, &v_range, v_type];
                pairs(self.reader()?.call("list-range-first-n", dbi, &args)?)
            }

            /// Number of pairs in a DBI.
            pub fn entries(&self, dbi: &str) -> Result<u64> {
                count("entries", self.reader()?.call("entries", dbi, &[])?)
            }
        }
    };
}

range_reads!(KvDatabase);
range_reads!(KvTransaction);

impl KvDatabase {
    fn reader(&self) -> Result<Reader<'_>> {
        Ok(Reader {
            client: self.conn.client()?,
            db: &self.name,
            writing: false,
        })
    }
}

impl KvTransaction {
    fn reader(&self) -> Result<Reader<'_>> {
        Ok(Reader {
            client: &self.client,
            db: &self.store.name,
            writing: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_forms_round_trip() {
        for form in [
            "[:all]",
            "[:at-least 1]",
            "[:greater-than 1]",
            "[:at-most 1]",
            "[:less-than 1]",
            "[:closed 1 2]",
            "[:closed-open 1 2]",
            "[:open-closed 1 2]",
            "[:open 1 2]",
            "[:all-back]",
            "[:at-least-back 1]",
            "[:greater-than-back 1]",
            "[:at-most-back 1]",
            "[:less-than-back 1]",
            "[:closed-back 2 1]",
            "[:closed-open-back 2 1]",
            "[:open-closed-back 2 1]",
            "[:open-back 2 1]",
        ] {
            let form = datalevin_codec::edn::read_string(form).expect("edn");
            assert_eq!(KvRange::try_from(&form).expect("range").form(), form);
        }
        // A backward range starts at its high key.
        let form = datalevin_codec::edn::read_string("[:closed-open-back 5 2]").expect("edn");
        let range = KvRange::try_from(&form).expect("range");
        assert_eq!(range.low, Bound::Excluded(Value::Long(2)));
        assert_eq!(range.high, Bound::Included(Value::Long(5)));
        assert!(KvRange::try_from(&Value::Vector(vec![])).is_err());
    }

    #[test]
    fn a_page_drops_what_the_one_before_returned() {
        let page = |values: &[i64]| -> Vec<(Value, Value)> {
            values
                .iter()
                .map(|v| (Value::Long(1), Value::Long(*v)))
                .collect()
        };
        let last = (Value::Long(1), Value::Long(3));
        assert_eq!(already_read(&page(&[1, 2, 3, 4]), &last, 3), 3);
        // Another writer added 0, removed 1, or removed 3 itself.
        assert_eq!(already_read(&page(&[0, 1, 2, 3, 4]), &last, 3), 4);
        assert_eq!(already_read(&page(&[2, 3, 4]), &last, 3), 2);
        assert_eq!(already_read(&page(&[1, 2, 4]), &last, 3), 2);
    }
}

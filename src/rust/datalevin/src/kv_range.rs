//! Range and list reads over a remote KV store.

use crate::{
    Error, ErrorKind, Keyword, KvDatabase, KvTransaction, KvTransactionView,
    Result, Value, check_dbi_name, client_request, to_nippy,
};
use datalevin_client::Client;
use datalevin_codec::nippy::Value as NippyValue;
use std::cell::OnceCell;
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
        let (name, keys) = range_parts(&self.low, &self.high, self.backward);
        let mut form = vec![Value::Keyword(Keyword::from(name.as_str()))];
        form.extend(keys.into_iter().cloned());
        Value::Vector(form)
    }
}

/// The type name and keys of the JVM's range vector.
fn range_parts<'a, K>(
    low: &'a Bound<K>,
    high: &'a Bound<K>,
    backward: bool,
) -> (String, Vec<&'a K>) {
    use Bound::{Excluded, Included, Unbounded};
    let (start, stop) = if backward { (high, low) } else { (low, high) };
    let (name, keys) = match (low, high) {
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
    let suffix = if backward { "-back" } else { "" };
    (format!("{name}{suffix}"), keys)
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

    /// `call`, with a result and arguments in their exact wire types.
    fn call_wire(&self, op: &str, args: Vec<NippyValue>) -> Result<NippyValue> {
        let req = client_request(op, self.db, Some(NippyValue::Vector(args))).writing(self.writing);
        match self.client.request(&req)? {
            datalevin_client::Response::Complete(value) => Ok(value),
            datalevin_client::Response::Error(error) => Err(error.into()),
            other => Err(unexpected(op, &other)),
        }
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
///
/// Pages stay in wire form until each pair is returned. A `Value` does
/// not say which integer type a JVM key has, and `:data` keys of
/// different types sort apart, so a page that started at a key converted
/// to a `Value` and back would start in the wrong place.
pub struct RangeIter<'a> {
    reader: Reader<'a>,
    dbi: String,
    low: Bound<NippyValue>,
    high: Bound<NippyValue>,
    backward: bool,
    k_type: NippyValue,
    v_type: NippyValue,
    batch_size: usize,
    page: std::vec::IntoIter<WirePair>,
    next: NextPage,
    /// What `positions_tie` found.
    tie: OnceCell<bool>,
}

type WirePair = (NippyValue, NippyValue);

/// What to read when the current page runs out.
enum NextPage {
    /// Keys between `low` and `high`, which exclude the keys read.
    Keys,
    /// The physical position after a page from a custom DBI.
    Position(NippyValue),
    /// The rest of a list: this key's values after this one.
    Values(WirePair),
    /// The rest of a list whose values are ignored: this many more
    /// pairs, all the same.
    Repeats(WirePair, u64),
    Done,
}

impl RangeIter<'_> {
    /// Pairs to return from each round trip; 100 unless set.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size.max(1);
        self
    }

    fn fetch(&mut self) -> Result<()> {
        // An error leaves nothing to resume.
        let page = match std::mem::replace(&mut self.next, NextPage::Done) {
            NextPage::Done => return Ok(()),
            NextPage::Keys => self.key_page()?,
            NextPage::Position(position) => self.custom_page(position)?,
            NextPage::Values(last) => self.value_page(last)?,
            NextPage::Repeats(pair, left) => self.repeat_page(pair, left),
        };
        self.page = page.into_iter();
        Ok(())
    }

    /// Read one pair more than a page holds. It shows whether the last
    /// key of the page has more values, which only a list DBI can have.
    fn key_page(&mut self) -> Result<Vec<WirePair>> {
        let mut page = self.first_pairs(self.page_limit())?;
        if let (Some((key, _)), Bound::Excluded(bound)) = (page.first(), self.start()) {
            check_progress(key, bound)?;
        }
        let Some((extra, _)) = page.get(self.batch_size) else {
            return Ok(page);
        };
        if self.positions_tie()? {
            // Start at the original bounds to get a physical position.
            // None of the probe's rows have been returned to the caller.
            return self.custom_page(NippyValue::Null);
        }
        let last = page[self.batch_size - 1].clone();
        self.next = if *extra != last.0 {
            self.skip_key(last.0);
            NextPage::Keys
        } else if self.v_type == NippyValue::Keyword(Keyword::from("ignore")) {
            let read = page[..self.batch_size]
                .iter()
                .rev()
                .take_while(|pair| pair.0 == last.0)
                .count() as u64;
            let count = self.reader.call_wire(
                "list-count",
                vec![
                    NippyValue::Text(self.dbi.clone()),
                    last.0.clone(),
                    self.k_type.clone(),
                ],
            )?;
            let count = count_result("list-count", Value::try_from(count)?)?;
            NextPage::Repeats(last, count.saturating_sub(read))
        } else {
            NextPage::Values(last)
        };
        page.truncate(self.batch_size);
        Ok(page)
    }

    fn custom_page(&mut self, position: NippyValue) -> Result<Vec<WirePair>> {
        const OP: &str = "custom-range-page";
        let page = self.reader.call_wire(
            OP,
            vec![
                NippyValue::Text(self.dbi.clone()),
                NippyValue::Long(i64::try_from(self.batch_size).unwrap_or(i64::MAX)),
                wire_range(&self.low, &self.high, self.backward),
                self.k_type.clone(),
                self.v_type.clone(),
                position.clone(),
            ],
        )?;
        let [pairs, next] =
            <[_; 2]>::try_from(wire_items(page)?).map_err(|items| unexpected(OP, &items))?;
        let pairs = wire_pairs(pairs)?;
        if next != NippyValue::Null {
            if pairs.is_empty() || next == position {
                return Err(unexpected(OP, &next));
            }
            self.next = NextPage::Position(next);
        }
        Ok(pairs)
    }

    fn first_pairs(&self, limit: NippyValue) -> Result<Vec<WirePair>> {
        wire_pairs(self.reader.call_wire(
            "get-first-n",
            vec![
                NippyValue::Text(self.dbi.clone()),
                limit,
                wire_range(&self.low, &self.high, self.backward),
                self.k_type.clone(),
                self.v_type.clone(),
                NippyValue::Bool(false),
            ],
        )?)
    }

    /// Whether different pairs of the DBI can have the same place in a
    /// range. Custom types are ordered by what their order function
    /// returns, so a range after one item also leaves out the others
    /// that it returns the same for.
    fn positions_tie(&self) -> Result<bool> {
        if let Some(tie) = self.tie.get() {
            return Ok(*tie);
        }
        let keyword = |name: &str| NippyValue::Keyword(Keyword::from(name));
        let options = self.reader.call_wire(
            "get-value",
            vec![
                NippyValue::Text("datalevin/kv-info".into()),
                NippyValue::Vector(vec![keyword("dbis"), NippyValue::Text(self.dbi.clone())]),
                NippyValue::Vector(vec![keyword("keyword"), keyword("string")]),
                keyword("data"),
                NippyValue::Bool(true),
            ],
        )?;
        let options = match Value::try_from(options)? {
            Value::Map(options) => options,
            _ => Vec::new(),
        };
        let option = |name: &str| {
            let name = Value::Keyword(Keyword::from(name));
            options
                .iter()
                .find(|(key, value)| *key == name && *value != Value::Nil)
                .map(|(_, value)| value)
        };
        let list = match option("flags") {
            Some(Value::Set(flags) | Value::Vector(flags) | Value::List(flags)) => {
                flags.contains(&Value::Keyword(Keyword::from("dupsort")))
            }
            _ => false,
        };
        let tie = option("key-type").is_some() || (list && option("value-type").is_some());
        Ok(*self.tie.get_or_init(|| tie))
    }

    fn value_page(&mut self, (key, value): WirePair) -> Result<Vec<WirePair>> {
        let only_key = Bound::Included(key.clone());
        let after = Bound::Excluded(value);
        let mut page = wire_pairs(self.reader.call_wire(
            "list-range-first-n",
            vec![
                NippyValue::Text(self.dbi.clone()),
                self.page_limit(),
                wire_range(&only_key, &only_key, false),
                self.k_type.clone(),
                // A key's values ascend in a backward range too.
                wire_range(&after, &Bound::Unbounded, false),
                self.v_type.clone(),
            ],
        )?)?;
        if let (Some((_, first)), Bound::Excluded(last)) = (page.first(), &after) {
            check_progress(first, last)?;
        }
        self.next = if page.len() > self.batch_size {
            page.truncate(self.batch_size);
            NextPage::Values(page[self.batch_size - 1].clone())
        } else {
            self.skip_key(key);
            NextPage::Keys
        };
        Ok(page)
    }

    fn repeat_page(&mut self, pair: WirePair, left: u64) -> Vec<WirePair> {
        let size = usize::try_from(left).map_or(self.batch_size, |left| left.min(self.batch_size));
        let page = vec![pair.clone(); size];
        let left = left - size as u64;
        self.next = if left > 0 {
            NextPage::Repeats(pair, left)
        } else {
            self.skip_key(pair.0);
            NextPage::Keys
        };
        page
    }

    /// A page and one pair of lookahead.
    fn page_limit(&self) -> NippyValue {
        let limit = self.batch_size.saturating_add(1);
        NippyValue::Long(i64::try_from(limit).unwrap_or(i64::MAX))
    }

    /// The bound the next page of keys starts from.
    fn start(&self) -> &Bound<NippyValue> {
        if self.backward { &self.high } else { &self.low }
    }

    fn skip_key(&mut self, key: NippyValue) {
        if self.backward {
            self.high = Bound::Excluded(key);
        } else {
            self.low = Bound::Excluded(key);
        }
    }
}

/// A page starts after `last`. Reading it again means the server stored
/// it in a form that this one does not encode to, and paging on could
/// skip pairs or never end.
fn check_progress(first: &NippyValue, last: &NippyValue) -> Result<()> {
    if first != last {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::Protocol(format!("range did not move past {last:?}")),
        "Unable to page over this range; read it with range instead",
    ))
}

fn wire_range(low: &Bound<NippyValue>, high: &Bound<NippyValue>, backward: bool) -> NippyValue {
    let (name, keys) = range_parts(low, high, backward);
    let mut range = vec![NippyValue::Keyword(Keyword::from(name.as_str()))];
    range.extend(keys.into_iter().cloned());
    NippyValue::Vector(range)
}

impl Iterator for RangeIter<'_> {
    type Item = Result<(Value, Value)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((key, value)) = self.page.next() {
                let decode = |value| Value::try_from(value).map_err(Error::from);
                return Some(decode(key).and_then(|key| Ok((key, decode(value)?))));
            }
            if matches!(self.next, NextPage::Done) {
                return None;
            }
            if let Err(error) = self.fetch() {
                return Some(Err(error));
            }
        }
    }
}

fn wire_bound(bound: Bound<Value>) -> Result<Bound<NippyValue>> {
    Ok(match bound {
        Bound::Included(key) => Bound::Included(to_nippy(&key)?),
        Bound::Excluded(key) => Bound::Excluded(to_nippy(&key)?),
        Bound::Unbounded => Bound::Unbounded,
    })
}

fn count_arg(n: usize) -> Value {
    Value::Long(i64::try_from(n).unwrap_or(i64::MAX))
}

fn unexpected(op: &str, value: &impl std::fmt::Debug) -> Error {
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

fn wire_items(value: NippyValue) -> Result<Vec<NippyValue>> {
    use NippyValue::{List, MapEntry, Null, Seq, SpillableVector, Vector};
    match value {
        Null => Ok(Vec::new()),
        Vector(items) | SpillableVector(items) | List(items) | Seq(items) => Ok(items),
        MapEntry(pair) => Ok(vec![pair.0, pair.1]),
        other => Err(unexpected("range", &other)),
    }
}

fn wire_pairs(value: NippyValue) -> Result<Vec<WirePair>> {
    wire_items(value)?
        .into_iter()
        .map(|item| {
            <[NippyValue; 2]>::try_from(wire_items(item)?)
                .map(|[key, value]| (key, value))
                .map_err(|items| unexpected("range", &items))
        })
        .collect()
}

fn pairs(value: Value) -> Result<Vec<(Value, Value)>> {
    items(value)?.into_iter().map(pair).collect()
}

fn count_result(op: &str, value: Value) -> Result<u64> {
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
                    low: wire_bound(range.low)?,
                    high: wire_bound(range.high)?,
                    backward: range.backward,
                    k_type: to_nippy(k_type)?,
                    v_type: to_nippy(v_type)?,
                    batch_size: 100,
                    page: Vec::new().into_iter(),
                    next: NextPage::Keys,
                    tie: OnceCell::new(),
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
                count_result(op, self.reader()?.call(op, dbi, &[&range.form(), k_type])?)
            }

            /// Number of pairs in a key range.
            pub fn range_count(&self, dbi: &str, range: &KvRange, k_type: &Value) -> Result<u64> {
                let op = "range-count";
                count_result(op, self.reader()?.call(op, dbi, &[&range.form(), k_type])?)
            }

            /// Position of a key in key order, from 0.
            pub fn rank(&self, dbi: &str, key: &Value, k_type: &Value) -> Result<Option<u64>> {
                match self.reader()?.call("get-rank", dbi, &[key, k_type])? {
                    Value::Nil => Ok(None),
                    rank => count_result("get-rank", rank).map(Some),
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
                count_result(op, self.reader()?.call(op, dbi, &[key, k_type])?)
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

        }
    };
}

range_reads!(KvDatabase);
range_reads!(KvTransaction);

impl KvTransaction {
    pub fn entries(&self, dbi: &str) -> Result<u64> {
        count_result("entries", self.reader()?.call("entries", dbi, &[])?)
    }
}

impl KvDatabase {
    pub fn entries(&self, dbi: &str) -> Result<u64> {
        #[cfg(feature = "graal")]
        if let Some(db) = &self.local {
            check_dbi_name(dbi)?;
            let count = db.kv("entries", &[&Value::String(dbi.into())])?;
            return count_result("entries", count);
        }
        count_result("entries", self.reader()?.call("entries", dbi, &[])?)
    }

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

impl KvTransactionView<'_> {
    /// Number of pairs visible through the transaction.
    pub fn entries(&self, dbi: &str) -> Result<u64> {
        let reader = Reader {
            client: self.client,
            db: self.db,
            writing: true,
        };
        count_result("entries", reader.call("entries", dbi, &[])?)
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
}

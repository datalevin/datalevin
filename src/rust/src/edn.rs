//! EDN reader matching the JVM's `clojure.edn/read-string` with Datalevin's
//! data readers (`src/data_readers.clj`), and a printer matching the JVM's
//! `pr` as Datalevin's dumps bind it ([`write_string`]).
//!
//! The grammar follows `clojure.lang.EdnReader` rule for rule, including the
//! Clojure extensions it accepts (radix and octal integers, ratios, `##Inf`,
//! metadata, namespaced maps, `#_`). The tagged literals are `#inst` (read as
//! `clojure.instant` does, Julian calendar before the 1582 cutover
//! included), `#uuid` (as `java.util.UUID/fromString`), `#datalevin/bytes`,
//! `#datalevin/bigint` and `#datalevin/Datom`. Text the JVM reads into a value
//! outside the data model, such as `#datalevin/regex`, fails with
//! [`EdnErrorKind::Value`]; text the JVM rejects fails with
//! [`EdnErrorKind::Syntax`]. The checked-in JVM corpus
//! (`resources/datalevin/edn/jvm-edn.tsv`) pins both.
//!
//! A string with an unpaired surrogate escape reads with `?` in its place,
//! as the JVM stores it. The one known difference: `#datalevin/Datom` of a
//! set, which the JVM reads in hash order, is refused.

use std::fmt;

mod java_chars;

use num_bigint::BigInt as Big;
use num_integer::Integer;
use num_traits::{One, Signed, ToPrimitive, Zero};

use crate::bits::decode_base64;
use crate::nippy::Keyword;
use crate::value::{
    BigDec, BigInt, Datom, Symbol, Value, ValueError, first_duplicate, map_view, set_view,
};

/// A failed read, with the byte offset where the failing form starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdnError {
    pub offset: usize,
    pub kind: EdnErrorKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EdnErrorKind {
    /// The JVM rejects this text as well.
    Syntax(String),
    /// The JVM reads this text, but into a value outside the data model.
    Value(ValueError),
}

impl fmt::Display for EdnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            EdnErrorKind::Syntax(message) => write!(f, "{message} (at byte {})", self.offset),
            EdnErrorKind::Value(error) => write!(f, "{error} (at byte {})", self.offset),
        }
    }
}

impl std::error::Error for EdnError {}

type Result<T> = std::result::Result<T, EdnError>;

/// Read the first form of `text`, as `clojure.edn/read-string` does: text
/// after the first form is not read, and text without a form is an error.
pub fn read_string(text: &str) -> Result<Value> {
    let mut reader = Reader::new(text);
    match reader.read()? {
        Some(value) => Ok(value),
        None => Err(EdnError {
            offset: text.len(),
            kind: EdnErrorKind::Syntax("EOF while reading".into()),
        }),
    }
}

/// Reads successive forms from a text.
pub struct Reader<'a> {
    text: &'a str,
    pos: usize,
    depth: usize,
    wraps: usize,
}

/// Collections nest at most this deep, as Nippy's default
/// `Limits::max_depth`, and so do forms that wrap the next form (tags,
/// metadata, `#_`, `##`); deeper text fails instead of overflowing the
/// stack.
pub const MAX_DEPTH: usize = 128;

fn is_whitespace(c: char) -> bool {
    // java.lang.Character.isWhitespace, plus the comma.
    matches!(
        c,
        ',' | '\t'
            | '\n'
            | '\u{0B}'
            | '\u{0C}'
            | '\r'
            | '\u{1C}'..='\u{1F}'
            | ' '
            | '\u{1680}'
            | '\u{2000}'..='\u{2006}'
            | '\u{2008}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{205F}'
            | '\u{3000}'
    )
}

fn is_macro(c: char) -> bool {
    matches!(
        c,
        '"' | ';' | '^' | '(' | ')' | '[' | ']' | '{' | '}' | '\\' | '#'
    )
}

fn is_terminating_macro(c: char) -> bool {
    c != '#' && is_macro(c)
}

fn non_constituent(c: char) -> bool {
    matches!(c, '@' | '`' | '~')
}

/// Non-ASCII decimal digits, which `Character.isDigit` sends to the
/// number reader, where no number pattern matches them.
fn unicode_digit(c: char) -> bool {
    java_chars::contains(java_chars::DIGITS, c)
}

/// `Character.isLetter` on one UTF-16 unit, which starts a tagged literal.
fn java_letter(c: char) -> bool {
    c.is_ascii_alphabetic() || java_chars::contains(java_chars::LETTERS, c)
}

fn utf16_len(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

/// `Symbol.intern`'s split of a printable name into namespace and name.
fn split_ns(name: &str) -> (Option<&str>, &str) {
    if name == "/" {
        return (None, name);
    }
    match name.find('/') {
        Some(i) => (Some(&name[..i]), &name[i + 1..]),
        None => (None, name),
    }
}

impl<'a> Reader<'a> {
    pub fn new(text: &'a str) -> Self {
        Self {
            text,
            pos: 0,
            depth: 0,
            wraps: 0,
        }
    }

    /// Byte offset of the next unread character.
    pub fn offset(&self) -> usize {
        self.pos
    }

    /// Read the next form; `Ok(None)` when only whitespace and comments
    /// remain.
    pub fn read(&mut self) -> Result<Option<Value>> {
        self.read_form(true)
    }

    fn syntax<T>(&self, offset: usize, message: impl Into<String>) -> Result<T> {
        Err(EdnError {
            offset,
            kind: EdnErrorKind::Syntax(message.into()),
        })
    }

    fn refuse<T>(&self, offset: usize, error: ValueError) -> Result<T> {
        Err(EdnError {
            offset,
            kind: EdnErrorKind::Value(error),
        })
    }

    fn next(&mut self) -> Option<char> {
        let c = self.text[self.pos..].chars().next()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn unread(&mut self, c: Option<char>) {
        if let Some(c) = c {
            self.pos -= c.len_utf8();
        }
    }

    fn skip_whitespace(&mut self) -> Option<char> {
        let mut c = self.next();
        while matches!(c, Some(ch) if is_whitespace(ch)) {
            c = self.next();
        }
        c
    }

    fn read_form(&mut self, eof_ok: bool) -> Result<Option<Value>> {
        loop {
            let Some(c) = self.skip_whitespace() else {
                return if eof_ok {
                    Ok(None)
                } else {
                    self.syntax(self.pos, "EOF while reading")
                };
            };
            let start = self.pos - c.len_utf8();
            if c.is_ascii_digit() {
                return self.read_number(c, start).map(Some);
            }
            if unicode_digit(c) {
                return self.syntax(start, format!("Invalid number: {c}"));
            }
            if is_macro(c) {
                match self.read_macro(c, start)? {
                    Some(value) => return Ok(Some(value)),
                    None => continue,
                }
            }
            if c == '+' || c == '-' {
                let c2 = self.next();
                if c2.is_some_and(|d| d.is_ascii_digit() || unicode_digit(d)) {
                    self.unread(c2);
                    return self.read_number(c, start).map(Some);
                }
                self.unread(c2);
            }
            let token = self.read_token(c, true, start)?;
            return self.interpret_token(&token, start).map(Some);
        }
    }

    /// A required form inside another construct.
    fn read_required(&mut self) -> Result<Value> {
        Ok(self.read_form(false)?.expect("EOF is an error here"))
    }

    fn read_token(&mut self, init: char, lead_constituent: bool, start: usize) -> Result<String> {
        if lead_constituent && non_constituent(init) {
            return self.syntax(start, format!("Invalid leading character: {init}"));
        }
        let mut token = String::from(init);
        loop {
            let c = self.next();
            match c {
                None => return Ok(token),
                Some(ch) if is_whitespace(ch) || is_terminating_macro(ch) => {
                    self.unread(c);
                    return Ok(token);
                }
                Some(ch) if non_constituent(ch) => {
                    return self
                        .syntax(self.pos - 1, format!("Invalid constituent character: {ch}"));
                }
                Some(ch) => token.push(ch),
            }
        }
    }

    fn read_number(&mut self, init: char, start: usize) -> Result<Value> {
        let mut text = String::from(init);
        loop {
            let c = self.next();
            match c {
                Some(ch) if !is_whitespace(ch) && !is_macro(ch) => text.push(ch),
                _ => {
                    self.unread(c);
                    break;
                }
            }
        }
        match match_number(&text) {
            Some(value) => Ok(value),
            None => self.syntax(start, format!("Invalid number: {text}")),
        }
    }

    fn interpret_token(&self, token: &str, start: usize) -> Result<Value> {
        match token {
            "nil" => return Ok(Value::Nil),
            "true" => return Ok(Value::Bool(true)),
            "false" => return Ok(Value::Bool(false)),
            _ => {}
        }
        match match_symbol(token) {
            Some(value) => Ok(value),
            None => self.syntax(start, format!("Invalid token: {token}")),
        }
    }

    /// Run `read` one level deeper on `level`, failing past [`MAX_DEPTH`].
    fn nested<T>(
        &mut self,
        level: fn(&mut Self) -> &mut usize,
        start: usize,
        read: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        if *level(self) >= MAX_DEPTH {
            return self.syntax(start, format!("Forms nested deeper than {MAX_DEPTH}"));
        }
        *level(self) += 1;
        let result = read(self);
        *level(self) -= 1;
        result
    }

    /// Run the reader macro for `c`; `None` for comments and discards.
    /// Collections nest through [`Self::read_delimited`], and forms that
    /// wrap the next form through here; leaf forms nest nothing.
    fn read_macro(&mut self, c: char, start: usize) -> Result<Option<Value>> {
        match c {
            '^' => self.nested(|r| &mut r.wraps, start, |r| r.read_macro_body(c, start)),
            _ => self.read_macro_body(c, start),
        }
    }

    fn read_macro_body(&mut self, c: char, start: usize) -> Result<Option<Value>> {
        Ok(Some(match c {
            '"' => self.read_string_literal(start)?,
            ';' => {
                while let Some(ch) = self.next() {
                    if ch == '\n' || ch == '\r' {
                        break;
                    }
                }
                return Ok(None);
            }
            '^' => self.read_meta(start)?,
            '(' => Value::List(self.read_delimited(')')?),
            '[' => Value::Vector(self.read_delimited(']')?),
            '{' => {
                let items = self.read_delimited('}')?;
                self.map_from(items, start)?
            }
            ')' | ']' | '}' => return self.syntax(start, format!("Unmatched delimiter: {c}")),
            '\\' => self.read_char(start)?,
            '#' => return self.read_dispatch(start),
            _ => unreachable!("not a macro character"),
        }))
    }

    fn read_delimited(&mut self, delim: char) -> Result<Vec<Value>> {
        let start = self.pos - 1;
        self.nested(|r| &mut r.depth, start, |r| r.read_items(delim))
    }

    fn read_items(&mut self, delim: char) -> Result<Vec<Value>> {
        let mut items = Vec::new();
        loop {
            let Some(c) = self.skip_whitespace() else {
                return self.syntax(self.pos, "EOF while reading");
            };
            if c == delim {
                return Ok(items);
            }
            if is_macro(c) {
                let start = self.pos - c.len_utf8();
                if let Some(value) = self.read_macro(c, start)? {
                    items.push(value);
                }
            } else {
                self.unread(Some(c));
                items.push(self.read_required()?);
            }
        }
    }

    fn map_from(&self, items: Vec<Value>, start: usize) -> Result<Value> {
        if items.len() % 2 == 1 {
            return self.syntax(start, "Map literal must contain an even number of forms");
        }
        let mut entries = Vec::with_capacity(items.len() / 2);
        let mut items = items.into_iter();
        while let (Some(k), Some(v)) = (items.next(), items.next()) {
            entries.push((k, v));
        }
        if let Some(key) = first_duplicate(entries.iter().map(|(k, _)| k)) {
            return self.syntax(start, format!("Duplicate key: {key:?}"));
        }
        Ok(Value::Map(entries))
    }

    fn read_string_literal(&mut self, start: usize) -> Result<Value> {
        let mut units: Vec<u16> = Vec::new();
        loop {
            let Some(c) = self.next() else {
                return self.syntax(start, "EOF while reading string");
            };
            if c == '"' {
                break;
            }
            if c != '\\' {
                let mut buf = [0_u16; 2];
                units.extend_from_slice(c.encode_utf16(&mut buf));
                continue;
            }
            let Some(e) = self.next() else {
                return self.syntax(start, "EOF while reading string");
            };
            let unit = match e {
                't' => 0x09,
                'r' => 0x0D,
                'n' => 0x0A,
                '\\' => 0x5C,
                '"' => 0x22,
                'b' => 0x08,
                'f' => 0x0C,
                'u' => {
                    let first = self.next();
                    match first.and_then(|ch| java_chars::digit(ch, 16)) {
                        Some(_) => self.read_code_unit(first.unwrap(), 16, 4, true, start)?,
                        None => return self.syntax(start, "Invalid unicode escape"),
                    }
                }
                d if java_chars::is_digit(d) => {
                    let unit = self.read_code_unit(d, 8, 3, false, start)?;
                    if unit > 0o377 {
                        return self
                            .syntax(start, "Octal escape sequence must be in range [0, 377].");
                    }
                    unit
                }
                other => {
                    return self.syntax(start, format!("Unsupported escape character: \\{other}"));
                }
            };
            units.push(unit as u16);
        }
        // A JVM string may hold an unpaired surrogate; every UTF-8 encoding
        // the JVM makes of it, Nippy's included, writes '?' in its place.
        Ok(Value::String(
            char::decode_utf16(units)
                .map(|c| c.unwrap_or('?'))
                .collect(),
        ))
    }

    /// `EdnReader.readUnicodeChar` over the stream.
    fn read_code_unit(
        &mut self,
        init: char,
        base: u32,
        length: usize,
        exact: bool,
        start: usize,
    ) -> Result<u32> {
        let Some(mut unit) = java_chars::digit(init, base) else {
            return self.syntax(start, format!("Invalid digit: {init}"));
        };
        let mut count = 1;
        while count < length {
            let c = self.next();
            match c {
                None => break,
                Some(ch) if is_whitespace(ch) || is_macro(ch) => {
                    self.unread(c);
                    break;
                }
                Some(ch) => match java_chars::digit(ch, base) {
                    Some(d) => unit = unit * base + d,
                    None => return self.syntax(start, format!("Invalid digit: {ch}")),
                },
            }
            count += 1;
        }
        if count != length && exact {
            return self.syntax(
                start,
                format!("Invalid character length: {count}, should be: {length}"),
            );
        }
        Ok(unit)
    }

    fn read_char(&mut self, start: usize) -> Result<Value> {
        let Some(c) = self.next() else {
            return self.syntax(start, "EOF while reading character");
        };
        let token = self.read_token(c, false, start)?;
        let units = utf16_len(&token);
        let named = match token.as_str() {
            _ if units == 1 => Some(c),
            "newline" => Some('\n'),
            "space" => Some(' '),
            "tab" => Some('\t'),
            "backspace" => Some('\u{08}'),
            "formfeed" => Some('\u{0C}'),
            "return" => Some('\r'),
            _ => None,
        };
        if let Some(ch) = named {
            return Ok(Value::Char(ch));
        }
        let digits = |base: u32| -> Option<u32> {
            token[1..].chars().try_fold(0_u32, |acc, ch| {
                Some(acc * base + java_chars::digit(ch, base)?)
            })
        };
        if token.starts_with('u') {
            if units != 5 {
                return self.syntax(start, format!("Invalid unicode character: \\{token}"));
            }
            let Some(code) = digits(16) else {
                return self.syntax(start, format!("Invalid unicode character: \\{token}"));
            };
            return match char::from_u32(code) {
                Some(ch) => Ok(Value::Char(ch)),
                None => self.syntax(start, format!("Invalid character constant: \\{token}")),
            };
        }
        if token.starts_with('o') {
            let len = units - 1;
            if len > 3 {
                return self.syntax(
                    start,
                    format!("Invalid octal escape sequence length: {len}"),
                );
            }
            return match digits(8) {
                Some(code) if code <= 0o377 => {
                    Ok(Value::Char(char::from_u32(code).expect("octal")))
                }
                Some(_) => self.syntax(start, "Octal escape sequence must be in range [0, 377]."),
                None => self.syntax(start, format!("Invalid digit in \\{token}")),
            };
        }
        self.syntax(start, format!("Unsupported character: \\{token}"))
    }

    fn read_meta(&mut self, start: usize) -> Result<Value> {
        let meta = self.read_required()?;
        if !matches!(
            meta,
            Value::Symbol(_) | Value::String(_) | Value::Keyword(_) | Value::Map(_)
        ) {
            return self.syntax(start, "Metadata must be Symbol,Keyword,String or Map");
        }
        let target = self.read_required()?;
        match target {
            // Metadata is not part of the data model or of Clojure `=`.
            Value::Vector(_)
            | Value::List(_)
            | Value::Map(_)
            | Value::Set(_)
            | Value::Symbol(_)
            | Value::Datom(_) => Ok(target),
            _ => self.syntax(start, "Metadata can only be applied to IMetas"),
        }
    }

    fn read_dispatch(&mut self, start: usize) -> Result<Option<Value>> {
        let Some(c) = self.next() else {
            return self.syntax(start, "EOF while reading character");
        };
        match c {
            '{' => self.read_dispatch_body(c, start),
            _ => self.nested(|r| &mut r.wraps, start, |r| r.read_dispatch_body(c, start)),
        }
    }

    fn read_dispatch_body(&mut self, c: char, start: usize) -> Result<Option<Value>> {
        Ok(Some(match c {
            '#' => {
                let value = self.read_required()?;
                match &value {
                    Value::Symbol(s) => match s.as_str() {
                        "Inf" => Value::Double(f64::INFINITY),
                        "-Inf" => Value::Double(f64::NEG_INFINITY),
                        "NaN" => Value::Double(f64::NAN),
                        other => {
                            return self
                                .syntax(start, format!("Unknown symbolic value: ##{other}"));
                        }
                    },
                    _ => return self.syntax(start, "Invalid token after ##"),
                }
            }
            '^' => self.read_meta(start)?,
            '{' => {
                let items = self.read_delimited('}')?;
                if let Some(item) = first_duplicate(items.iter()) {
                    return self.syntax(start, format!("Duplicate key: {item:?}"));
                }
                Value::Set(items)
            }
            '<' => return self.syntax(start, "Unreadable form"),
            '_' => {
                self.read_required()?;
                return Ok(None);
            }
            ':' => self.read_namespaced_map(start)?,
            ch if java_letter(ch) => {
                self.unread(Some(ch));
                self.read_tagged(start)?
            }
            ch => return self.syntax(start, format!("No dispatch macro for: {ch}")),
        }))
    }

    fn read_namespaced_map(&mut self, start: usize) -> Result<Value> {
        let ns = match self.read_required()? {
            Value::Symbol(s) if split_ns(s.as_str()).0.is_none() => s.as_str().to_owned(),
            _ => return self.syntax(start, "Namespaced map must specify a valid namespace"),
        };
        if self.skip_whitespace() != Some('{') {
            return self.syntax(start, "Namespaced map must specify a map");
        }
        let items = self.read_delimited('}')?;
        if items.len() % 2 == 1 {
            return self.syntax(
                start,
                "Namespaced map literal must contain an even number of forms",
            );
        }
        let qualify = |name: &str| -> Option<String> {
            match split_ns(name) {
                (None, n) => Some(format!("{ns}/{n}")),
                (Some("_"), n) => Some(n.to_owned()),
                _ => None,
            }
        };
        let items = items
            .into_iter()
            .enumerate()
            .map(|(i, item)| {
                if i % 2 == 1 {
                    return item;
                }
                match &item {
                    Value::Keyword(k) => match qualify(k) {
                        Some(q) => Value::Keyword(Keyword::from(q)),
                        None => item,
                    },
                    Value::Symbol(s) => match qualify(s.as_str()) {
                        Some(q) => Value::Symbol(Symbol::new(q)),
                        None => item,
                    },
                    _ => item,
                }
            })
            .collect();
        self.map_from(items, start)
    }

    fn read_tagged(&mut self, start: usize) -> Result<Value> {
        let tag = match self.read_required()? {
            Value::Symbol(s) => s,
            _ => return self.syntax(start, "Reader tag must be a symbol"),
        };
        let form = self.read_required()?;
        let string = |form: &Value| match form {
            Value::String(s) => Some(s.clone()),
            _ => None,
        };
        match tag.as_str() {
            "inst" => match string(&form).and_then(|s| parse_instant(&s)) {
                Some(ms) => Ok(Value::Instant(ms)),
                None => self.syntax(start, "Invalid #inst"),
            },
            "uuid" => match string(&form).and_then(|s| parse_uuid(&s)) {
                Some(uuid) => Ok(Value::Uuid(uuid)),
                None => self.syntax(start, "Invalid #uuid"),
            },
            "datalevin/bytes" => match string(&form).map(|s| decode_base64(&s)) {
                Some(Ok(bytes)) => Ok(Value::Bytes(bytes)),
                _ => self.syntax(start, "Invalid #datalevin/bytes"),
            },
            "datalevin/bigint" => match string(&form).and_then(|s| parse_java_bigint(&s)) {
                Some(n) => Ok(Value::BigInt(BigInt::from_num(&n))),
                None => self.syntax(start, "Invalid #datalevin/bigint"),
            },
            "datalevin/Datom" => self.datom(form, start),
            // `Pattern/compile`, which fails on anything but a string.
            "datalevin/regex" if !matches!(form, Value::String(_)) => {
                self.syntax(start, "Invalid #datalevin/regex")
            }
            "datalevin/regex" => self.refuse(
                start,
                ValueError::Refused {
                    class: "java.util.regex.Pattern".into(),
                },
            ),
            "datalevin/inter-fn" => self.refuse(
                start,
                ValueError::Refused {
                    class: "datalevin.interpret function".into(),
                },
            ),
            other => self.syntax(start, format!("No reader function for tag {other}")),
        }
    }

    /// `(apply datalevin.datom/datom args)`, compiled with unchecked math.
    fn datom(&self, form: Value, start: usize) -> Result<Value> {
        let args = match form {
            Value::Vector(args) | Value::List(args) => args,
            // The JVM applies `datom` to the set in its hash order, which
            // fails whatever the order unless enough of its elements are
            // numbers for the entity, and the tx of four or five.
            Value::Set(items)
                if (3..=5).contains(&items.len())
                    && items.iter().filter(|v| unchecked_long(v).is_some()).count()
                        >= if items.len() == 3 { 1 } else { 2 } =>
            {
                return self.refuse(
                    start,
                    ValueError::Invalid {
                        reason: "#datalevin/Datom of a set, in JVM hash order",
                    },
                );
            }
            // Other forms are no argument list `datom` takes on the JVM.
            _ => return self.syntax(start, "Invalid #datalevin/Datom form"),
        };
        if !(3..=5).contains(&args.len()) {
            return self.syntax(
                start,
                "Wrong number of args passed to datalevin.datom/datom",
            );
        }
        let long = |value: &Value| -> Result<i64> {
            match unchecked_long(value) {
                Some(v) => Ok(v),
                None => self.syntax(start, "datom component is not a number"),
            }
        };
        let entity = long(&args[0])?;
        let attribute = args[1].clone();
        let tx = match args.get(3) {
            None => 1, // datalevin.constants/tx0
            Some(tx) => {
                let tx = long(tx)?;
                match args.get(4) {
                    Some(Value::Nil | Value::Bool(false)) => tx.wrapping_neg(),
                    _ => tx,
                }
            }
        };
        Ok(Value::Datom(Box::new(Datom {
            entity,
            attribute,
            value: args[2].clone(),
            tx,
        })))
    }
}

/// `((Number) x).longValue()`: `None` for non-numbers.
fn unchecked_long(value: &Value) -> Option<i64> {
    let low_bits = |n: &Big| -> i64 {
        let mut bytes = n.to_signed_bytes_le();
        let fill = if n.is_negative() { 0xff } else { 0 };
        bytes.resize(8, fill);
        i64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"))
    };
    Some(match value {
        Value::Long(v) => *v,
        Value::BigInt(b) => low_bits(&b.to_num()),
        // Java's (long) cast saturates and maps NaN to 0, as `as` does.
        Value::Double(v) => *v as i64,
        Value::Float(v) => *v as i64,
        Value::Ratio(n, d) => low_bits(&(n.to_num() / d.to_num())),
        Value::BigDec(d) => big_decimal_long(&d.unscaled.to_num(), d.scale, low_bits),
        _ => return None,
    })
}

/// `java.math.BigDecimal.longValue`: the low 64 bits of the integer part.
fn big_decimal_long(unscaled: &Big, scale: i32, low_bits: impl Fn(&Big) -> i64) -> i64 {
    // 10^64 is a multiple of 2^64, so the low bits of a larger power are 0.
    if unscaled.is_zero() || scale <= -64 {
        return 0;
    }
    if scale <= 0 {
        return low_bits(&(unscaled * Big::from(10).pow(scale.unsigned_abs())));
    }
    // Only fractional digits: |value| < 1, and computing 10^scale for a
    // huge scale would be needless.
    if unscaled.abs().to_string().len() <= scale as usize {
        return 0;
    }
    low_bits(&(unscaled / Big::from(10).pow(scale as u32)))
}

// ---------------------------------------------------------------------------
// Tokens

fn symbol_start(c: char) -> bool {
    !c.is_ascii_digit() && c != '/'
}

/// Characters Java's `.` does not match without DOTALL.
fn line_terminator(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// Match `([\D&&[^/]].*/)?(/|[\D&&[^/]][^/]*)` against all of `t`, returning
/// group 1 (the namespace with its trailing slash) and group 2 (the name).
fn symbol_groups(t: &str) -> Option<(Option<&str>, &str)> {
    let ns_ok = |ns: &str| {
        let mut chars = ns.chars();
        chars.next().is_some_and(symbol_start)
            && ns.len() >= 2
            && !ns[..ns.len() - 1].chars().skip(1).any(line_terminator)
    };
    if t == "/" {
        return Some((None, "/"));
    }
    if let Some(ns) = t.strip_suffix('/') {
        return (ns.ends_with('/') && ns_ok(ns)).then_some((Some(ns), "/"));
    }
    let (ns, name) = match t.rfind('/') {
        Some(i) => (Some(&t[..=i]), &t[i + 1..]),
        None => (None, t),
    };
    if !name.chars().next().is_some_and(symbol_start) {
        return None;
    }
    if ns.is_some_and(|ns| !ns_ok(ns)) {
        return None;
    }
    Some((ns, name))
}

/// `EdnReader.matchSymbol`.
fn match_symbol(s: &str) -> Option<Value> {
    // `[:]?` is optional, and a colon is itself a valid first character, so
    // the regex retries without consuming it.
    let groups = s
        .strip_prefix(':')
        .and_then(symbol_groups)
        .or_else(|| symbol_groups(s))?;
    let (ns, name) = groups;
    let tail = &s[s.chars().next()?.len_utf8()..];
    if ns.is_some_and(|ns| ns.ends_with(":/"))
        || name.ends_with(':')
        || tail.contains("::")
        || s.starts_with("::")
    {
        return None;
    }
    Some(match s.strip_prefix(':') {
        Some(keyword) => Value::Keyword(Keyword::from(keyword)),
        None => Value::Symbol(Symbol::new(s)),
    })
}

// ---------------------------------------------------------------------------
// Numbers

fn all(s: &str, pred: impl Fn(char) -> bool) -> bool {
    !s.is_empty() && s.chars().all(pred)
}

fn integer_value(n: Big, big: bool) -> Value {
    if let Some(v) = n.to_i64().filter(|_| !big) {
        return Value::Long(v);
    }
    Value::BigInt(BigInt::from_num(&n))
}

/// `EdnReader.matchNumber`: integers, then floats, then ratios.
fn match_number(s: &str) -> Option<Value> {
    if let Some(result) = match_integer(s) {
        return result;
    }
    if let Some(value) = match_float(s) {
        return Some(value);
    }
    match_ratio(s)
}

/// `Some(None)` when the integer pattern matches but names no value.
fn match_integer(s: &str) -> Option<Option<Value>> {
    let (negative, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let signed = |n: Big| if negative { -n } else { n };
    // ([1-9][0-9]?)[rR]([0-9A-Za-z]+); a trailing N is a digit here.
    if let Some(r) = body.find(['r', 'R']) {
        let (radix, digits) = (&body[..r], &body[r + 1..]);
        let radix_ok = matches!(radix.len(), 1 | 2)
            && radix.as_bytes()[0].is_ascii_digit()
            && radix.as_bytes()[0] != b'0'
            && all(radix, |c| c.is_ascii_digit());
        if radix_ok && all(digits, |c| c.is_ascii_alphanumeric()) {
            let radix: u32 = radix.parse().ok()?;
            if !(2..=36).contains(&radix) {
                return Some(None);
            }
            return Some(
                Big::parse_bytes(digits.as_bytes(), radix).map(|n| integer_value(signed(n), false)),
            );
        }
        return None;
    }
    let (core, big) = match body.strip_suffix('N') {
        Some(core) => (core, true),
        None => (body, false),
    };
    if core == "0" {
        return Some(Some(integer_value(Big::zero(), big)));
    }
    let parse = |digits: &str, radix: u32| Big::parse_bytes(digits.as_bytes(), radix).map(signed);
    let n = if core.starts_with(|c: char| ('1'..='9').contains(&c))
        && all(core, |c| c.is_ascii_digit())
    {
        parse(core, 10)
    } else if let Some(hex) = core.strip_prefix("0x").or_else(|| core.strip_prefix("0X")) {
        if !all(hex, |c| c.is_ascii_hexdigit()) {
            return None;
        }
        parse(hex, 16)
    } else {
        let rest = core.strip_prefix('0')?;
        if all(rest, |c| ('0'..='7').contains(&c)) {
            parse(rest, 8)
        } else if all(rest, |c| c.is_ascii_digit()) {
            return Some(None);
        } else {
            return None;
        }
    };
    Some(n.map(|n| integer_value(n, big)))
}

/// `([-+]?[0-9]+(\.[0-9]*)?([eE][-+]?[0-9]+)?)(M)?`
fn match_float(s: &str) -> Option<Value> {
    let (text, decimal) = match s.strip_suffix('M') {
        Some(text) => (text, true),
        None => (s, false),
    };
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(i) => (&unsigned[..i], Some(&unsigned[i + 1..])),
        None => (unsigned, None),
    };
    let (int, frac) = match mantissa.find('.') {
        Some(i) => (&mantissa[..i], &mantissa[i + 1..]),
        None => (mantissa, ""),
    };
    if !all(int, |c| c.is_ascii_digit()) || !frac.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if let Some(exp) = exponent {
        let digits = exp.strip_prefix(['-', '+']).unwrap_or(exp);
        if !all(digits, |c| c.is_ascii_digit()) {
            return None;
        }
    }
    if !decimal {
        return text.parse::<f64>().ok().map(Value::Double);
    }
    // new BigDecimal(text)
    let negative = text.starts_with('-');
    let mut unscaled = Big::parse_bytes(format!("{int}{frac}").as_bytes(), 10)?;
    if negative {
        unscaled = -unscaled;
    }
    let exp: i64 = match exponent {
        Some(e) => e.parse().ok()?,
        None => 0,
    };
    let scale = i32::try_from((frac.len() as i64).checked_sub(exp)?).ok()?;
    Some(Value::BigDec(BigDec {
        unscaled: BigInt::from_num(&unscaled),
        scale,
    }))
}

/// `([-+]?[0-9]+)/([0-9]+)`, divided as `clojure.lang.Numbers.divide` does.
fn match_ratio(s: &str) -> Option<Value> {
    let (num, den) = s.split_once('/')?;
    let digits = num.strip_prefix(['-', '+']).unwrap_or(num);
    if !all(digits, |c| c.is_ascii_digit()) || !all(den, |c| c.is_ascii_digit()) {
        return None;
    }
    let n = Big::parse_bytes(num.trim_start_matches('+').as_bytes(), 10)?;
    let d = Big::parse_bytes(den.as_bytes(), 10)?;
    if d.is_zero() {
        return None; // ArithmeticException: Divide by zero
    }
    // Both operands reduce to longs unless one is out of range or MIN_VALUE,
    // in which case BigInteger division keeps a whole result a BigInt.
    let longs = [&n, &d]
        .iter()
        .all(|v| v.to_i64().is_some_and(|l| l != i64::MIN));
    let gcd = n.gcd(&d);
    let (n, d) = (&n / &gcd, &d / &gcd);
    if d.is_one() {
        return Some(if longs {
            Value::Long(n.to_i64().expect("fits"))
        } else {
            Value::BigInt(BigInt::from_num(&n))
        });
    }
    Some(Value::Ratio(BigInt::from_num(&n), BigInt::from_num(&d)))
}

/// The digits of `s` in `radix`, each read by `Character.digit` and
/// written as ASCII, after an optional sign; `None` if there are none.
fn java_digits(s: &str, radix: u32) -> Option<(bool, String)> {
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if digits.is_empty() {
        return None;
    }
    let ascii = digits
        .chars()
        .map(|c| java_chars::digit(c, radix).and_then(|d| char::from_digit(d, radix)))
        .collect::<Option<String>>()?;
    Some((negative, ascii))
}

/// `new java.math.BigInteger(s)`.
fn parse_java_bigint(s: &str) -> Option<Big> {
    let (negative, digits) = java_digits(s, 10)?;
    let magnitude = Big::parse_bytes(digits.as_bytes(), 10)?;
    Some(if negative { -magnitude } else { magnitude })
}

// ---------------------------------------------------------------------------
// #uuid: java.util.UUID/fromString

/// `Long.parseLong(s, 16)`.
fn parse_hex_long(s: &str) -> Option<i64> {
    let (negative, digits) = java_digits(s, 16)?;
    let magnitude = u128::from_str_radix(&digits, 16).ok()?;
    let value = if negative {
        -i128::try_from(magnitude).ok()?
    } else {
        i128::try_from(magnitude).ok()?
    };
    i64::try_from(value).ok()
}

fn parse_uuid(s: &str) -> Option<[u8; 16]> {
    if utf16_len(s) > 36 {
        return None;
    }
    let dashes: Vec<usize> = s.match_indices('-').map(|(i, _)| i).collect();
    if dashes.len() != 4 {
        return None;
    }
    let part = |from: usize, to: usize| parse_hex_long(&s[from..to]);
    let p1 = part(0, dashes[0])?;
    let p2 = part(dashes[0] + 1, dashes[1])?;
    let p3 = part(dashes[1] + 1, dashes[2])?;
    let p4 = part(dashes[2] + 1, dashes[3])?;
    let p5 = part(dashes[3] + 1, s.len())?;
    let msb =
        ((p1 as u64 & 0xffff_ffff) << 32) | ((p2 as u64 & 0xffff) << 16) | (p3 as u64 & 0xffff);
    let lsb = ((p4 as u64 & 0xffff) << 48) | (p5 as u64 & 0xffff_ffff_ffff);
    let mut uuid = [0_u8; 16];
    uuid[..8].copy_from_slice(&msb.to_be_bytes());
    uuid[8..].copy_from_slice(&lsb.to_be_bytes());
    Some(uuid)
}

// ---------------------------------------------------------------------------
// #inst: clojure.instant/read-instant-date

struct Cursor<'a> {
    s: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn lit(&mut self, c: u8) -> bool {
        if self.s.get(self.pos) == Some(&c) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn digits(&mut self, n: usize) -> Option<i64> {
        let slice = self.s.get(self.pos..self.pos + n)?;
        if !slice.iter().all(u8::is_ascii_digit) {
            return None;
        }
        self.pos += n;
        std::str::from_utf8(slice).ok()?.parse().ok()
    }

    fn fraction(&mut self) -> Option<&str> {
        let start = self.pos;
        while self.s.get(self.pos).is_some_and(u8::is_ascii_digit) {
            self.pos += 1;
        }
        (self.pos > start).then(|| std::str::from_utf8(&self.s[start..self.pos]).expect("ascii"))
    }
}

/// Days from 1970-01-01 of a Julian day number.
const UNIX_JDN: i64 = 2_440_588;
/// Julian day number of 1582-10-15, `GregorianCalendar`'s default cutover.
const CUTOVER_JDN: i64 = 2_299_161;

fn jdn(year: i64, month: i64, day: i64, gregorian: bool) -> i64 {
    let a = (14 - month) / 12;
    let y = year + 4800 - a;
    let m = month + 12 * a - 3;
    let base = day + (153 * m + 2) / 5 + 365 * y + y.div_euclid(4);
    if gregorian {
        base - y.div_euclid(100) + y.div_euclid(400) - 32045
    } else {
        base - 32083
    }
}

fn parse_instant(s: &str) -> Option<i64> {
    // The timestamp regex with its nested optional groups: try the longest
    // date-time prefix first, and back off while the rest is not an offset.
    let mut c = Cursor {
        s: s.as_bytes(),
        pos: 0,
    };
    let year = c.digits(4)?;
    let mut fields = [year, 1, 1, 0, 0, 0, 0];
    let mut ends = vec![(c.pos, 1)];
    let steps: [(u8, usize); 5] = [(b'-', 2), (b'-', 2), (b'T', 2), (b':', 2), (b':', 2)];
    for (i, (sep, width)) in steps.iter().enumerate() {
        let save = c.pos;
        match c.lit(*sep).then(|| c.digits(*width)).flatten() {
            Some(v) => {
                fields[i + 1] = v;
                ends.push((c.pos, i + 2));
            }
            None => {
                c.pos = save;
                break;
            }
        }
    }
    let mut nanos = 0;
    if ends.len() == 6
        && let Some(frac) = c.lit(b'.').then(|| c.fraction()).flatten()
    {
        let mut nine: String = frac.chars().take(9).collect();
        while nine.len() < 9 {
            nine.push('0');
        }
        nanos = nine.parse().ok()?;
        ends.push((c.pos, 7));
    }
    let offset = |pos: usize| -> Option<(i64, i64, i64)> {
        let mut c = Cursor {
            s: s.as_bytes(),
            pos,
        };
        if c.pos == s.len() {
            return Some((0, 0, 0));
        }
        if c.lit(b'Z') {
            return (c.pos == s.len()).then_some((0, 0, 0));
        }
        let sign = if c.lit(b'-') {
            -1
        } else if c.lit(b'+') {
            1
        } else {
            return None;
        };
        let hours = c.digits(2)?;
        c.lit(b':').then_some(())?;
        let minutes = c.digits(2)?;
        (c.pos == s.len()).then_some((sign, hours, minutes))
    };
    let (level, (sign, oh, om)) = ends
        .iter()
        .rev()
        .find_map(|&(pos, level)| offset(pos).map(|o| (level, o)))?;
    let mut f = [year, 1, 1, 0, 0, 0];
    f[..level.min(6)].copy_from_slice(&fields[..level.min(6)]);
    let nanos = if level == 7 { nanos } else { 0 };
    let [year, month, day, hour, minute, second] = f;
    // clojure.instant/validated
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let valid = (1..=12).contains(&month)
        && (1..=month_days[(month - 1) as usize]).contains(&day)
        && (0..=23).contains(&hour)
        && (0..=59).contains(&minute)
        && (0..=if minute == 59 { 60 } else { 59 }).contains(&second)
        && (0..=23).contains(&oh)
        && (0..=59).contains(&om);
    if !valid {
        return None;
    }
    // GregorianCalendar: Julian fields before the cutover, lenient seconds.
    let gregorian = jdn(year, month, day, true);
    let day_number = if gregorian >= CUTOVER_JDN {
        gregorian
    } else {
        jdn(year, month, day, false)
    };
    let local = (day_number - UNIX_JDN) * 86_400_000
        + ((hour * 60 + minute) * 60 + second) * 1000
        + nanos / 1_000_000;
    Some(local - sign * (oh * 60 + om) * 60_000)
}

// ---------------------------------------------------------------------------
// Printing

/// Print `value` as Datalevin's dumps do (`pr` with
/// `datalevin.util/*datalevin-print*` bound), so that both the JVM and
/// [`read_string`] read the text back as an equal value.
///
/// The text is the JVM's, with two differences: a datom prints its tx
/// when it is not the default tx0, which the JVM drops, and a `BigInt`
/// always prints with the `N` suffix, as a Clojure `BigInt` does, so that
/// any EDN reader reads it; the JVM prints a `java.math.BigInteger` as
/// `#datalevin/bigint`. A `Float` prints as Java's `Float.toString` does
/// and reads back as a `Double`, as on the JVM.
///
/// Everything else prints as the JVM prints it, even where that text does
/// not read back as the value: a ratio prints as stored (`2/4`), sets and
/// maps print as Clojure holds them, with elements equal by `=` collapsed,
/// a keyword or symbol prints its name as it is (`:a b`), an instant
/// before year 1 prints its year without the era, as `SimpleDateFormat`
/// does, a float array prints as `#object["[F" 0x… "[F@…"]` with a content
/// hash in place of the JVM's identity hash, and a character outside the
/// Basic Multilingual Plane, which no JVM `Character` holds, prints as
/// `print-char` would print its code point.
pub fn write_string(value: &Value) -> String {
    let mut out = String::new();
    write_value::<true>(&mut out, value);
    out
}

/// Clojure `str` for schema coercion. Collections print their elements
/// readably, while scalar strings, decimals and special floats use Java
/// text. The wire model sends big integers as java.math.BigInteger, so
/// they have no `N` suffix even inside collections.
pub fn jvm_str(value: &Value) -> Option<String> {
    Some(match value {
        Value::Nil => String::new(),
        Value::String(s) => s.clone(),
        Value::Char(c) => c.to_string(),
        Value::Uuid(bytes) => uuid_text(bytes),
        Value::BigDec(d) => java_big_decimal(&d.unscaled.to_num(), d.scale),
        Value::Float(f) if !f.is_finite() => special_float(f64::from(*f)).into(),
        Value::Double(f) if !f.is_finite() => special_float(*f).into(),
        // These require a JVM time zone, object identity or custom printer.
        Value::Instant(_) | Value::Bytes(_) | Value::Floats(_) | Value::Datom(_) => return None,
        _ => {
            let mut out = String::new();
            write_value::<false>(&mut out, value);
            out
        }
    })
}

fn special_float(f: f64) -> &'static str {
    if f.is_nan() {
        "NaN"
    } else if f.is_sign_negative() {
        "-Infinity"
    } else {
        "Infinity"
    }
}

fn uuid_text(bytes: &[u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn write_value<const BIGINT_SUFFIX: bool>(out: &mut String, value: &Value) {
    match value {
        Value::Nil => out.push_str("nil"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Char(c) => write_char(out, *c),
        Value::Long(v) => out.push_str(&v.to_string()),
        Value::Float(v) => write_float(out, f64::from(*v), || {
            let x = v.abs();
            let reads_back = |t: &str| t.parse::<f32>() == Ok(x);
            let shortest = tie_to_even(format!("{x:e}"), |p| format!("{x:.p$e}"), reads_back);
            java_decimal(&shortest, &format!("{x:.1e}"), reads_back)
        }),
        Value::Double(v) => write_float(out, *v, || {
            let x = v.abs();
            let reads_back = |t: &str| t.parse::<f64>() == Ok(x);
            let shortest = tie_to_even(format!("{x:e}"), |p| format!("{x:.p$e}"), reads_back);
            java_decimal(&shortest, &format!("{x:.1e}"), reads_back)
        }),
        Value::BigInt(n) => {
            out.push_str(&n.to_num().to_string());
            if BIGINT_SUFFIX {
                out.push('N');
            }
        }
        Value::BigDec(d) => {
            out.push_str(&java_big_decimal(&d.unscaled.to_num(), d.scale));
            out.push('M');
        }
        // `clojure.lang.Ratio.toString`, whatever form the ratio is in.
        Value::Ratio(n, d) => {
            out.push_str(&n.to_num().to_string());
            out.push('/');
            out.push_str(&d.to_num().to_string());
        }
        Value::String(s) => write_string_literal(out, s),
        Value::Keyword(k) => {
            out.push(':');
            out.push_str(k);
        }
        Value::Symbol(s) => out.push_str(s.as_str()),
        Value::Uuid(bytes) => {
            out.push_str("#uuid \"");
            out.push_str(&uuid_text(bytes));
            out.push('"');
        }
        Value::Instant(ms) => {
            out.push_str("#inst \"");
            out.push_str(&format_instant(*ms));
            out.push('"');
        }
        Value::Bytes(bytes) => {
            out.push_str("#datalevin/bytes \"");
            out.push_str(&crate::bits::encode_base64(bytes));
            out.push('"');
        }
        Value::Floats(floats) => {
            // `#object[class 0xidentity-hash "class@identity-hash"]`.
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            for v in floats {
                std::hash::Hash::hash(&v.to_bits(), &mut hasher);
            }
            let hash = std::hash::Hasher::finish(&hasher) as u32;
            out.push_str(&format!("#object[\"[F\" 0x{hash:x} \"[F@{hash:x}\"]"));
        }
        Value::Vector(items) => write_seq::<BIGINT_SUFFIX>(out, "[", items, "]"),
        Value::List(items) => write_seq::<BIGINT_SUFFIX>(out, "(", items, ")"),
        // Printed as Clojure holds them: equal elements collapsed.
        Value::Set(items) => {
            out.push_str("#{");
            for (i, item) in set_view(items).into_iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                write_value::<BIGINT_SUFFIX>(out, item);
            }
            out.push('}');
        }
        Value::Map(entries) => {
            out.push('{');
            for (i, (k, v)) in map_view(entries).into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value::<BIGINT_SUFFIX>(out, k);
                out.push(' ');
                write_value::<BIGINT_SUFFIX>(out, v);
            }
            out.push('}');
        }
        Value::Native(..) => out.push_str("#<native-value>"),
        Value::Datom(d) => {
            out.push_str("#datalevin/Datom [");
            out.push_str(&d.entity.to_string());
            out.push(' ');
            write_value::<BIGINT_SUFFIX>(out, &d.attribute);
            out.push(' ');
            write_value::<BIGINT_SUFFIX>(out, &d.value);
            if d.tx != 1 {
                out.push(' ');
                out.push_str(&d.tx.to_string());
            }
            out.push(']');
        }
    }
}

fn write_seq<const BIGINT_SUFFIX: bool>(
    out: &mut String,
    open: &str,
    items: &[Value],
    close: &str,
) {
    out.push_str(open);
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        write_value::<BIGINT_SUFFIX>(out, item);
    }
    out.push_str(close);
}

/// `clojure.core/print-char`.
fn write_char(out: &mut String, c: char) {
    out.push('\\');
    match c {
        '\n' => out.push_str("newline"),
        '\t' => out.push_str("tab"),
        ' ' => out.push_str("space"),
        '\u{08}' => out.push_str("backspace"),
        '\u{0C}' => out.push_str("formfeed"),
        '\r' => out.push_str("return"),
        _ => out.push(c),
    }
}

/// `clojure.core/char-escape-string`; other characters print as they are.
fn write_string_literal(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0C}' => out.push_str("\\f"),
            '\u{08}' => out.push_str("\\b"),
            _ => out.push(c),
        }
    }
    out.push('"');
}

/// `##Inf`, `##-Inf`, `##NaN`, or the Java `toString` text that `java`
/// gives for the magnitude.
fn write_float(out: &mut String, v: f64, java: impl FnOnce() -> String) {
    if v.is_nan() {
        out.push_str("##NaN");
    } else if v.is_infinite() {
        out.push_str(if v > 0.0 { "##Inf" } else { "##-Inf" });
    } else {
        if v.is_sign_negative() {
            out.push('-');
        }
        out.push_str(&java());
    }
}

/// Of two shortest decimals equally close to the value, Java prints the
/// one with an even last digit, where Rust's `{:e}` may print the odd one.
/// `exact(p)` formats the value with `p` digits after the point.
fn tie_to_even(
    shortest: String,
    exact: impl Fn(usize) -> String,
    reads_back: impl Fn(&str) -> bool,
) -> String {
    let (mantissa, _) = shortest.split_once('e').expect("{:e} has an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let n = digits.len();
    let odd = digits.bytes().last().is_some_and(|d| (d - b'0') % 2 == 1);
    // A tie needs the exact value to have n + 1 digits, the last a 5.
    if !odd
        || !exact(n)
            .split_once('e')
            .is_some_and(|(m, _)| m.ends_with('5'))
    {
        return shortest;
    }
    // 800 digits print any f32 or f64 exactly.
    let full = exact(800);
    let (mantissa, exp) = full.split_once('e').expect("{:e} has an exponent");
    let all: String = mantissa.chars().filter(|c| *c != '.').collect();
    let all = all.trim_end_matches('0');
    if all.len() != n + 1 || !all.ends_with('5') {
        return shortest;
    }
    let mut lower = Big::parse_bytes(&all.as_bytes()[..n], 10).expect("digits");
    if lower.is_odd() {
        lower += 1;
    }
    let even = lower.to_string();
    if even.len() != n {
        return shortest; // carried into another digit
    }
    let candidate = if n > 1 {
        format!("{}.{}e{exp}", &even[..1], &even[1..])
    } else {
        format!("{even}e{exp}")
    };
    if reads_back(&candidate) {
        candidate
    } else {
        shortest
    }
}

/// Java's `Double.toString`/`Float.toString` (JDK 19 and later) of a
/// finite magnitude, from its shortest round-trip digits in `{:e}` form,
/// and its closest two-digit decimal (`{:.1e}`), which Java prefers when
/// the shortest has one digit and the two-digit one still reads back.
fn java_decimal(shortest: &str, two: &str, reads_back: impl Fn(&str) -> bool) -> String {
    let one_digit = !shortest.contains('.');
    let sci = if one_digit && reads_back(two) {
        two
    } else {
        shortest
    };
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let exp: i32 = exp.parse().expect("decimal exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let digits = match digits.trim_end_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    if digits == "0" {
        return "0.0".into();
    }
    if (-3..7).contains(&exp) {
        if exp < 0 {
            return format!("0.{}{digits}", "0".repeat((-exp - 1) as usize));
        }
        let point = exp as usize + 1;
        if digits.len() <= point {
            return format!("{digits}{}.0", "0".repeat(point - digits.len()));
        }
        return format!("{}.{}", &digits[..point], &digits[point..]);
    }
    let frac = if digits.len() > 1 { &digits[1..] } else { "0" };
    format!("{}.{frac}E{exp}", &digits[..1])
}

/// `java.math.BigDecimal.toString`.
fn java_big_decimal(unscaled: &Big, scale: i32) -> String {
    let coeff = unscaled.abs().to_string();
    let sign = if unscaled.is_negative() { "-" } else { "" };
    let scale = i64::from(scale);
    let adjusted = -scale + (coeff.len() as i64 - 1);
    if scale >= 0 && adjusted >= -6 {
        let scale = scale as usize;
        if scale == 0 {
            return format!("{sign}{coeff}");
        }
        if coeff.len() > scale {
            let point = coeff.len() - scale;
            return format!("{sign}{}.{}", &coeff[..point], &coeff[point..]);
        }
        return format!("{sign}0.{}{coeff}", "0".repeat(scale - coeff.len()));
    }
    let frac = if coeff.len() > 1 {
        format!(".{}", &coeff[1..])
    } else {
        String::new()
    };
    let plus = if adjusted > 0 { "+" } else { "" };
    format!("{sign}{}{frac}E{plus}{adjusted}", &coeff[..1])
}

/// `clojure.instant`'s `yyyy-MM-dd'T'HH:mm:ss.SSS-00:00` in UTC, with
/// `GregorianCalendar`'s Julian dates before the 1582 cutover, and years
/// before 1 as `SimpleDateFormat` prints them: the year of era, without
/// the era, so 1 BC prints as 0001.
fn format_instant(ms: i64) -> String {
    let day = ms.div_euclid(86_400_000) + UNIX_JDN;
    let time = ms.rem_euclid(86_400_000);
    // Richards' algorithm from a Julian day number to a calendar date,
    // with floor division for days before the Julian epoch.
    let mut f = day + 1401;
    if day >= CUTOVER_JDN {
        f += (4 * day + 274_277).div_euclid(146_097) * 3 / 4 - 38;
    }
    let e = 4 * f + 3;
    let h = 5 * (e.rem_euclid(1461) / 4) + 2;
    let date = (h % 153) / 5 + 1;
    let month = ((h / 153 + 2) % 12) + 1;
    let year = e.div_euclid(1461) - 4716 + (14 - month) / 12;
    let year = if year < 1 { 1 - year } else { year };
    format!(
        "{year:04}-{month:02}-{date:02}T{:02}:{:02}:{:02}.{:03}-00:00",
        time / 3_600_000,
        time / 60_000 % 60,
        time / 1000 % 60,
        time % 1000
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(s: &str) -> Value {
        read_string(s).unwrap_or_else(|e| panic!("{s:?}: {e}"))
    }

    #[test]
    fn reads_scalars_and_collections() {
        assert_eq!(read("nil"), Value::Nil);
        assert_eq!(read("  -42 "), Value::Long(-42));
        assert_eq!(read("017"), Value::Long(15));
        assert_eq!(read("36rZZ"), Value::Long(1295));
        assert_eq!(read("6/4"), Value::Ratio(BigInt::from(3), BigInt::from(2)));
        assert_eq!(read("4/2"), Value::Long(2));
        assert_eq!(read(":a/b"), Value::Keyword(Keyword::from("a/b")));
        assert_eq!(
            read("[1 #_ 2 (3)]"),
            Value::Vector(vec![Value::Long(1), Value::List(vec![Value::Long(3)])])
        );
        assert_eq!(
            read("#{1 2}"),
            Value::Set(vec![Value::Long(2), Value::Long(1)])
        );
        assert_eq!(read("\"a\\u00e9\""), Value::String("aé".into()));
    }

    #[test]
    fn duplicates_use_clojure_equality() {
        assert!(read_string("#{1 1N}").is_err());
        assert!(read_string("#{[1] (1)}").is_err());
        assert!(read_string("#{##NaN ##NaN}").is_err());
        assert!(read_string("{0.0 1 -0.0 2}").is_err());
        assert!(read_string("#{1 1.0}").is_ok());
    }

    #[test]
    fn errors_name_the_offset() {
        let error = read_string("[1 2 #foo 3]").unwrap_err();
        assert_eq!(error.offset, 5);
        assert!(matches!(error.kind, EdnErrorKind::Syntax(_)));
        let error = read_string("[#datalevin/regex \"a\"]").unwrap_err();
        assert!(matches!(
            error.kind,
            EdnErrorKind::Value(ValueError::Refused { .. })
        ));
    }

    #[test]
    fn reader_reads_successive_forms() {
        let mut reader = Reader::new("1 :a ; end\n");
        assert_eq!(reader.read().unwrap(), Some(Value::Long(1)));
        assert_eq!(
            reader.read().unwrap(),
            Some(Value::Keyword(Keyword::from("a")))
        );
        assert_eq!(reader.read().unwrap(), None);
    }

    /// Java's `Double.toString`, `Float.toString`, `BigDecimal.toString`
    /// and Clojure's `#inst` format (JDK 21), from `jshell`.
    #[test]
    fn prints_numbers_and_instants_as_java_does() {
        let doubles = [
            (4607182418800017408_u64, "1.0"),
            (4591870180066957722_u64, "0.1"),
            (4636737291354636288_u64, "100.0"),
            (4711630319722168320_u64, "1.0E7"),
            (4711630319185297408_u64, "9999999.0"),
            (4562254508917369340_u64, "0.001"),
            (4562249897231350913_u64, "9.99E-4"),
            (4756540486875873280_u64, "1.0E10"),
            (4504762867522569078_u64, "1.5E-7"),
            (4683220299150161609_u64, "123456.789"),
            (4950912855330343670_u64, "1.0E23"),
            (4955416454957714166_u64, "2.0E23"),
            (1_u64, "4.9E-324"),
            (9218868437227405311_u64, "1.7976931348623157E308"),
            (4503599627370496_u64, "2.2250738585072014E-308"),
            (4599075939470750515_u64, "0.3"),
            (4921056587992461136_u64, "1.0E21"),
            (4532020583610935537_u64, "1.0E-5"),
            (4712889646492470477_u64, "1.23456789E7"),
            (4409024035195715584_u64, "5.684341886080802E-14"),
            (6103021453049119613_u64, "1.0E100"),
            (4855376798678024192_u64, "4.0E16"),
            // Halfway between two 16-digit decimals: Java picks the even one.
            (4828228257724957466_u64, "6.091321013945312E14"),
        ];
        for (bits, java) in doubles {
            assert_eq!(write_string(&Value::Double(f64::from_bits(bits))), java);
        }
        let floats = [
            (1036831949_u32, "0.1"),
            (1343554297_u32, "1.0E10"),
            (2139095039_u32, "3.4028235E38"),
            (1_u32, "1.4E-45"),
            (1266679808_u32, "1.6777216E7"),
            (1259902592_u32, "1.0E7"),
            (981668463_u32, "0.001"),
            (8388608_u32, "1.1754944E-38"),
            (1_u32, "1.4E-45"),
            (1079194419_u32, "3.3"),
        ];
        for (bits, java) in floats {
            assert_eq!(write_string(&Value::Float(f32::from_bits(bits))), java);
        }
        let decimals = [
            (0, 0, "0M"),
            (0, 3, "0.000M"),
            (1, -3, "1E+3M"),
            (123, 9, "1.23E-7M"),
            (-1, 7, "-1E-7M"),
            (1, 6, "0.000001M"),
            (12345, 10, "0.0000012345M"),
            (1, 6, "0.000001M"),
            (-5, -2, "-5E+2M"),
            (100, 0, "100M"),
            (10, 0, "10M"),
        ];
        for (unscaled, scale, java) in decimals {
            let value = Value::BigDec(BigDec {
                unscaled: BigInt::from(unscaled),
                scale,
            });
            assert_eq!(write_string(&value), java);
        }
        let instants = [
            (0, "1970-01-01T00:00:00.000-00:00"),
            (-1, "1969-12-31T23:59:59.999-00:00"),
            (-12219292800000, "1582-10-15T00:00:00.000-00:00"),
            (-12219292800001, "1582-10-04T23:59:59.999-00:00"),
            (-62135769600000, "0001-01-01T00:00:00.000-00:00"),
            (253402300799999, "9999-12-31T23:59:59.999-00:00"),
            (951782400000, "2000-02-29T00:00:00.000-00:00"),
            (-2208988800000, "1900-01-01T00:00:00.000-00:00"),
            (-30610224000000, "0999-12-27T00:00:00.000-00:00"),
            (1234567890123, "2009-02-13T23:31:30.123-00:00"),
        ];
        for (ms, java) in instants {
            let text = write_string(&Value::Instant(ms));
            assert_eq!(text, format!("#inst \"{java}\""));
            assert_eq!(read_string(&text).unwrap(), Value::Instant(ms));
        }
        assert_eq!(write_string(&Value::Double(-0.0)), "-0.0");
        assert_eq!(write_string(&Value::Double(f64::NEG_INFINITY)), "##-Inf");
    }

    #[test]
    fn prints_collections_and_tags() {
        let value = read(
            "[nil \\space \\a \"q\\\"\\n\" :a/b c 1/2 (1) {:k #{2}} \
             #uuid \"550e8400-e29b-41d4-a716-446655440000\" \
             #datalevin/bytes \"AQID\" #datalevin/Datom [1 :a \"v\" 7]]",
        );
        assert_eq!(
            write_string(&value),
            "[nil \\space \\a \"q\\\"\\n\" :a/b c 1/2 (1) {:k #{2}} \
             #uuid \"550e8400-e29b-41d4-a716-446655440000\" \
             #datalevin/bytes \"AQID\" #datalevin/Datom [1 :a \"v\" 7]]"
        );
        let map = Value::Map(vec![
            (Value::Long(1), Value::Nil),
            (Value::Long(2), Value::Nil),
        ]);
        assert_eq!(write_string(&map), "{1 nil, 2 nil}");
    }

    /// As the JVM prints them (Clojure 1.12, JDK 21), even where the text
    /// does not read back.
    #[test]
    fn prints_unreadable_values_as_the_jvm_does() {
        let printed = [
            (Value::Char('😀'), "\\😀"),
            (Value::Keyword(Keyword::from("a b")), ":a b"),
            (Value::Keyword(Keyword::from("")), ":"),
            (Value::Symbol(Symbol::new("nil")), "nil"),
            (
                Value::Instant(-62_135_769_600_001),
                "#inst \"0001-12-31T23:59:59.999-00:00\"",
            ),
            (
                Value::Instant(-62_198_928_000_000),
                "#inst \"0002-01-01T00:00:00.000-00:00\"",
            ),
            (
                Value::Instant(253_402_300_800_000),
                "#inst \"10000-01-01T00:00:00.000-00:00\"",
            ),
            (
                Value::Instant(i64::MIN),
                "#inst \"292269055-12-02T16:47:04.192-00:00\"",
            ),
            (
                Value::Instant(i64::MAX),
                "#inst \"292278994-08-17T07:12:55.807-00:00\"",
            ),
        ];
        for (value, jvm) in printed {
            assert_eq!(write_string(&value), jvm);
        }
        let floats = write_string(&Value::Floats(vec![1.5, 2.0]));
        let hash = floats
            .strip_prefix("#object[\"[F\" 0x")
            .and_then(|rest| rest.split_once(' '))
            .unwrap_or_else(|| panic!("{floats}"));
        assert_eq!(hash.1, format!("\"[F@{}\"]", hash.0));
    }

    #[test]
    fn nesting_is_limited_instead_of_overflowing() {
        let nested =
            |open: &str, close: &str, n: usize| format!("{}1{}", open.repeat(n), close.repeat(n));
        assert!(read_string(&nested("[", "]", MAX_DEPTH)).is_ok());
        assert!(read_string(&nested("[", "]", MAX_DEPTH + 1)).is_err());
        assert!(read_string(&"[".repeat(200_000)).is_err());
        assert!(read_string(&format!("{}[]", "^:a ".repeat(200_000))).is_err());
        assert!(read_string(&format!("{}1", "#_ ".repeat(200_000))).is_err());
        assert!(read_string(&format!("{}\"\"", "#inst ".repeat(200_000))).is_err());
        assert!(read_string(&"#:".repeat(200_000)).is_err());

        // Leaf forms at the innermost level nest nothing.
        let deep = |open: &str, leaf: &str, close: &str| {
            format!(
                "{}{leaf}{}",
                open.repeat(MAX_DEPTH),
                close.repeat(MAX_DEPTH)
            )
        };
        for leaf in ["\"a\"", "\\a", "; c\n1", "#_ 1 2", "##NaN", "^:m a"] {
            assert!(read_string(&deep("[", leaf, "]")).is_ok(), "{leaf}");
            assert!(read_string(&deep("#{", leaf, "}")).is_ok(), "{leaf}");
        }
        // So whatever the printer prints within Nippy's depth reads back.
        let mut value = Value::Vector(vec![
            Value::from("a"),
            Value::Char('a'),
            Value::Instant(0),
            Value::Datom(Box::new(Datom::new(1, "a", Value::Long(2), 3))),
        ]);
        // With the datom's components, as deep as Nippy allows.
        for i in 2..MAX_DEPTH {
            value = if i % 2 == 0 {
                Value::Vector(vec![value])
            } else {
                Value::Set(vec![value])
            };
        }
        assert!(crate::value::fast_freeze(&value).is_ok());
        assert_eq!(read_string(&write_string(&value)), Ok(value.clone()));
        let deeper = Value::Vector(vec![value]);
        assert!(crate::value::fast_freeze(&deeper).is_err());
    }

    #[test]
    fn numeric_characters_that_are_not_decimal_digits_start_symbols() {
        for text in ["½", "-½", "+²", "Ⅻ", "\u{1D7CE}", "-\u{1D7CE}"] {
            assert_eq!(read_string(text), Ok(Value::Symbol(Symbol::new(text))));
        }
        for text in ["٣", "+٣", "-٣", "[١ 2]"] {
            assert!(read_string(text).is_err(), "{text}");
        }
    }

    #[test]
    fn tags_start_with_java_letters() {
        let error = read_string("#Ⅻfoo 1").unwrap_err();
        assert!(matches!(&error.kind, EdnErrorKind::Syntax(m) if m.starts_with("No dispatch")));
        let error = read_string("#\u{1D49C}x 1").unwrap_err();
        assert!(matches!(&error.kind, EdnErrorKind::Syntax(m) if m.starts_with("No dispatch")));
        let error = read_string("#ñ 1").unwrap_err();
        assert!(matches!(&error.kind, EdnErrorKind::Syntax(m) if m.starts_with("No reader")));
    }

    #[test]
    fn equal_arrays_are_not_duplicates() {
        let bytes = "#datalevin/bytes \"AQ==\"";
        let set = read_string(&format!("#{{{bytes} {bytes}}}")).unwrap();
        assert!(matches!(&set, Value::Set(items) if items.len() == 2));
        let set = read_string(&format!("#{{[{bytes}] [{bytes}]}}")).unwrap();
        assert!(matches!(&set, Value::Set(items) if items.len() == 2));
        let map = read_string(&format!("{{{bytes} 1 {bytes} 2}}")).unwrap();
        assert!(matches!(&map, Value::Map(entries) if entries.len() == 2));
        assert_eq!(read_string(&write_string(&map)), Ok(map.clone()));
        let one = Value::Map(vec![(Value::Bytes(vec![1]), Value::Long(1))]);
        assert_ne!(map, one);
        assert!(read_string("#{1 1}").is_err());
    }

    #[test]
    fn regex_of_a_non_string_is_a_syntax_error() {
        let error = read_string("#datalevin/regex 5").unwrap_err();
        assert!(matches!(error.kind, EdnErrorKind::Syntax(_)));
        let error = read_string("#datalevin/regex \"a\"").unwrap_err();
        assert!(matches!(error.kind, EdnErrorKind::Value(_)));
    }

    #[test]
    fn prints_ratios_as_stored_and_collapses_duplicates() {
        let ratio = |n: i64, d: i64| Value::Ratio(BigInt::from(n), BigInt::from(d));
        assert_eq!(write_string(&ratio(-1, 2)), "-1/2");
        assert_eq!(write_string(&ratio(2, 4)), "2/4");
        let set = Value::Set(vec![
            Value::Long(1),
            Value::BigInt(BigInt::from(1)),
            Value::Long(2),
        ]);
        assert_eq!(write_string(&set), "#{1 2}");
        let map = Value::Map(vec![
            (Value::Long(1), Value::from("a")),
            (Value::Long(2), Value::from("b")),
            (Value::BigInt(BigInt::from(1)), Value::from("c")),
        ]);
        assert_eq!(write_string(&map), "{1 \"c\", 2 \"b\"}");
    }

    #[test]
    fn datom_components_follow_the_jvm() {
        let datom = |text: &str| match read(text) {
            Value::Datom(d) => *d,
            other => panic!("{other:?}"),
        };
        assert_eq!(datom("#datalevin/Datom [1.9M :a 1]").entity, 1);
        assert_eq!(datom("#datalevin/Datom [1E+70M :a 1]").entity, 0);
        assert_eq!(datom("#datalevin/Datom [123E+3M :a 1]").entity, 123_000);
        assert_eq!(datom("#datalevin/Datom [1E+2147483647M :a 1]").entity, 0);
        assert_eq!(datom("#datalevin/Datom [1E-2147483647M :a 1]").entity, 0);
        assert_eq!(datom("#datalevin/Datom [-7/2 :a 1]").entity, -3);
        assert_eq!(datom("#datalevin/Datom [1 nil 1]").attribute, Value::Nil);
        assert!(read_string("#datalevin/Datom \"abc\"").is_err());
    }

    #[test]
    fn unpaired_surrogates_read_as_question_marks() {
        assert_eq!(read("\"a\\udc00b\""), Value::from("a?b"));
        assert_eq!(read("\"\\ud83d\\ude00\""), Value::from("😀"));
        assert_eq!(read("\"\\ude00\\ud83d\""), Value::from("??"));
    }
}

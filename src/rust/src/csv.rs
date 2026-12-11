//! Datalevin CSV records over UTF-16 units, independent of host stream objects.

pub enum Record {
    NeedInput,
    End,
    Row {
        cells: Vec<Vec<u16>>,
        consumed: usize,
        skip_lf: bool,
        finished: bool,
    },
}

/// Read one record. Incomplete records are retried when more input is available.
/// Quoting and backslash handling retain Datalevin's existing CSVReader format.
///
/// This one-shot entry rescans the record from its start on every retry,
/// which is quadratic for a record spanning many input chunks (a 16 MB
/// field costs O(n²/64 KiB)). Streaming callers should prefer
/// [`CsvReader`], which keeps state across chunks like Java's `CSVReader`.
pub fn read_record(input: &[u16], eof: bool, separator: u16, quote: u16, skip_lf: bool) -> Record {
    let mut reader = CsvReader::with_skip_lf(skip_lf);
    match reader.read(input, eof, separator, quote) {
        CsvStep::Row {
            cells,
            consumed,
            skip_lf,
            finished,
        } => Record::Row {
            cells,
            consumed,
            skip_lf,
            finished,
        },
        CsvStep::NeedInput => Record::NeedInput,
        CsvStep::End => Record::End,
    }
}

/// Incremental record outcome shared by [`CsvReader`] and [`read_record`].
pub enum CsvStep {
    NeedInput,
    End,
    Row {
        cells: Vec<Vec<u16>>,
        consumed: usize,
        skip_lf: bool,
        finished: bool,
    },
}

/// Stateful CSV record reader. Feed chunks with [`CsvReader::read`]; each
/// call consumes only the new units, so total work is linear in input size
/// regardless of chunking. Field buffers keep their capacity across cells.
///
/// Separator and quote are fixed at construction (like Java's `final`
/// fields): the first `read` call binds them, and later calls with
/// different values reset the reader (defensive; the adapter relies on
/// this instead of trusting callers to keep them constant).
pub struct CsvReader {
    cells: Vec<Vec<u16>>,
    field: Vec<u16>,
    quoted: bool,
    escaped: bool,
    started: bool,
    skip_lf: bool,
    finished: bool,
    separator: Option<u16>,
    quote: Option<u16>,
}

impl CsvReader {
    pub fn new() -> Self {
        Self::with_skip_lf(false)
    }

    /// Set whether the next unit, if LF, is swallowed (after a CR
    /// record terminator). Mirrors the one-shot protocol's threading.
    pub fn set_skip_lf(&mut self, skip_lf: bool) {
        self.skip_lf = skip_lf;
    }

    pub fn with_skip_lf(skip_lf: bool) -> Self {
        Self {
            cells: Vec::new(),
            field: Vec::new(),
            quoted: false,
            escaped: false,
            started: false,
            skip_lf,
            finished: false,
            separator: None,
            quote: None,
        }
    }

    /// Consume `input`; `consumed` counts units from this chunk's start.
    pub fn read(&mut self, input: &[u16], eof: bool, separator: u16, quote: u16) -> CsvStep {
        if self.finished {
            return CsvStep::End;
        }
        match (self.separator, self.quote) {
            (None, None) => {
                self.separator = Some(separator);
                self.quote = Some(quote);
            }
            (Some(expected_separator), Some(expected_quote))
                if expected_separator == separator && expected_quote == quote => {}
            _ => {
                // Separator/quote changed mid-stream: reset record state
                // and rebind, so a suffix is never parsed with a mix of
                // old and new delimiters spliced together.
                let skip_lf = self.skip_lf;
                *self = Self::with_skip_lf(skip_lf);
                self.separator = Some(separator);
                self.quote = Some(quote);
            }
        }
        for (position, &unit) in input.iter().enumerate() {
            if self.skip_lf {
                self.skip_lf = false;
                if unit == 10 {
                    continue;
                }
            }
            self.started = true;
            if unit == separator {
                if self.quoted {
                    if self.escaped {
                        self.field.push(92);
                        self.escaped = false;
                    }
                    self.field.push(unit);
                } else {
                    self.cells.push(std::mem::take(&mut self.field));
                }
            } else if unit == quote {
                if self.quoted {
                    if self.escaped {
                        self.field.push(unit);
                        self.escaped = false;
                    } else {
                        self.quoted = false;
                    }
                } else if self.field.is_empty() {
                    // A quote only opens a quoted field at field start.
                    // `started` covers the retry case where earlier
                    // chunks already pushed units into `field`.
                    self.quoted = true;
                } else {
                    self.field.push(unit);
                }
            } else if unit == 10 || unit == 13 {
                if self.quoted {
                    if self.escaped {
                        self.field.push(92);
                        self.escaped = false;
                    }
                    self.field.push(unit);
                } else {
                    self.cells.push(std::mem::take(&mut self.field));
                    self.reset_record();
                    // Internalize CR->LF skipping (Java CSVReader sets
                    // its flag here); the returned field mirrors it for
                    // protocol compatibility.
                    self.skip_lf = unit == 13;
                    return CsvStep::Row {
                        cells: std::mem::take(&mut self.cells),
                        consumed: position + 1,
                        skip_lf: unit == 13,
                        finished: false,
                    };
                }
            } else if unit == 92 && self.quoted {
                if self.escaped {
                    self.field.push(unit);
                    self.escaped = false;
                } else {
                    self.escaped = true;
                }
            } else {
                if self.escaped {
                    self.field.push(92);
                }
                self.field.push(unit);
                self.escaped = false;
            }
        }
        if !eof {
            return CsvStep::NeedInput;
        }
        if !self.started && self.cells.is_empty() && self.field.is_empty() {
            self.finished = true;
            return CsvStep::End;
        }
        if self.escaped {
            self.field.push(92);
        }
        self.cells.push(std::mem::take(&mut self.field));
        self.finished = true;
        CsvStep::Row {
            cells: std::mem::take(&mut self.cells),
            consumed: input.len(),
            skip_lf: self.skip_lf,
            finished: true,
        }
    }

    fn reset_record(&mut self) {
        self.quoted = false;
        self.escaped = false;
        self.started = false;
    }
}

impl Default for CsvReader {
    fn default() -> Self {
        Self::new()
    }
}

/// Return whether to quote a cell and its escaped UTF-16 body. Host callbacks
/// may override the default quoting predicate without performing the escaping.
pub fn write_cell(
    input: &[u16],
    separator: u16,
    quote: u16,
    quote_override: Option<bool>,
) -> (bool, Vec<u16>) {
    let quoted = quote_override.unwrap_or_else(|| {
        input
            .iter()
            .any(|&unit| unit == separator || unit == quote || unit == 10 || unit == 13)
    });
    let mut output = Vec::with_capacity(input.len());
    for &unit in input {
        if quoted && unit == quote {
            output.push(quote);
        }
        output.push(unit);
    }
    (quoted, output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn units(text: &str) -> Vec<u16> {
        text.encode_utf16().collect()
    }

    fn cells_text(cells: &[Vec<u16>]) -> Vec<String> {
        cells
            .iter()
            .map(|cell| String::from_utf16(cell).expect("valid utf16"))
            .collect()
    }

    #[test]
    fn crlf_skip_is_internal_to_the_reader() {
        let mut reader = CsvReader::new();
        match reader.read(&units("a\r\n"), false, 44, 34) {
            CsvStep::Row { cells, skip_lf, .. } => {
                assert_eq!(cells_text(&cells), ["a"]);
                assert!(skip_lf);
            }
            _ => panic!("expected row"),
        }
        // No set_skip_lf call: the LF must be swallowed internally.
        match reader.read(&units("\nb"), false, 44, 34) {
            CsvStep::Row { cells, .. } => assert_eq!(cells_text(&cells), ["b"]),
            CsvStep::NeedInput => match reader.read(&units(""), true, 44, 34) {
                CsvStep::Row { cells, .. } => assert_eq!(cells_text(&cells), ["b"]),
                _other => panic!("expected final row, got another variant"),
            },
            _other => panic!("expected row or need-input, got another variant"),
        }
        // Multi-record single chunk with CRLF endings.
        let mut reader = CsvReader::new();
        let mut rows = Vec::new();
        let mut rest = units("a\r\nb\r\nc");
        loop {
            match reader.read(&rest, true, 44, 34) {
                CsvStep::Row {
                    cells,
                    consumed,
                    finished,
                    ..
                } => {
                    rows.push(cells_text(&cells));
                    rest = rest[consumed..].to_vec();
                    if finished {
                        break;
                    }
                }
                _ => break,
            }
        }
        assert_eq!(rows, vec![vec!["a"], vec!["b"], vec!["c"]]);
    }

    #[test]
    fn separator_change_resets_mid_record_state() {
        let mut reader = CsvReader::new();
        assert!(matches!(
            reader.read(&units("a\"b"), false, 44, 34),
            CsvStep::NeedInput
        ));
        // Different separator/quote: prior partial record must not leak.
        match reader.read(&units("c,d"), true, 59, 39) {
            CsvStep::Row { cells, .. } => assert_eq!(cells_text(&cells), ["c,d"]),
            _ => panic!("expected row after reset"),
        }
    }
}

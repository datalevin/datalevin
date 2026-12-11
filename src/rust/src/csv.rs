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
pub struct CsvReader {
    cells: Vec<Vec<u16>>,
    field: Vec<u16>,
    quoted: bool,
    escaped: bool,
    started: bool,
    skip_lf: bool,
    finished: bool,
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
        }
    }

    /// Consume `input`; `consumed` counts units from this chunk's start.
    pub fn read(&mut self, input: &[u16], eof: bool, separator: u16, quote: u16) -> CsvStep {
        if self.finished {
            return CsvStep::End;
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

//! Request/response message shapes (Nippy maps), mirroring the JVM
//! `{:type ...}` maps in `client.clj` / `server.dispatch`.

use crate::error::{Error, ErrorKind, Result};
use datalevin_codec::nippy::Value as N;
use datalevin_codec::value::{Keyword, Value};

pub fn kw(name: &str) -> N {
    N::Keyword(name.into())
}

pub fn field<'a>(value: &'a N, key: &str) -> Option<&'a N> {
    match value {
        N::Map(entries) => entries
            .iter()
            .find(|(k, _)| matches!(k, N::Keyword(name) if &**name == key))
            .map(|(_, v)| v),
        _ => None,
    }
}

/// A request map: `{:type <kw> ...}` plus caller fields.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub ty: Keyword,
    pub fields: Vec<(Keyword, N)>,
    /// Server-side execution only: `:writing?` mirrors the JVM flag.
    pub writing: bool,
    /// Local prepared handle id, when this request is prepared.
    pub prepared_id: Option<i64>,
    /// Batches to send after the server accepts a `:mode :copy-in`
    /// request with `:copy-in-response`, before `:copy-done`.
    pub copy_in: Option<std::sync::Arc<Vec<N>>>,
}

impl Request {
    pub fn new(ty: impl Into<Keyword>) -> Self {
        Self {
            ty: ty.into(),
            fields: Vec::new(),
            writing: false,
            prepared_id: None,
            copy_in: None,
        }
    }

    pub fn with(mut self, key: &str, value: N) -> Self {
        self.fields.push((Keyword::from(key), value));
        self
    }

    pub fn writing(mut self, writing: bool) -> Self {
        self.writing = writing;
        self
    }

    /// Send `items` in batches of `batch_size` after the server accepts
    /// the request, as the JVM client's `copy-in` does. The request
    /// carries `:mode :copy-in`.
    pub fn copy_in(mut self, items: Vec<N>, batch_size: usize) -> Self {
        let batches = items
            .chunks(batch_size.max(1))
            .map(|batch| N::Vector(batch.to_vec()))
            .collect();
        self.fields.retain(|(k, _)| k.as_ref() != "mode");
        self.fields.push((Keyword::from("mode"), kw("copy-in")));
        self.copy_in = Some(std::sync::Arc::new(batches));
        self
    }

    /// Attach a connection-local prepared handle id.
    pub fn prepared(mut self, id: i64) -> Self {
        self.prepared_id = Some(id);
        self
    }

    /// Read-only classification mirrors `command.clj read-only?` for the
    /// R1a command set: reads replay safely, writes do not (unless they
    /// carry client-op metadata, which the tx path sets).
    pub fn read_only(&self) -> bool {
        !self.writing && READ_ONLY_COMMANDS.contains(&self.ty.as_ref())
    }

    /// Mirrors `command.clj supports-client-op?`: only these write
    /// commands are deduplicated server-side when they carry complete
    /// client-op metadata.
    pub fn supports_client_op(&self) -> bool {
        CLIENT_OP_COMMANDS.contains(&self.ty.as_ref())
    }

    /// Mirror of `client.ha/transport-replay-safe?`: a failed request
    /// may be replayed unchanged only when it is a non-writing
    /// read-only command, or a client-op command carrying a non-blank
    /// id and hash plus a keyword response kind. Anything else is
    /// outcome-unknown after a transport failure.
    pub fn transport_replay_safe(&self) -> bool {
        self.read_only()
            || (self.supports_client_op()
                && non_blank_field(self, "client-op-id")
                && non_blank_field(self, "client-op-hash")
                && matches!(self.field("client-op-response-kind"), Some(N::Keyword(_))))
    }

    /// Database this request targets: `:db-name` field, else
    /// `args[0]` when it is a string (the store wire shape).
    pub fn db_name(&self) -> Option<String> {
        match self.field("db-name") {
            Some(N::Text(s)) => Some(s.clone()),
            _ => match self.field("args") {
                Some(N::Vector(items)) => match items.first() {
                    Some(N::Text(s)) => Some(s.clone()),
                    _ => None,
                },
                _ => None,
            },
        }
    }

    pub fn has_client_op(&self) -> bool {
        self.fields
            .iter()
            .any(|(k, _)| k.as_ref() == "client-op-id")
    }

    pub fn field(&self, key: &str) -> Option<&N> {
        self.fields
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .map(|(_, v)| v)
    }

    pub fn to_nippy(&self) -> N {
        let mut entries: Vec<(N, N)> = vec![(kw("type"), N::Keyword(self.ty.clone()))];
        for (k, v) in &self.fields {
            // `:prepare-id` is reserved for the prepared-request
            // implementation (set from `prepared_id` during exchange,
            // alongside fingerprint-cache updates). A raw user-supplied
            // field would register/replace a server handle without
            // updating the local cache, desyncing later
            // execute-prepared calls onto the wrong binding — drop it.
            if k.as_ref() == "prepare-id" {
                continue;
            }
            entries.push((N::Keyword(k.clone()), v.clone()));
        }
        // The JVM always sends :writing? (it selects an existing
        // transaction store server-side); mirror that exactly.
        entries.push((kw("writing?"), N::Bool(self.writing)));
        N::Map(entries)
    }

    pub fn is_write(&self) -> bool {
        self.writing || self.ha_write()
    }

    /// Mirrors `command.clj ha-write?`: only the leader of an HA
    /// database admits this command.
    pub fn ha_write(&self) -> bool {
        HA_WRITE_COMMANDS.contains(&self.ty.as_ref())
    }
}

/// Commands classified read-only for replay purposes (subset of
/// `command.clj properties` covering the R1a surface; unknown commands
/// are treated as writes, never assumed safe).
pub static READ_ONLY_COMMANDS: &[&str] = &[
    "q",
    "pull",
    "pull-many",
    "explain",
    "db-info",
    "last-modified",
    "schema",
    "rschema",
    "schema-snapshot",
    "opts",
    "closed?",
    "max-tx",
    "init-max-eid",
    "datom-count",
    "e-datoms",
    "e-first-datom",
    "av-datoms",
    "av-first-datom",
    "av-first-e",
    "ea-first-datom",
    "ea-first-v",
    "v-datoms",
    "size-filter",
    "head-filter",
    "tail-filter",
    "slice-filter",
    "rslice-filter",
    "head",
    "tail",
    "slice",
    "rslice",
    "size",
    "a-size",
    "e-size",
    "av-size",
    "v-size",
    "fetch",
    "populated?",
    "list-databases",
    "list-databases-in-use",
    "admin-status",
    "db-changes",
    "list-users",
    "list-roles",
    "list-user-roles",
    "list-role-permissions",
    "list-user-permissions",
    "query-system",
    "show-clients",
    "get-env-flags",
    "ha-watermark",
    "txlog-watermarks",
    "open-tx-log",
    "open-tx-log-rows",
    "open-tx-log-batch",
    "read-commit-marker",
    "verify-commit-marker!",
    "list-snapshots",
    "snapshot-scheduler-state",
    "txlog-retention-state",
    "replica-status",
    "stat",
    "kv-read-cache-token",
    "entries",
    "list-dbis",
    "batch-kv",
    "visit-key-range",
    "get-some",
    "range-filter",
    "range-keep",
    "range-some",
    "range-filter-count",
    "visit",
    "visit-list",
    "list-range-filter",
    "list-range-some",
    "list-range-keep",
    "list-range-filter-count",
    "visit-list-range",
    "get-value",
    "get-rank",
    "get-by-rank",
    "sample-kv",
    "get-first",
    "get-first-n",
    "get-range",
    "key-range",
    "key-range-count",
    "key-range-list-count",
    "range-count",
    "get-list",
    "list-count",
    "in-list?",
    "list-range",
    "list-range-count",
    "list-range-first",
    "list-range-first-n",
    "custom-range-page",
    "fulltext-datoms",
    "doc-indexed?",
    "doc-count",
    "search",
    "vecs-info",
    "vec-indexed?",
    "search-vec",
];

fn non_blank_field(req: &Request, key: &str) -> bool {
    match req.field(key) {
        Some(N::Text(s) | N::Symbol(s)) => !s.trim().is_empty(),
        Some(N::Uuid(_)) => true,
        _ => false,
    }
}

/// Commands whose writes the server deduplicates when they carry
/// client-op metadata (`command.clj` `:client-op? true`).
pub static CLIENT_OP_COMMANDS: &[&str] = &[
    "tx-data",
    "tx-data+db-info",
    "tx-data-prepared",
    "tx-data-ack",
    "transact-kv",
    "update-kv",
];

/// Commands that need HA write admission (`command.clj` `:ha-write?
/// true`). Only the leader of an HA database admits them.
pub static HA_WRITE_COMMANDS: &[&str] = &[
    "set-schema",
    "index-attr",
    "datalog-register-type",
    "swap-attr",
    "del-attr",
    "rename-attr",
    "load-datoms",
    "tx-data",
    "tx-data+db-info",
    "tx-data-prepared",
    "tx-data-ack",
    "open-transact",
    "close-transact",
    "abort-transact",
    "set-env-flags",
    "analyze",
    "open-dbi",
    "register-type",
    "clear-dbi",
    "drop-dbi",
    "open-transact-kv",
    "close-transact-kv",
    "abort-transact-kv",
    "transact-kv",
    "update-kv",
    "new-search-engine",
    "add-doc",
    "remove-doc",
    "clear-docs",
    "search-re-index",
    "new-vector-index",
    "add-vec",
    "remove-vec",
    "persist-vecs",
    "close-vecs",
    "clear-vecs",
    "vec-re-index",
    "kv-re-index",
    "datalog-re-index",
];

/// A server response map.
#[derive(Clone, Debug, PartialEq)]
pub enum Response {
    Complete(N),
    Error(Error),
    Reopen { db_name: String, db_type: String },
    Reconnect,
    AuthenticationOk { client_id: N },
    CopyIn,
    CopyOut(N),
    CopyDone,
}

impl Response {
    pub fn from_nippy(value: &N) -> Result<Self> {
        let ty = match field(value, "type") {
            Some(N::Keyword(k)) => k.clone(),
            _ => {
                return Err(Error::new(
                    ErrorKind::Protocol("response without :type".into()),
                    "Expected a response map with :type",
                ));
            }
        };
        Ok(match ty.as_ref() {
            "command-complete" => {
                Response::Complete(field(value, "result").cloned().unwrap_or(N::Null))
            }
            "error-response" => {
                let message = match field(value, "message") {
                    Some(N::Text(s)) => s.clone(),
                    _ => String::new(),
                };
                let data = match field(value, "err-data") {
                    Some(N::Map(entries)) => entries
                        .iter()
                        .filter_map(|(k, v)| match (k, v) {
                            (N::Keyword(k), v) => match Value::try_from(v.clone()) {
                                Ok(v) => Some((k.clone(), v)),
                                Err(_) => None,
                            },
                            _ => None,
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                Response::Error(Error::from_response(&message, &data))
            }
            "reopen" => Response::Reopen {
                db_name: text_field(value, "db-name"),
                db_type: text_field(value, "db-type"),
            },
            "reconnect" => Response::Reconnect,
            "authentication-ok" => Response::AuthenticationOk {
                client_id: field(value, "client-id").cloned().unwrap_or(N::Null),
            },
            "copy-in-response" => Response::CopyIn,
            "copy-out-response" => Response::CopyOut(value.clone()),
            "copy-done" => Response::CopyDone,
            other => {
                return Err(Error::new(
                    ErrorKind::Protocol(format!("unknown response type {other}")),
                    format!("Unknown response type {other}"),
                ));
            }
        })
    }
}

fn text_field(value: &N, key: &str) -> String {
    match field(value, key) {
        Some(N::Text(s)) => s.clone(),
        Some(N::Keyword(k)) => k.to_string(),
        _ => String::new(),
    }
}

/// Convert a Nippy result into the public value model (normalize or
/// refuse, per `doc/rust-api.md`).
pub fn into_value(value: N) -> Result<Value> {
    Value::try_from(value).map_err(Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx_req(ty: &str, id: bool, hash: bool, kind: bool) -> Request {
        let mut req = Request::new(ty);
        if id {
            req = req.with("client-op-id", N::Uuid([7u8; 16]));
        }
        if hash {
            req = req.with("client-op-hash", N::Text("abc123".into()));
        }
        if kind {
            req = req.with("client-op-response-kind", kw("tx-data+db-info"));
        }
        req
    }

    #[test]
    fn replay_safety_mirrors_jvm_transport_replay_safe() {
        // Non-writing read-only: safe.
        assert!(Request::new("q").transport_replay_safe());
        // Writing read-only type (inside a transaction): not safe by
        // the read branch.
        assert!(!Request::new("q").writing(true).transport_replay_safe());
        // Complete client-op metadata on a supporting type: safe.
        assert!(tx_req("tx-data+db-info", true, true, true).transport_replay_safe());
        assert!(tx_req("transact-kv", true, true, true).transport_replay_safe());
        // Missing hash or kind: unsafe.
        assert!(!tx_req("tx-data+db-info", true, false, true).transport_replay_safe());
        assert!(!tx_req("tx-data+db-info", true, true, false).transport_replay_safe());
        assert!(!tx_req("tx-data+db-info", false, true, true).transport_replay_safe());
        // Complete metadata on a non-supporting write: unsafe.
        assert!(!tx_req("set-schema", true, true, true).transport_replay_safe());
        // Blank hash: unsafe.
        let blank =
            tx_req("tx-data", true, false, true).with("client-op-hash", N::Text("  ".into()));
        assert!(!blank.transport_replay_safe());
    }

    #[test]
    fn db_name_comes_from_field_or_args_head() {
        let by_field = Request::new("open").with("db-name", N::Text("db1".into()));
        assert_eq!(by_field.db_name().as_deref(), Some("db1"));
        let by_args =
            Request::new("tx-data").with("args", N::Vector(vec![N::Text("db2".into()), N::Null]));
        assert_eq!(by_args.db_name().as_deref(), Some("db2"));
        assert_eq!(Request::new("q").db_name(), None);
    }
}

#[cfg(test)]
mod reserved_field_tests {
    use super::*;

    fn has_prepare_id(req: &Request) -> bool {
        match req.to_nippy() {
            N::Map(entries) => entries
                .iter()
                .any(|(k, _)| matches!(k, N::Keyword(name) if name.as_ref() == "prepare-id")),
            _ => false,
        }
    }

    #[test]
    fn user_supplied_prepare_id_is_stripped_from_wire() {
        // Via the builder...
        let via_with = Request::new("q").with("prepare-id", N::Long(10));
        assert!(!has_prepare_id(&via_with));
        // ...and via direct field mutation (fields are exposed).
        let mut direct = Request::new("q");
        direct
            .fields
            .push((Keyword::from("prepare-id"), N::Long(10)));
        assert!(!has_prepare_id(&direct));
        // The sanctioned path is unaffected: prepared_id is carried
        // separately and emitted by the exchange layer, not fields.
        let sanctioned = Request::new("q").prepared(10);
        assert_eq!(sanctioned.prepared_id, Some(10));
    }
}

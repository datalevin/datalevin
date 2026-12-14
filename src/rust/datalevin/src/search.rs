//! Full-text search over a remote KV store. Indexing and analysis run
//! on the server.

use crate::{Error, ErrorKind, KvDatabase, Result, Value, client_request, to_nippy};
use datalevin_codec::nippy::Value as NippyValue;

/// The full-text search engine of one KV store. Document references are
/// any values the caller chooses.
#[derive(Clone, Debug)]
pub struct SearchEngine {
    store: KvDatabase,
}

impl KvDatabase {
    /// Open the store's search engine, creating its index when absent.
    /// Options are a map such as `{:index-position? true}`. The server
    /// keeps one engine for a store and refuses options that differ
    /// from the live engine's. An `:analyzer` function is Clojure
    /// source and cannot be passed from Rust.
    pub fn search_engine(&self, opts: Option<&Value>) -> Result<SearchEngine> {
        let engine = SearchEngine {
            store: self.clone(),
        };
        engine.call("new-search-engine", &[opts.unwrap_or(&Value::Nil)])?;
        Ok(engine)
    }
}

impl SearchEngine {
    fn call(&self, op: &str, args: &[&Value]) -> Result<Value> {
        let args = args
            .iter()
            .map(|arg| to_nippy(arg))
            .collect::<Result<_>>()?;
        let req = client_request(op, self.store.name(), Some(NippyValue::Vector(args)));
        self.store.conn.client()?.call(&req).map_err(Error::from)
    }

    /// Index a document, replacing one with the same reference.
    pub fn add_doc(&self, doc_ref: &Value, text: &str) -> Result<()> {
        self.call("add-doc", &[doc_ref, &Value::from(text)])?;
        Ok(())
    }

    pub fn remove_doc(&self, doc_ref: &Value) -> Result<()> {
        self.call("remove-doc", &[doc_ref])?;
        Ok(())
    }

    /// Remove every document.
    pub fn clear_docs(&self) -> Result<()> {
        self.call("clear-docs", &[])?;
        Ok(())
    }

    pub fn doc_indexed(&self, doc_ref: &Value) -> Result<bool> {
        let indexed = self.call("doc-indexed?", &[doc_ref])?;
        Ok(!matches!(indexed, Value::Nil | Value::Bool(false)))
    }

    pub fn doc_count(&self) -> Result<i64> {
        match self.call("doc-count", &[])? {
            Value::Long(count) => Ok(count),
            other => Err(unexpected("doc-count", &other)),
        }
    }

    /// Search, best match first. Each result is a document reference,
    /// or a vector starting with one when `opts` asks for more through
    /// `:display`. `query` is a string or a search expression.
    pub fn search(&self, query: &Value, opts: Option<&Value>) -> Result<Vec<Value>> {
        let no_opts = Value::Map(Vec::new());
        match self.call("search", &[query, opts.unwrap_or(&no_opts)])? {
            Value::Nil => Ok(Vec::new()),
            Value::Vector(items) | Value::List(items) => Ok(items),
            other => Err(unexpected("search", &other)),
        }
    }
}

fn unexpected(op: &str, value: &Value) -> Error {
    Error::new(
        ErrorKind::Protocol(format!("unexpected {op} result {value:?}")),
        format!("Unexpected {op} result"),
    )
}

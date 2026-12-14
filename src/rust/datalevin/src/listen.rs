//! Database change subscriptions, the JVM's `listen-db!`.

use crate::{Database, Error, ErrorKind, Keyword, Result, Value};
use datalevin_client::{Client, keyword};
use datalevin_codec::nippy::Value as NippyValue;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, ThreadId};
use std::time::Duration;

/// One server-side wait. It bounds how long a stopped listener lingers.
const POLL_MS: u64 = 1000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_WAIT: Duration = Duration::from_secs(2);

/// What a change subscription reports.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum DbEvent {
    /// The database has committed at least one change since the last
    /// event. Commits that arrive close together share an event.
    Changed { db_name: String },
    /// The subscription has failed, and this is its last event. The
    /// server sends this when the user loses access to the database.
    Failed { db_name: String, error: Error },
}

/// A running subscription, from [`Database::on_change`]. It ends when
/// this is stopped or dropped, or when its connection is closed.
#[must_use = "dropping a subscription stops it"]
pub struct Subscription {
    running: Arc<AtomicBool>,
    thread: ThreadId,
    finished: Receiver<()>,
}

impl Subscription {
    /// Stop, then wait up to two seconds for a callback in progress.
    /// No callback starts after this returns. A callback may stop its
    /// own subscription, which does not wait.
    pub fn stop(self) {
        self.running.store(false, Ordering::SeqCst);
        if thread::current().id() != self.thread {
            // The thread drops its sender when it ends, so an error
            // here means finished or out of time.
            let _ = self.finished.recv_timeout(STOP_WAIT);
        }
    }

    /// Whether events can still arrive. False once stopped or failed.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.running.store(false, Ordering::SeqCst);
    }
}

struct Listener<F> {
    client: Client,
    db: Database,
    running: Arc<AtomicBool>,
    callback: F,
    _finished: Sender<()>,
}

impl<F: FnMut(DbEvent)> Listener<F> {
    fn active(&self) -> bool {
        self.running.load(Ordering::SeqCst) && !self.db.conn.is_closed()
    }

    /// A panicking callback loses its event, not the subscription.
    fn notify(&mut self, event: DbEvent) {
        if self.active() {
            let callback = &mut self.callback;
            let _ = catch_unwind(AssertUnwindSafe(|| callback(event)));
        }
    }

    fn run(mut self, mut token: [u8; 16]) {
        while self.active() {
            match poll(&self.client, &self.db.name, Some(token), POLL_MS) {
                Ok((next, changed)) => {
                    token = next;
                    if changed {
                        let db_name = self.db.name.clone();
                        self.notify(DbEvent::Changed { db_name });
                    }
                }
                Err(error) => {
                    let db_name = self.db.name.clone();
                    self.notify(DbEvent::Failed { db_name, error });
                    break;
                }
            }
        }
        self.running.store(false, Ordering::SeqCst);
        self.client.close();
    }
}

/// One `:db-changes` round: the current token, and whether it differs
/// from the one given.
fn poll(client: &Client, db: &str, token: Option<[u8; 16]>, ms: u64) -> Result<([u8; 16], bool)> {
    let result = client.listen_changes(db, token.map(NippyValue::Uuid), ms)?;
    let field = |name: &str| -> Option<&Value> {
        let name: Keyword = keyword(name);
        match &result {
            Value::Map(entries) => entries
                .iter()
                .find(|(key, _)| matches!(key, Value::Keyword(key) if *key == name))
                .map(|(_, value)| value),
            _ => None,
        }
    };
    match (field("token"), field("changed?")) {
        (Some(Value::Uuid(token)), Some(Value::Bool(changed))) => Ok((*token, *changed)),
        _ => Err(Error::new(
            ErrorKind::Protocol(format!("unexpected db-changes result {result:?}")),
            "Unexpected db-changes result",
        )),
    }
}

impl Database {
    /// Call `callback` after each committed change to this database, by
    /// any client. An event says only that something changed; read the
    /// database to see what.
    ///
    /// The callback runs on a thread of its own, over a connection of
    /// its own, so it may use this database. Changes committed before
    /// this returns are not reported.
    pub fn on_change<F>(&self, callback: F) -> Result<Subscription>
    where
        F: FnMut(DbEvent) + Send + 'static,
    {
        self.conn.check_open()?;
        let client = self.conn.one_connection_client(REQUEST_TIMEOUT)?;
        let token = match poll(&client, &self.name, None, 0) {
            Ok((token, _)) => token,
            Err(error) => {
                client.close();
                return Err(error);
            }
        };
        let running = Arc::new(AtomicBool::new(true));
        let (sender, finished) = channel();
        let listener = Listener {
            client,
            db: self.clone(),
            running: running.clone(),
            callback,
            _finished: sender,
        };
        let thread = thread::Builder::new()
            .name(format!("datalevin-db-listener-{}", self.name))
            .spawn(move || listener.run(token))
            .map_err(|error| {
                let message = format!("Unable to start a database listener: {error}");
                Error::new(ErrorKind::Transport(message.clone()), message)
            })?;
        Ok(Subscription {
            running,
            thread: thread.thread().id(),
            finished,
        })
    }
}

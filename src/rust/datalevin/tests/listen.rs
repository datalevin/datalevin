#![cfg(feature = "client")]
//! Change subscriptions against a live JVM server; see `remote.rs` for
//! how to run them.

use datalevin::{Connection, Database, DbEvent, ErrorKind, Subscription, Value};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const EVENT_WAIT: Duration = Duration::from_secs(5);
const QUIET_WAIT: Duration = Duration::from_millis(300);

fn connect() -> Connection {
    let addr = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set when running live tests with --ignored");
    Connection::connect_remote_with(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        Duration::from_secs(30),
    )
    .expect("connect")
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

fn write(db: &Database, value: &str) {
    let tx = format!("[{{:db/id 1 :value \"{value}\"}}]");
    let tx = datalevin_codec::edn::read_string(&tx).expect("edn");
    db.transact(&tx).expect("transact");
}

fn read(db: &Database) -> Value {
    db.query("[:find ?v . :where [1 :value ?v]]")
        .expect("query")
}

fn quiet<T>(events: &Receiver<T>) -> bool {
    events.recv_timeout(QUIET_WAIT).is_err()
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_callback_can_use_the_database_and_survives_a_panic() {
    let name = unique("listen-callback");
    let writer = connect().database(&name).expect("open");
    let reader = connect().database(&name).expect("open");
    let (send, results) = channel();
    let db = reader.clone();
    let subscription = reader
        .on_change(move |event| {
            assert!(matches!(event, DbEvent::Changed { .. }));
            let value = read(&db);
            let bad = value == Value::from("bad");
            send.send(value).expect("send");
            assert!(!bad, "expected panic in a callback");
        })
        .expect("listen");
    for value in ["first", "bad", "last"] {
        write(&writer, value);
        assert_eq!(results.recv_timeout(EVENT_WAIT), Ok(Value::from(value)));
    }
    assert!(subscription.is_running());
    subscription.stop();
    write(&writer, "after stop");
    // The stopped thread has dropped the callback, and its sender.
    assert_eq!(
        results.recv_timeout(EVENT_WAIT),
        Err(RecvTimeoutError::Disconnected)
    );
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_callback_can_stop_its_own_subscription() {
    let db = connect().database(&unique("listen-self")).expect("open");
    let slot: Arc<Mutex<Option<Subscription>>> = Arc::default();
    let (send, results) = channel();
    let own = slot.clone();
    let mut slot_guard = slot.lock().expect("lock");
    let subscription = db
        .on_change(move |_| {
            let started = Instant::now();
            own.lock().expect("lock").take().expect("own").stop();
            send.send(started.elapsed()).expect("send");
        })
        .expect("listen");
    *slot_guard = Some(subscription);
    drop(slot_guard);
    write(&db, "one");
    let took = results.recv_timeout(EVENT_WAIT).expect("event");
    assert!(took < Duration::from_secs(1), "waited {took:?} for itself");
    write(&db, "two");
    assert!(quiet(&results));
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn dropping_or_closing_ends_a_subscription() {
    let name = unique("listen-end");
    let writer = connect().database(&name).expect("open");
    let conn = connect();
    let reader = conn.database(&name).expect("open");
    let listen = |db: &Database| -> (Subscription, Receiver<DbEvent>) {
        let (send, events): (Sender<DbEvent>, _) = channel();
        let subscription = db
            .on_change(move |event| {
                let _ = send.send(event);
            })
            .expect("listen");
        (subscription, events)
    };
    let (dropped, dropped_events) = listen(&reader);
    let (_held, events) = listen(&reader);
    drop(dropped);
    write(&writer, "one");
    assert_eq!(
        events.recv_timeout(EVENT_WAIT),
        Ok(DbEvent::Changed { db_name: name })
    );
    assert!(quiet(&dropped_events));
    conn.close();
    write(&writer, "two");
    assert!(quiet(&events));
    let error = reader.on_change(|_| {}).err().expect("refused");
    assert_eq!(error.kind, ErrorKind::Closed);
}

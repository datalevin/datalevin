#![cfg(feature = "client")]

use datalevin::{ClientConfig, Connection, ErrorKind, Value, WireOpts};
use datalevin_client::frame::{read_frame, write_frame};
use datalevin_client::message::{field, kw};
use datalevin_codec::nippy::Value as N;
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);
const TX: &str = "tx-data+db-info";

fn read_message(stream: &mut TcpStream) -> N {
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    read_frame(stream, &WireOpts::default())
        .unwrap()
        .unwrap()
        .value
}

fn receive(stream: &mut TcpStream, ty: &str) -> N {
    let message = read_message(stream);
    assert_eq!(field(&message, "type"), Some(&kw(ty)));
    message
}

fn reply(stream: &mut TcpStream, ty: &str, field: Option<(&str, N)>) {
    let mut entries = vec![(kw("type"), kw(ty))];
    if let Some((key, value)) = field {
        entries.push((kw(key), value));
    }
    write_frame(stream, &N::Map(entries), &WireOpts::default()).unwrap();
}

fn authenticate(listener: &TcpListener) {
    let mut stream = listener.accept().unwrap().0;
    receive(&mut stream, "authentication");
    reply(
        &mut stream,
        "authentication-ok",
        Some(("client-id", N::Uuid([1; 16]))),
    );
}

fn register(listener: &TcpListener) -> TcpStream {
    let mut stream = listener.accept().unwrap().0;
    receive(&mut stream, "set-client-id");
    reply(&mut stream, "set-client-id-ok", None);
    stream
}

#[test]
fn explicit_transactions_reuse_the_session_after_idle_socket_closure() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (closed, wait_for_close) = std::sync::mpsc::channel();
    let server = thread::spawn(move || {
        authenticate(&listener);
        let mut regular = register(&listener);
        receive(&mut regular, "open-kv");
        reply(&mut regular, "command-complete", None);

        authenticate(&listener);
        let mut writer = register(&listener);
        for finish in ["abort-transact-kv", "close-transact-kv"] {
            receive(&mut writer, "open-transact-kv");
            reply(&mut writer, "command-complete", None);
            receive(&mut writer, finish);
            reply(&mut writer, "command-complete", None);
        }
        writer.shutdown(std::net::Shutdown::Both).unwrap();
        closed.send(()).unwrap();

        let mut writer = register(&listener);
        receive(&mut writer, "open-transact-kv");
        // Exercise a socket loss after sending the open as well as an
        // already closed idle socket. Both recover under the same session.
        drop(writer);
        let mut writer = register(&listener);
        receive(&mut writer, "open-transact-kv");
        reply(&mut writer, "command-complete", None);
        receive(&mut writer, "close-transact-kv");
        reply(&mut writer, "command-complete", None);
        receive(&mut writer, "disconnect");
        receive(&mut regular, "disconnect");
    });
    let conn = Connection::connect_with_config(ClientConfig {
        addr,
        timeout: TIMEOUT,
        pool_size: 1,
        ..ClientConfig::default()
    })
    .unwrap();
    let store = conn.kv_database("kv", None).unwrap();
    store.open_transaction().unwrap().abort().unwrap();
    store.open_transaction().unwrap().commit().unwrap();
    wait_for_close.recv_timeout(TIMEOUT).unwrap();
    store.open_transaction().unwrap().commit().unwrap();
    conn.close();
    server.join().unwrap();
}

#[test]
fn lost_read_and_write_replies_try_the_next_member() {
    let home = TcpListener::bind("127.0.0.1:0").unwrap();
    let unavailable = TcpListener::bind("127.0.0.1:0").unwrap();
    let leader = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = home.local_addr().unwrap().to_string();
    let members = N::Vector(vec![
        N::Text(unavailable.local_addr().unwrap().to_string()),
        N::Text(leader.local_addr().unwrap().to_string()),
    ]);
    let home = thread::spawn(move || {
        authenticate(&home);
        let mut stream = register(&home);
        receive(&mut stream, "open");
        let result = N::Map(vec![(kw("ha-retry-endpoints"), members)]);
        reply(&mut stream, "command-complete", Some(("result", result)));
        authenticate(&home);
        let mut transaction_stream = register(&home);

        let mut dropped = Vec::new();
        loop {
            let request = read_message(&mut stream);
            if field(&request, "type") == Some(&kw("disconnect")) {
                receive(&mut transaction_stream, "disconnect");
                return dropped;
            }
            dropped.push(request);
            drop(stream);
            stream = register(&home);
        }
    });
    let unavailable = thread::spawn(move || {
        authenticate(&unavailable);
        let mut stream = register(&unavailable);
        receive(&mut stream, "q");
        reply(
            &mut stream,
            "reopen",
            Some(("db-name", N::Text("ha-db".into()))),
        );
        receive(&mut stream, "open");
        drop(stream);
        receive(&mut register(&unavailable), "disconnect");

        authenticate(&unavailable);
        let mut stream = register(&unavailable);
        let replay = receive(&mut stream, TX);
        drop(stream);
        receive(&mut register(&unavailable), "disconnect");
        replay
    });
    let leader = thread::spawn(move || {
        authenticate(&leader);
        let mut stream = register(&leader);
        receive(&mut stream, "q");
        reply(
            &mut stream,
            "command-complete",
            Some(("result", N::Long(42))),
        );
        let replay = receive(&mut stream, TX);
        reply(
            &mut stream,
            "command-complete",
            Some(("result", N::Map(vec![]))),
        );
        receive(&mut stream, "disconnect");
        replay
    });

    let conn = Connection::connect_with_config(ClientConfig {
        addr,
        timeout: Duration::from_secs(2),
        pool_size: 1,
        ..ClientConfig::default()
    })
    .expect("connect to home member");
    let db = conn.database("ha-db").expect("open database");
    let read = db.query("[:find ?e . :where [?e :name]]");
    let write = db.transact_with_op(&Value::Vector(vec![]), [7; 16]);
    conn.close();

    assert_eq!(read.expect("read from alternate member"), Value::Long(42));
    assert_eq!(
        write.expect("write on alternate member"),
        Value::Map(vec![])
    );
    let dropped = home.join().unwrap();
    assert_eq!(
        dropped.len(),
        2,
        "one read and one write on the home member"
    );
    assert_eq!(field(&dropped[0], "type"), Some(&kw("q")));
    assert_eq!(dropped[1], unavailable.join().unwrap());
    assert_eq!(dropped[1], leader.join().unwrap());
}

#[test]
fn lost_write_reply_then_failed_ha_reopen_preserves_operation() {
    let home = TcpListener::bind("127.0.0.1:0").unwrap();
    let alternate = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = home.local_addr().unwrap().to_string();
    let alternate_addr = alternate.local_addr().unwrap().to_string();
    let members = N::Vector(vec![N::Text(alternate_addr.clone())]);
    let home = thread::spawn(move || {
        authenticate(&home);
        let mut stream = register(&home);
        receive(&mut stream, "open");
        let result = N::Map(vec![(kw("ha-retry-endpoints"), members)]);
        reply(&mut stream, "command-complete", Some(("result", result)));
        authenticate(&home);
        let _transaction_stream = register(&home);
        receive(&mut stream, TX)
    });
    let alternate = thread::spawn(move || {
        authenticate(&alternate);
        let mut stream = register(&alternate);
        let retried = receive(&mut stream, TX);
        reply(
            &mut stream,
            "reopen",
            Some(("db-name", N::Text("ha-db".into()))),
        );
        receive(&mut stream, "open");
        reply(
            &mut stream,
            "error-response",
            Some(("message", N::Text("cannot open".into()))),
        );
        retried
    });

    let conn = Connection::connect_with_config(ClientConfig {
        addr: addr.clone(),
        timeout: TIMEOUT,
        pool_size: 1,
        ..ClientConfig::default()
    })
    .expect("connect to home member");
    let db = conn.database("ha-db").expect("open database");
    let op_id = [7; 16];
    let err = db
        .transact_with_op(&Value::Vector(vec![]), op_id)
        .expect_err("the original write outcome is unknown");
    assert_eq!(err.kind, ErrorKind::WriteIndeterminate, "{err:?}");
    assert_eq!(err.client_op_id(), Some(op_id));
    let data = |key: &str| {
        err.data
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .map(|(_, v)| v)
    };
    assert_eq!(data("endpoint"), Some(&Value::String(addr)));
    let reopen_error = "Unable to open database: ha-db cannot open";
    assert_eq!(
        data("ha-retry-attempts"),
        Some(&Value::Vector(vec![Value::Map(vec![
            (
                Value::Keyword("endpoint".into()),
                Value::String(alternate_addr)
            ),
            (
                Value::Keyword("type".into()),
                Value::Keyword("exception".into())
            ),
            (
                Value::Keyword("message".into()),
                Value::String(reopen_error.into())
            ),
        ])]))
    );

    let original = home.join().unwrap();
    let retried = alternate.join().unwrap();
    for key in ["client-op-id", "client-op-hash", "client-op-response-kind"] {
        let value = field(&original, key).expect("original operation metadata");
        assert_eq!(field(&retried, key), Some(value));
        assert_eq!(data(key), Some(&Value::try_from(value.clone()).unwrap()));
    }
}

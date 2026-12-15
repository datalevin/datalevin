#![cfg(feature = "client")]
//! What the facade sends, seen by a proxy in front of a live JVM server.
//! Results alone cannot show that compression or a prepared handle was
//! used. See `remote.rs` for how to run these.

use datalevin::{ClientConfig, Connection, Value, WireOpts};
use datalevin_client::frame::{FLAG_ZSTD, HEADER_SIZE, read_frame};
use datalevin_codec::nippy::Value as Nippy;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Frames = Arc<Mutex<Vec<Vec<u8>>>>;

fn relay(mut from: TcpStream, mut to: TcpStream, seen: Frames) {
    loop {
        let mut frame = vec![0u8; HEADER_SIZE];
        if from.read_exact(&mut frame).is_err() {
            break;
        }
        let total = u32::from_be_bytes(frame[1..].try_into().expect("length")) as usize;
        frame.resize(total, 0);
        if from.read_exact(&mut frame[HEADER_SIZE..]).is_err() {
            break;
        }
        seen.lock().expect("lock").push(frame.clone());
        if to.write_all(&frame).is_err() {
            break;
        }
    }
    let _ = to.shutdown(std::net::Shutdown::Both);
}

/// The proxy's address, and the requests and replies that pass it.
fn proxy() -> (String, Frames, Frames) {
    let server = std::env::var("DATALEVIN_TEST_SERVER")
        .expect("DATALEVIN_TEST_SERVER must be set when running live tests with --ignored");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address").to_string();
    let (requests, replies) = (Frames::default(), Frames::default());
    let seen = (requests.clone(), replies.clone());
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let upstream = TcpStream::connect(&server).expect("connect upstream");
            let back = (
                upstream.try_clone().expect("clone"),
                client.try_clone().expect("clone"),
            );
            let (requests, replies) = seen.clone();
            std::thread::spawn(move || relay(client, upstream, requests));
            std::thread::spawn(move || relay(back.0, back.1, replies));
        }
    });
    (addr, requests, replies)
}

fn connect(addr: String, wire: WireOpts) -> Connection {
    Connection::connect_with_config(ClientConfig {
        addr,
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        timeout: Duration::from_secs(30),
        pool_size: 1,
        wire,
        ..ClientConfig::default()
    })
    .expect("connect")
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

fn edn(text: &str) -> Value {
    datalevin_codec::edn::read_string(text).expect("edn")
}

fn compressed(frames: &Frames) -> usize {
    let frames = frames.lock().expect("lock");
    frames.iter().filter(|f| f[0] & FLAG_ZSTD != 0).count()
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn compression_options_change_the_frames_both_ways() {
    for compression in [false, true] {
        let (addr, requests, replies) = proxy();
        let wire = WireOpts {
            compression,
            compression_threshold: 0,
            ..WireOpts::default()
        };
        let db = connect(addr, wire)
            .database(&unique("wire-zstd"))
            .expect("open");
        let text = "compressible ".repeat(500);
        db.transact(&edn(&format!("[{{:db/id 1 :text \"{text}\"}}]")))
            .expect("transact");
        assert_eq!(
            db.query("[:find ?t . :where [1 :text ?t]]").expect("query"),
            Value::from(text.as_str())
        );
        assert_eq!(compressed(&requests) > 0, compression, "requests");
        assert_eq!(compressed(&replies) > 0, compression, "replies");
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn a_prepared_pull_sends_its_pattern_once() {
    let (addr, requests, _) = proxy();
    let db = connect(addr, WireOpts::default())
        .database(&unique("wire-pull"))
        .expect("open");
    db.transact(&edn("[{:db/id 1 :name \"a\"} {:db/id 2 :name \"b\"}]"))
        .expect("transact");
    let prepared = db.prepare_pull(&edn("[:name]")).expect("prepare");
    requests.lock().expect("lock").clear();
    for (entity, expected) in [(1, "{:name \"a\"}"), (2, "{:name \"b\"}"), (9, "nil")] {
        let pulled = prepared.execute(&Value::Long(entity)).expect("pull");
        assert_eq!(pulled, edn(expected));
    }
    let types: Vec<String> = requests
        .lock()
        .expect("lock")
        .iter()
        .map(|bytes| {
            let frame = read_frame(&mut bytes.as_slice(), &WireOpts::default())
                .expect("frame")
                .expect("one frame");
            match datalevin_client::message::field(&frame.value, "type") {
                Some(Nippy::Keyword(kind)) => kind.to_string(),
                other => panic!("unexpected request type {other:?}"),
            }
        })
        .collect();
    assert_eq!(types, ["pull", "execute-prepared", "execute-prepared"]);
}

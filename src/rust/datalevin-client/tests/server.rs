//! Integration tests against a live JVM Datalevin server. Marked
//! `#[ignore]` so a plain `cargo test` reports them as ignored
//! (never silently passed); run explicitly with
//! `--ignored` and DATALEVIN_TEST_SERVER set to a running JVM
//! server's host:port (default datalevin/datalevin user).

use datalevin_client::connection::Connection;
use datalevin_client::frame::WireOpts;
use datalevin_client::message::Request;
use datalevin_codec::nippy::Value as N;
use std::time::{Duration, Instant};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

fn kw(s: &str) -> N {
    N::Keyword(s.into())
}
fn txt(s: &str) -> N {
    N::Text(s.into())
}

fn server_addr() -> String {
    std::env::var("DATALEVIN_TEST_SERVER").expect(
        "DATALEVIN_TEST_SERVER must be set when running live tests          with --ignored (start a JVM server first)",
    )
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn handshake_transact_query_against_jvm_server() {
    let addr = server_addr();
    let opts = WireOpts {
        compression: true,
        ..WireOpts::default()
    };
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        opts,
        Duration::from_secs(30),
    )
    .expect("connect + set-client-id + authenticate");
    assert!(conn.client_id.is_some());
    assert!(conn.capabilities.prepared_query);

    let db = format!(
        "r1a-probe-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let db = db.as_str();
    let schema = N::Map(vec![(
        kw("user/name"),
        N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let open = Request::new("open")
        .with("db-name", txt(db))
        .with("schema", schema)
        .with("return-db-info?", N::Bool(true))
        .with("opts", N::Map(vec![(kw("db-name"), txt(db))]));
    let opened = conn.exchange(&open, deadline()).expect("open");
    assert!(
        matches!(opened, datalevin_client::message::Response::Complete(_)),
        "{opened:?}"
    );

    let tx = N::Vector(vec![N::Map(vec![
        (kw("db/id"), N::Long(-1)),
        (kw("user/name"), txt("alice")),
    ])]);
    // JVM store shape: :tx-data+db-info, :args [db-name txs simulated?]
    // simulated? MUST be last (false) or the server simulates the tx.
    let payload = N::Vector(vec![
        kw("tx-data+db-info"),
        txt(db),
        N::Bool(false),
        tx.clone(),
    ]);
    let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
    let hash = {
        use sha2::Digest as _;
        format!("{:x}", sha2::Sha256::digest(&frozen))
    };
    let treq = Request::new("tx-data+db-info")
        .with("mode", kw("request"))
        .with("client-op-id", N::Uuid([3u8; 16]))
        .with("client-op-hash", txt(&hash))
        .with("client-op-response-kind", kw("tx-data+db-info"))
        .with("args", N::Vector(vec![txt(db), tx, N::Bool(false)]));
    let txr = conn.exchange(&treq, deadline()).expect("tx-data");
    assert!(
        matches!(txr, datalevin_client::message::Response::Complete(_)),
        "{txr:?}"
    );

    let q = Request::new("q").with(
        "args",
        N::Vector(vec![
            txt(db),
            N::Vector(vec![
                kw("find"),
                N::Symbol("?n".into()),
                kw("where"),
                N::Vector(vec![
                    N::Symbol("_".into()),
                    kw("user/name"),
                    N::Symbol("?n".into()),
                ]),
            ]),
            N::Vector(vec![kw("remote-db-placeholder")]),
        ]),
    );
    match conn.exchange(&q, deadline()).expect("q") {
        datalevin_client::message::Response::Complete(N::SpillableSet(v)) => {
            assert_eq!(
                *v,
                N::Vector(vec![N::Vector(vec![N::Text("alice".into())])]),
                "server-executed query result"
            );
        }
        datalevin_client::message::Response::Complete(N::Set(v)) => {
            assert_eq!(
                v,
                vec![N::Vector(vec![N::Text("alice".into())])],
                "server-executed query result"
            );
        }
        other => panic!("unexpected q response: {other:?}"),
    }
}

fn client_config(addr: &str) -> datalevin_client::ClientConfig {
    datalevin_client::ClientConfig {
        addr: addr.to_string(),
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        timeout: Duration::from_secs(30),
        pool_size: 2,
        ..Default::default()
    }
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn anonymous_connect_fails_fast_like_jvm() {
    let addr = server_addr();
    let config = datalevin_client::ClientConfig {
        addr,
        timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let started = std::time::Instant::now();
    let err = match datalevin_client::Client::connect(config) {
        Ok(_) => panic!("nil credentials must be rejected"),
        Err(e) => e,
    };
    // The JVM fails immediately with "Authentication failure:
    // Failed to authenticate"; it must not loop into a timeout.
    assert!(started.elapsed() < Duration::from_secs(8), "{err:?}");
    assert!(err.message.contains("Authentication failure"), "{err:?}");
    assert!(
        !matches!(err.kind, datalevin_client::ErrorKind::Timeout { .. }),
        "{err:?}"
    );
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn session_renewal_after_server_invalidation() {
    let addr = server_addr();
    let victim = datalevin_client::Client::connect(client_config(&addr)).expect("victim connect");
    let victim_id1 = victim.client_id().expect("initial session id");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("renewal-{unique}");
    let schema = N::Map(vec![(
        kw("user/name"),
        N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    let open = Request::new("open")
        .with("db-name", txt(&db))
        .with("schema", schema)
        .with("return-db-info?", N::Bool(true))
        .with("opts", N::Map(vec![(kw("db-name"), txt(&db))]));
    victim.call(&open).expect("open");

    let tx = N::Vector(vec![N::Map(vec![
        (kw("db/id"), N::Long(-1)),
        (kw("user/name"), txt("alice")),
    ])]);
    let payload = N::Vector(vec![
        kw("tx-data+db-info"),
        txt(&db),
        N::Bool(false),
        tx.clone(),
    ]);
    let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
    let hash = {
        use sha2::Digest as _;
        format!("{:x}", sha2::Sha256::digest(&frozen))
    };
    let treq = Request::new("tx-data+db-info")
        .with("mode", kw("request"))
        .with("client-op-id", N::Uuid([4u8; 16]))
        .with("client-op-hash", txt(&hash))
        .with("client-op-response-kind", kw("tx-data+db-info"))
        .with("args", N::Vector(vec![txt(&db), tx, N::Bool(false)]));
    victim.call(&treq).expect("tx-data");

    let info = Request::new("db-info").with("args", N::Vector(vec![txt(&db)]));
    victim.call(&info).expect("db-info before invalidation");

    // Invalidate the victim session server-side via an admin client.
    let admin = datalevin_client::Client::connect(client_config(&addr)).expect("admin connect");
    let disconnect =
        Request::new("disconnect-client").with("args", N::Vector(vec![victim_id1.clone()]));
    admin.call(&disconnect).expect("disconnect-client");
    admin.close();

    // The next victim request must renew the session (re-authenticate
    // and replace connections), not retry with the expired id until
    // timeout.
    let started = std::time::Instant::now();
    let info = victim
        .call(&info)
        .expect("db-info after invalidation must succeed via renewal");
    assert!(started.elapsed() < Duration::from_secs(25), "{info:?}");
    assert_ne!(
        victim.client_id(),
        Some(victim_id1),
        "session must have been renewed under a new client-id"
    );

    let q = Request::new("q").with(
        "args",
        N::Vector(vec![
            txt(&db),
            N::Vector(vec![
                kw("find"),
                N::Symbol("?n".into()),
                kw("where"),
                N::Vector(vec![
                    N::Symbol("_".into()),
                    kw("user/name"),
                    N::Symbol("?n".into()),
                ]),
            ]),
            N::Vector(vec![kw("remote-db-placeholder")]),
        ]),
    );
    let rows = victim.call(&q).expect("query after renewal");
    assert!(
        format!("{rows:?}").contains("alice"),
        "data after renewal: {rows:?}"
    );

    victim.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn checkout_never_returns_connection_after_deadline() {
    let addr = server_addr();
    let config = datalevin_client::ClientConfig {
        addr,
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        timeout: Duration::from_secs(30),
        pool_size: 1,
        ..Default::default()
    };
    let client = datalevin_client::Client::connect(config).expect("connect");
    // Warm the pool so an idle connection exists.
    client
        .call(&Request::new("list-databases"))
        .expect("list-databases");
    let pool = client.pool();

    // An already-expired deadline must fail even though an idle
    // connection is available (previously returned after deadline).
    let err = match pool.checkout(Instant::now()) {
        Ok(_) => panic!("checkout returned a connection after its deadline"),
        Err(e) => e,
    };
    assert!(
        matches!(
            err.kind,
            datalevin_client::ErrorKind::Timeout { phase: "checkout" }
        ),
        "{err:?}"
    );

    // Holding the only connection: a short-deadline checkout waits
    // roughly the budget, then times out instead of hanging.
    let held = pool.checkout(deadline()).expect("checkout held");
    let started = Instant::now();
    let err = match pool.checkout(Instant::now() + Duration::from_millis(200)) {
        Ok(_) => panic!("second checkout must time out while pool is exhausted"),
        Err(e) => e,
    };
    assert!(started.elapsed() < Duration::from_secs(5), "{err:?}");
    assert!(matches!(
        err.kind,
        datalevin_client::ErrorKind::Timeout { .. }
    ));
    pool.release(held);

    client.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn exchange_with_expired_deadline_fails_without_sending() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("connect");
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("deadline-exchange-{unique}");
    let open = Request::new("open")
        .with("db-name", txt(&db))
        .with("opts", N::Map(vec![(kw("db-name"), txt(&db))]));
    let err = match conn.exchange(&open, Instant::now()) {
        Ok(_) => panic!("expired-deadline exchange must fail"),
        Err(e) => e,
    };
    assert!(
        matches!(err.kind, datalevin_client::ErrorKind::Timeout { .. }),
        "{err:?}"
    );
    // Nothing was sent, so the connection is still aligned and the
    // same request succeeds with a real deadline.
    let opened = conn
        .exchange(&open, deadline())
        .expect("open after expired attempt");
    assert!(
        matches!(opened, datalevin_client::message::Response::Complete(_)),
        "{opened:?}"
    );
}

#[test]
fn connect_establishment_is_bounded_by_timeout() {
    // Unroutable TEST-NET address: TCP connect must give up near the
    // configured timeout, not the operating-system default.
    let config = datalevin_client::ClientConfig {
        addr: "192.0.2.1:8899".to_string(),
        username: Some("datalevin".into()),
        password: Some("datalevin".into()),
        timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let started = Instant::now();
    let result = datalevin_client::Client::connect(config);
    assert!(result.is_err(), "unroutable connect must fail");
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "connect took {:?}",
        started.elapsed()
    );
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn compression_threshold_zero_registers_uncompressed_then_compresses() {
    let addr = server_addr();
    // With threshold 0 the configured opts would compress even the
    // registration frame; the server must still accept registration
    // (sent plain), negotiate, and then round-trip compressed frames.
    let opts = WireOpts {
        compression: true,
        compression_threshold: 0,
        ..WireOpts::default()
    };
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        opts,
        Duration::from_secs(30),
    )
    .expect("connect with compression threshold 0");
    assert!(conn.wire_opts.compression, "compression negotiated on");
    assert!(conn.capabilities.supports_zstd());

    let req = Request::new("list-databases");
    let response = conn
        .exchange(&req, deadline())
        .expect("compressed request after negotiation");
    assert!(
        matches!(response, datalevin_client::message::Response::Complete(_)),
        "{response:?}"
    );
    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn fragmented_response_cannot_exceed_request_deadline() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    let addr = server_addr();
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let target = addr.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let fragment_next = Arc::new(AtomicBool::new(false));
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let flag1 = fragment_next.clone();
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        if frame
                            .windows(b"list-databases".len())
                            .any(|w| w == b"list-databases")
                        {
                            flag1.store(true, Ordering::SeqCst);
                        }
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                });
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut upstream) {
                        if fragment_next.swap(false, Ordering::SeqCst) {
                            // Deliver one response in three fragments
                            // spanning ~500 ms: a per-frame (not
                            // per-syscall) deadline would accept it.
                            let third = frame.len() / 3;
                            let cuts = [third, 2 * third, frame.len()];
                            let mut at = 0;
                            for cut in cuts {
                                if client.write_all(&frame[at..cut]).is_err() {
                                    return;
                                }
                                at = cut;
                                std::thread::sleep(Duration::from_millis(250));
                            }
                        } else if client.write_all(&frame).is_err() {
                            break;
                        }
                    }
                });
            }
        });
    }

    let conn = Connection::connect(
        &proxy_addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("connect via fragmenting relay");

    let req = Request::new("list-databases");
    let started = Instant::now();
    let result = conn.exchange(&req, Instant::now() + Duration::from_millis(400));
    let elapsed = started.elapsed();
    match result {
        Err(e) => {
            assert!(
                matches!(e.kind, datalevin_client::ErrorKind::Timeout { .. }),
                "{e:?}"
            );
        }
        Ok(other) => panic!("fragmented response must time out, got {other:?}"),
    }
    assert!(
        elapsed >= Duration::from_millis(300) && elapsed < Duration::from_millis(800),
        "elapsed {elapsed:?}"
    );
    conn.close();
}

fn value_contains_uuid(v: &datalevin_codec::value::Value, id: &[u8; 16]) -> bool {
    use datalevin_codec::value::Value as V;
    match v {
        V::Uuid(b) => b == id,
        V::Vector(items) | V::List(items) | V::Set(items) => {
            items.iter().any(|i| value_contains_uuid(i, id))
        }
        V::Map(entries) => entries
            .iter()
            .any(|(k, val)| value_contains_uuid(k, id) || value_contains_uuid(val, id)),
        V::Datom(d) => value_contains_uuid(&d.value, id),
        _ => false,
    }
}

fn session_present(admin: &datalevin_client::Client, id: &[u8; 16]) -> bool {
    let shown = admin
        .call(&Request::new("show-clients"))
        .expect("show-clients");
    value_contains_uuid(&shown, id)
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn explicit_close_removes_server_session() {
    let addr = server_addr();
    let admin = datalevin_client::Client::connect(client_config(&addr)).expect("admin connect");

    // Victim 1: pooled connection opened (idle at close time).
    let victim = datalevin_client::Client::connect(client_config(&addr)).expect("victim connect");
    let victim_id = match victim.client_id() {
        Some(N::Uuid(b)) => b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    victim
        .call(&Request::new("list-databases"))
        .expect("warm pool");
    assert!(
        session_present(&admin, &victim_id),
        "session present before close"
    );

    victim.close();
    drop(victim);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && session_present(&admin, &victim_id) {
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        !session_present(&admin, &victim_id),
        "session must be removed after close() + drop"
    );

    // Victim 2: pool never opened a connection (session exists from
    // initial authentication alone); close must still remove it via
    // a temporary registered connection.
    let victim2 = datalevin_client::Client::connect(client_config(&addr)).expect("victim2 connect");
    let victim2_id = match victim2.client_id() {
        Some(N::Uuid(b)) => b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    assert!(
        session_present(&admin, &victim2_id),
        "session2 present before close"
    );
    victim2.close();
    drop(victim2);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && session_present(&admin, &victim2_id) {
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        !session_present(&admin, &victim2_id),
        "never-pooled session must be removed after close() + drop"
    );

    admin.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn concurrent_renewal_waiter_respects_its_deadline() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    let addr = server_addr();
    // Relay that can pause the next authentication-ok response, so
    // thread A's renewal is deterministically in flight (no reliance
    // on password-hashing duration vs. sleeps).
    let pause_armed = Arc::new(AtomicBool::new(false));
    let paused = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let target = addr.clone();
        let (armed0, paused0, release0) = (pause_armed.clone(), paused.clone(), release.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let (armed, paused_c, release_c) =
                    (armed0.clone(), paused0.clone(), release0.clone());
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut upstream) {
                        let hold = frame
                            .windows(b"authentication-ok".len())
                            .any(|w| w == b"authentication-ok")
                            && armed.swap(false, Ordering::SeqCst);
                        if hold {
                            paused_c.store(true, Ordering::SeqCst);
                            while !release_c.load(Ordering::SeqCst) {
                                std::thread::sleep(Duration::from_millis(10));
                            }
                        }
                        if client.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = client.shutdown(std::net::Shutdown::Both);
                });
            }
        });
    }

    let victim = Arc::new(
        datalevin_client::Client::connect(client_config(&proxy_addr)).expect("victim connect"),
    );
    let victim_id = match victim.client_id() {
        Some(N::Uuid(b)) => b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("renewal-deadline-{unique}");
    let open = Request::new("open")
        .with("db-name", txt(&db))
        .with("opts", N::Map(vec![(kw("db-name"), txt(&db))]))
        .with("return-db-info?", N::Bool(true));
    victim.call(&open).expect("open");

    // Invalidate the victim session server-side.
    let admin = datalevin_client::Client::connect(client_config(&addr)).expect("admin connect");
    admin
        .call(&Request::new("disconnect-client").with("args", N::Vector(vec![N::Uuid(victim_id)])))
        .expect("disconnect-client");
    admin.close();

    fn info_req(db: &str) -> Request {
        Request::new("db-info").with("args", N::Vector(vec![txt(db)]))
    }

    // Thread A triggers renewal; its authentication response is
    // paused at the relay, so the renewal is deterministically
    // in flight.
    pause_armed.store(true, Ordering::SeqCst);
    let victim_a = victim.clone();
    let db_a = db.clone();
    let handle_a = std::thread::spawn(move || {
        victim_a
            .pool()
            .request(&info_req(&db_a), Instant::now() + Duration::from_secs(30))
    });
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    while !paused.load(Ordering::SeqCst) && Instant::now() < wait_deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        paused.load(Ordering::SeqCst),
        "renewal auth response was not paused"
    );

    // Thread B, with a 30 ms deadline, must fail fast with a renewal
    // timeout instead of blocking until A's authentication finishes
    // and then returning success after its deadline.
    let started = Instant::now();
    let result_b = victim
        .pool()
        .request(&info_req(&db), Instant::now() + Duration::from_millis(30));
    let elapsed_b = started.elapsed();
    match result_b {
        Err(e) => {
            assert!(
                matches!(
                    e.kind,
                    datalevin_client::ErrorKind::Timeout { phase: "renewal" }
                ),
                "{e:?}"
            );
        }
        Ok(other) => panic!("short-deadline waiter must time out, got {other:?}"),
    }
    assert!(
        elapsed_b < Duration::from_secs(2),
        "waiter blocked unboundedly: {elapsed_b:?}"
    );

    // Release A's authentication: the owner completes renewal and
    // its request succeeds under the new session.
    release.store(true, Ordering::SeqCst);
    let result_a = handle_a.join().expect("thread A");
    assert!(
        matches!(
            result_a,
            Ok(datalevin_client::message::Response::Complete(_))
        ),
        "{result_a:?}"
    );
    assert_ne!(victim.client_id(), Some(N::Uuid(victim_id)));

    victim.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn missing_wire_capabilities_disables_compression() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    let addr = server_addr();
    let list_fmt = Arc::new(Mutex::new(None::<u8>));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let list_fmt = list_fmt.clone();
        let target = addr.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let seen = list_fmt.clone();
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        if frame
                            .windows(b"list-databases".len())
                            .any(|w| w == b"list-databases")
                        {
                            let mut slot = seen.lock().unwrap();
                            if slot.is_none() {
                                *slot = Some(frame[0]);
                            }
                        }
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                });
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut upstream) {
                        if frame
                            .windows(b"set-client-id-ok".len())
                            .any(|w| w == b"set-client-id-ok")
                        {
                            // Strip :wire-capabilities from the
                            // registration reply.
                            let value = datalevin_codec::nippy::fast_thaw(&frame[5..])
                                .expect("thaw registration reply");
                            let stripped = match value {
                                N::Map(entries) => N::Map(
                                    entries
                                        .into_iter()
                                        .filter(|(k, _)| {
                                            !matches!(k, N::Keyword(name) if &**name == "wire-capabilities")
                                        })
                                        .collect(),
                                ),
                                other => other,
                            };
                            let payload = datalevin_codec::nippy::fast_freeze(&stripped)
                                .expect("freeze stripped reply");
                            let mut out = vec![0x02u8];
                            out.extend_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
                            out.extend_from_slice(&payload);
                            if client.write_all(&out).is_err() {
                                break;
                            }
                            continue;
                        }
                        if client.write_all(&frame).is_err() {
                            break;
                        }
                    }
                });
            }
        });
    }

    let opts = WireOpts {
        compression: true,
        compression_threshold: 0,
        ..WireOpts::default()
    };
    let conn = Connection::connect(
        &proxy_addr,
        Some("datalevin"),
        Some("datalevin"),
        opts,
        Duration::from_secs(30),
    )
    .expect("connect via stripping relay");
    assert!(
        !conn.wire_opts.compression,
        "missing capabilities must default compression off: {:?}",
        conn.wire_opts
    );

    let req = Request::new("list-databases");
    // The relay stripped only the client's view of the capabilities;
    // the server still replies compressed (its side negotiated), and
    // the client must refuse that rather than having negotiated
    // compression unilaterally. The decisive evidence is the request
    // frame the relay observed: it must be plain.
    let result = conn.exchange(&req, deadline());
    match result {
        Err(e) => {
            let text = format!("{e:?}");
            assert!(text.contains("zstd"), "{text}");
        }
        Ok(other) => panic!("compressed reply must be refused, got {other:?}"),
    }
    let fmt = list_fmt.lock().unwrap().expect("relay saw list-databases");
    assert_eq!(
        fmt & 0x10,
        0,
        "request frame must not be zstd-compressed: fmt={fmt:#x}"
    );
    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn failed_prepared_reregistration_cannot_retarget_handle() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(60),
    )
    .expect("connect");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_a = format!("prep-reg-a-{unique}");
    let db_b = format!("prep-reg-b-{unique}");

    let open_db = |db: &str| {
        let schema = N::Map(vec![(
            kw("user/name"),
            N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
        )]);
        let req = Request::new("open")
            .with("db-name", txt(db))
            .with("schema", schema)
            .with("return-db-info?", N::Bool(true))
            .with("opts", N::Map(vec![(kw("db-name"), txt(db))]));
        conn.exchange(&req, deadline()).expect("open");
    };
    let transact_bulk = |db: &str, prefix: &str, n: i64, op_seed: u8| {
        let tx = N::Vector(
            (0..n)
                .map(|i| {
                    N::Map(vec![
                        (kw("db/id"), N::Long(-(i + 1))),
                        (kw("user/name"), N::Text(format!("{prefix}-{i}"))),
                    ])
                })
                .collect(),
        );
        let payload = N::Vector(vec![
            kw("tx-data+db-info"),
            txt(db),
            N::Bool(false),
            tx.clone(),
        ]);
        let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&frozen))
        };
        let req = Request::new("tx-data+db-info")
            .with("mode", kw("request"))
            .with("client-op-id", N::Uuid([op_seed; 16]))
            .with("client-op-hash", txt(&hash))
            .with("client-op-response-kind", kw("tx-data+db-info"))
            .with("args", N::Vector(vec![txt(db), tx, N::Bool(false)]));
        conn.exchange(&req, deadline()).expect("bulk tx");
    };
    open_db(&db_a);
    transact_bulk(&db_a, "a", 1050, 21);
    open_db(&db_b);
    transact_bulk(&db_b, "b", 600, 22);

    let query_form = N::Vector(vec![
        kw("find"),
        N::Symbol("?n".into()),
        kw("where"),
        N::Vector(vec![
            N::Symbol("_".into()),
            kw("user/name"),
            N::Symbol("?n".into()),
        ]),
    ]);
    let placeholder = kw("remote-db-placeholder");
    let exec_prepared = |db: &str, handle: i64, inputs: Vec<N>| {
        let bound = N::Vector(std::iter::once(placeholder.clone()).chain(inputs).collect());
        let req = Request::new("q")
            .with(
                "args",
                N::Vector(vec![txt(db), query_form.clone(), bound.clone()]),
            )
            .with("value", bound)
            .prepared(handle);
        conn.exchange(&req, deadline())
    };
    let count_rows = |response: &datalevin_client::message::Response| -> usize {
        match response {
            datalevin_client::message::Response::Complete(N::SpillableSet(v)) => match &**v {
                N::Vector(items) => items.len(),
                other => panic!("unexpected set payload {other:?}"),
            },
            datalevin_client::message::Response::Complete(N::Set(v)) => v.len(),
            other => panic!("expected complete relation, got {other:?}"),
        }
    };

    // 1. Register handle 10 on A and execute: 1050.
    let r1 = exec_prepared(&db_a, 10, vec![]).expect("execute A");
    assert_eq!(count_rows(&r1), 1050, "{r1:?}");

    // 2. Reuse handle 10 on B with invalid inputs (extra input):
    // registration replaces the server entry, execution errors.
    let r2 = exec_prepared(&db_b, 10, vec![N::Long(999)]);
    match r2 {
        Ok(datalevin_client::message::Response::Error(_)) => {}
        other => panic!("invalid-input attempt must error, got {other:?}"),
    }

    // 3. Execute handle 10 on A again: must re-register and answer
    // from A (1050), never silently from B (600).
    let r3 = exec_prepared(&db_a, 10, vec![]).expect("execute A again");
    assert_eq!(count_rows(&r3), 1050, "{r3:?}");

    // 4. Sanity: a fresh handle on A also returns 1050.
    let r4 = exec_prepared(&db_a, 11, vec![]).expect("fresh handle A");
    assert_eq!(count_rows(&r4), 1050, "{r4:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn concurrent_prepared_exchange_is_serialized_per_connection() {
    use std::sync::{Arc, Barrier};

    let addr = server_addr();
    let conn = Arc::new(
        Connection::connect(
            &addr,
            Some("datalevin"),
            Some("datalevin"),
            WireOpts::default(),
            Duration::from_secs(60),
        )
        .expect("connect"),
    );
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_a = format!("prep-conc-a-{unique}");
    let db_b = format!("prep-conc-b-{unique}");

    let open_db = |db: &str| {
        let schema = N::Map(vec![(
            kw("user/name"),
            N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
        )]);
        let req = Request::new("open")
            .with("db-name", txt(db))
            .with("schema", schema)
            .with("return-db-info?", N::Bool(true))
            .with("opts", N::Map(vec![(kw("db-name"), txt(db))]));
        conn.exchange(&req, deadline()).expect("open");
    };
    let transact_bulk = |db: &str, prefix: &str, n: i64, op_seed: u8| {
        let tx = N::Vector(
            (0..n)
                .map(|i| {
                    N::Map(vec![
                        (kw("db/id"), N::Long(-(i + 1))),
                        (kw("user/name"), N::Text(format!("{prefix}-{i}"))),
                    ])
                })
                .collect(),
        );
        let payload = N::Vector(vec![
            kw("tx-data+db-info"),
            txt(db),
            N::Bool(false),
            tx.clone(),
        ]);
        let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&frozen))
        };
        let req = Request::new("tx-data+db-info")
            .with("mode", kw("request"))
            .with("client-op-id", N::Uuid([op_seed; 16]))
            .with("client-op-hash", txt(&hash))
            .with("client-op-response-kind", kw("tx-data+db-info"))
            .with("args", N::Vector(vec![txt(db), tx, N::Bool(false)]));
        conn.exchange(&req, deadline()).expect("bulk tx");
    };
    open_db(&db_a);
    transact_bulk(&db_a, "a", 1050, 31);
    open_db(&db_b);
    transact_bulk(&db_b, "b", 600, 32);

    fn exec_count(conn: &Connection, db: &str, query_form: &N) -> Result<usize, String> {
        let bound = N::Vector(vec![kw("remote-db-placeholder")]);
        let req = Request::new("q")
            .with(
                "args",
                N::Vector(vec![txt(db), query_form.clone(), bound.clone()]),
            )
            .with("value", bound)
            .prepared(10);
        let dl = Instant::now() + Duration::from_secs(30);
        match conn.exchange(&req, dl) {
            Ok(datalevin_client::message::Response::Complete(N::SpillableSet(v))) => match &*v {
                N::Vector(items) => Ok(items.len()),
                other => Err(format!("unexpected set payload {other:?}")),
            },
            Ok(datalevin_client::message::Response::Complete(N::Set(v))) => Ok(v.len()),
            Ok(other) => Err(format!("unexpected response {other:?}")),
            Err(e) => Err(format!("{e:?}")),
        }
    }

    let query_form = N::Vector(vec![
        kw("find"),
        N::Symbol("?n".into()),
        kw("where"),
        N::Vector(vec![
            N::Symbol("_".into()),
            kw("user/name"),
            N::Symbol("?n".into()),
        ]),
    ]);

    // Two threads share ONE connection and reuse handle 10 for
    // different databases in lockstep. Without whole-exchange
    // serialization, the decision/socket/cache-update interleave
    // returns the other database's count.
    let barrier = Arc::new(Barrier::new(2));
    let run = |db: String, expected: usize| {
        let conn = conn.clone();
        let barrier = barrier.clone();
        let query_form = query_form.clone();
        std::thread::spawn(move || {
            let mut failures = Vec::new();
            for _ in 0..15 {
                barrier.wait();
                match exec_count(&conn, &db, &query_form) {
                    Ok(n) if n == expected => {}
                    Ok(n) => failures.push(format!("{db}: expected {expected}, got {n}")),
                    Err(e) => failures.push(format!("{db}: {e}")),
                }
            }
            failures
        })
    };
    let handle_a = run(db_a.clone(), 1050);
    let handle_b = run(db_b.clone(), 600);
    let failures_a = handle_a.join().expect("thread A");
    let failures_b = handle_b.join().expect("thread B");
    assert!(failures_a.is_empty(), "{failures_a:?}");
    assert!(failures_b.is_empty(), "{failures_b:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn prepared_kv_handle_binds_fixed_arguments() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("connect");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("prep-kv-{unique}");
    let open = Request::new("open-kv").with("db-name", txt(&db));
    conn.exchange(&open, deadline()).expect("open-kv");
    let open_dbi =
        Request::new("open-dbi").with("args", N::Vector(vec![txt(&db), txt("data"), N::Null]));
    conn.exchange(&open_dbi, deadline()).expect("open-dbi");
    let txs = N::Vector(vec![N::Vector(vec![kw("put"), N::Long(1), txt("one")])]);
    let put = Request::new("transact-kv")
        .with("mode", kw("request"))
        .with(
            "args",
            N::Vector(vec![txt(&db), txt("data"), txs, kw("data"), kw("data")]),
        );
    conn.exchange(&put, deadline()).expect("kv put");

    let get_prepared = |handle: i64, ignore: bool| {
        let req = Request::new("get-value")
            .with(
                "args",
                N::Vector(vec![
                    txt(&db),
                    txt("data"),
                    N::Long(1),
                    kw("data"),
                    kw("data"),
                    N::Bool(ignore),
                ]),
            )
            .with("value", N::Long(1))
            .prepared(handle);
        conn.exchange(&req, deadline())
    };

    // Handle 5, ignore-key? true -> bare value.
    let r1 = get_prepared(5, true).expect("get ignore=true");
    assert_eq!(
        r1,
        datalevin_client::message::Response::Complete(txt("one")),
        "{r1:?}"
    );
    // Same handle, ignore-key? false is a DIFFERENT fixed binding:
    // must re-register, returning the [key value] pair — never the
    // stale bare value.
    let r2 = get_prepared(5, false).expect("get ignore=false");
    assert_eq!(
        r2,
        datalevin_client::message::Response::Complete(N::Vector(vec![N::Long(1), txt("one")])),
        "{r2:?}"
    );
    // Fresh handle with ignore=false agrees.
    let r3 = get_prepared(6, false).expect("fresh handle ignore=false");
    assert_eq!(r3, r2, "{r3:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn close_during_renewal_disconnects_replacement_session() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    fn uuid_bytes(v: &datalevin_codec::value::Value) -> Option<[u8; 16]> {
        match v {
            datalevin_codec::value::Value::Uuid(b) => Some(*b),
            _ => None,
        }
    }

    let addr = server_addr();
    // Relay that can pause the next authentication-ok response.
    let pause_armed = Arc::new(AtomicBool::new(false));
    let paused = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let target = addr.clone();
        let (pause_armed, paused, release) = (pause_armed.clone(), paused.clone(), release.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let (armed, paused_c, release_c) =
                    (pause_armed.clone(), paused.clone(), release.clone());
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut upstream) {
                        let hold = frame
                            .windows(b"authentication-ok".len())
                            .any(|w| w == b"authentication-ok")
                            && armed.swap(false, Ordering::SeqCst);
                        if hold {
                            paused_c.store(true, Ordering::SeqCst);
                            while !release_c.load(Ordering::SeqCst) {
                                std::thread::sleep(Duration::from_millis(10));
                            }
                        }
                        if client.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = client.shutdown(std::net::Shutdown::Both);
                });
            }
        });
    }

    let mut config = client_config(&proxy_addr);
    config.timeout = Duration::from_secs(30);
    let victim = Arc::new(datalevin_client::Client::connect(config).expect("victim connect"));
    let victim_id = match victim.client_id() {
        Some(N::Uuid(b)) => b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("renew-close-{unique}");
    let open = Request::new("open")
        .with("db-name", txt(&db))
        .with("opts", N::Map(vec![(kw("db-name"), txt(&db))]))
        .with("return-db-info?", N::Bool(true));
    victim.call(&open).expect("open");

    // Invalidate victim session; admin (direct) tracks sessions.
    let admin = datalevin_client::Client::connect(client_config(&addr)).expect("admin connect");
    let _admin_id = match admin.client_id() {
        Some(N::Uuid(b)) => b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    admin
        .call(&Request::new("disconnect-client").with("args", N::Vector(vec![N::Uuid(victim_id)])))
        .expect("disconnect-client");

    let show_client_ids = |admin: &datalevin_client::Client| -> Vec<[u8; 16]> {
        let shown = admin
            .call(&Request::new("show-clients"))
            .expect("show-clients");
        match shown {
            datalevin_codec::value::Value::Map(entries) => {
                entries.iter().filter_map(|(k, _)| uuid_bytes(k)).collect()
            }
            other => panic!("expected clients map, got {other:?}"),
        }
    };

    // Trigger renewal; pause its authentication response at the relay.
    pause_armed.store(true, Ordering::SeqCst);
    let victim_a = victim.clone();
    let db_a = db.clone();
    let handle_a = std::thread::spawn(move || {
        let req = Request::new("db-info").with("args", N::Vector(vec![txt(&db_a)]));
        victim_a
            .pool()
            .request(&req, Instant::now() + Duration::from_secs(30))
    });
    let wait_deadline = Instant::now() + Duration::from_secs(15);
    while !paused.load(Ordering::SeqCst) && Instant::now() < wait_deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        paused.load(Ordering::SeqCst),
        "renewal auth response was not paused"
    );

    // Thread B (long deadline) joins the same renewal as a waiter.
    let (tx_b, rx_b) = std::sync::mpsc::channel();
    let victim_b = victim.clone();
    let db_b = db.clone();
    std::thread::spawn(move || {
        let req = Request::new("db-info").with("args", N::Vector(vec![txt(&db_b)]));
        let _ = tx_b.send(
            victim_b
                .pool()
                .request(&req, Instant::now() + Duration::from_secs(30)),
        );
    });
    // Give B time to reach the renewal wait (its exchange rounds are
    // local); A is still paused in authentication.
    std::thread::sleep(Duration::from_millis(700));

    // Close the client while renewal authentication is paused...
    victim.close();

    // B must wake promptly with Closed — before the paused
    // authentication is released — not block until A finishes or
    // its own 30 s deadline.
    let result_b = rx_b
        .recv_timeout(Duration::from_secs(3))
        .expect("renewal waiter must wake promptly on close");
    match result_b {
        Err(e) => assert!(
            matches!(e.kind, datalevin_client::ErrorKind::Closed),
            "{e:?}"
        ),
        Ok(other) => panic!("waiter on closed pool must fail closed, got {other:?}"),
    }
    assert!(
        !release.load(Ordering::SeqCst),
        "waiter returned before the paused auth was released"
    );

    // ...then release the response. The renewal must NOT publish
    // the replacement session; it disconnects it instead.
    release.store(true, Ordering::SeqCst);
    let result_a = handle_a.join().expect("thread A");
    match result_a {
        Err(e) => assert!(
            matches!(e.kind, datalevin_client::ErrorKind::Closed),
            "{e:?}"
        ),
        Ok(other) => panic!("renewal after close must fail closed, got {other:?}"),
    }

    // Server-side: the replacement session was disconnected, not
    // leaked. Deterministic evidence independent of other parallel
    // tests' sessions on the shared server: the victim pool never
    // published a new client-id (its id is still the invalidated
    // original), and that original is gone from show-clients. (If
    // renewal had published, client_id() would show the new id —
    // whose session would then be present and leaked.)
    assert_eq!(
        victim.client_id(),
        Some(N::Uuid(victim_id)),
        "renewal must not publish after close"
    );
    let deadline_poll = Instant::now() + Duration::from_secs(10);
    loop {
        let ids = show_client_ids(&admin);
        if !ids.contains(&victim_id) {
            break;
        }
        assert!(
            Instant::now() < deadline_poll,
            "old session still present after close during renewal: {ids:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    drop(victim);
    admin.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn unsupported_prepared_command_never_executes_stale_binding() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("connect");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let kvdb = format!("prep-allow-kv-{unique}");
    let dl_db = format!("prep-allow-dl-{unique}");

    // KV side: open + put 1 -> "one".
    conn.exchange(
        &Request::new("open-kv").with("db-name", txt(&kvdb)),
        deadline(),
    )
    .expect("open-kv");
    conn.exchange(
        &Request::new("open-dbi").with("args", N::Vector(vec![txt(&kvdb), txt("data"), N::Null])),
        deadline(),
    )
    .expect("open-dbi");
    let txs = N::Vector(vec![N::Vector(vec![kw("put"), N::Long(1), txt("one")])]);
    conn.exchange(
        &Request::new("transact-kv")
            .with("mode", kw("request"))
            .with(
                "args",
                N::Vector(vec![txt(&kvdb), txt("data"), txs, kw("data"), kw("data")]),
            ),
        deadline(),
    )
    .expect("kv put");

    // Datalog side: schema + alice.
    let schema = N::Map(vec![(
        kw("user/name"),
        N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    conn.exchange(
        &Request::new("open")
            .with("db-name", txt(&dl_db))
            .with("schema", schema)
            .with("return-db-info?", N::Bool(true))
            .with("opts", N::Map(vec![(kw("db-name"), txt(&dl_db))])),
        deadline(),
    )
    .expect("open datalog");
    let tx = N::Vector(vec![N::Map(vec![
        (kw("db/id"), N::Long(-1)),
        (kw("user/name"), txt("alice")),
    ])]);
    let payload = N::Vector(vec![
        kw("tx-data+db-info"),
        txt(&dl_db),
        N::Bool(false),
        tx.clone(),
    ]);
    let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
    let hash = {
        use sha2::Digest as _;
        format!("{:x}", sha2::Sha256::digest(&frozen))
    };
    conn.exchange(
        &Request::new("tx-data+db-info")
            .with("mode", kw("request"))
            .with("client-op-id", N::Uuid([51u8; 16]))
            .with("client-op-hash", txt(&hash))
            .with("client-op-response-kind", kw("tx-data+db-info"))
            .with("args", N::Vector(vec![txt(&dl_db), tx, N::Bool(false)])),
        deadline(),
    )
    .expect("datalog tx");

    // 1. Prepared KV read on handle 5 -> "one" (registers server-side).
    let kv_req = Request::new("get-value")
        .with(
            "args",
            N::Vector(vec![
                txt(&kvdb),
                txt("data"),
                N::Long(1),
                kw("data"),
                kw("data"),
                N::Bool(true),
            ]),
        )
        .with("value", N::Long(1))
        .prepared(5);
    let r_kv = conn.exchange(&kv_req, deadline()).expect("kv get");
    assert_eq!(
        r_kv,
        datalevin_client::message::Response::Complete(txt("one")),
        "{r_kv:?}"
    );

    // 2. av-datoms (not a registrable prepared command) sharing
    // handle 5 -> correct datom, executed as a plain request.
    let av_req = || {
        Request::new("av-datoms")
            .with(
                "args",
                N::Vector(vec![txt(&dl_db), kw("user/name"), txt("alice")]),
            )
            .prepared(5)
    };
    let r_av1 = conn.exchange(&av_req(), deadline()).expect("av-datoms 1st");
    let datoms = match &r_av1 {
        datalevin_client::message::Response::Complete(N::Vector(items))
        | datalevin_client::message::Response::Complete(N::List(items)) => items.clone(),
        other => panic!("expected datom list, got {other:?}"),
    };
    assert_eq!(datoms.len(), 1, "{r_av1:?}");

    // 3. Same av-datoms again on handle 5 -> still the datom, never
    // the stale KV binding's "one".
    let r_av2 = conn.exchange(&av_req(), deadline()).expect("av-datoms 2nd");
    assert_eq!(r_av2, r_av1, "{r_av2:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn raw_prepare_id_field_cannot_retarget_cached_handle() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(60),
    )
    .expect("connect");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db_a = format!("prep-raw-a-{unique}");
    let db_b = format!("prep-raw-b-{unique}");

    let open_db = |db: &str| {
        let schema = N::Map(vec![(
            kw("user/name"),
            N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
        )]);
        let req = Request::new("open")
            .with("db-name", txt(db))
            .with("schema", schema)
            .with("return-db-info?", N::Bool(true))
            .with("opts", N::Map(vec![(kw("db-name"), txt(db))]));
        conn.exchange(&req, deadline()).expect("open");
    };
    let transact_bulk = |db: &str, prefix: &str, n: i64, op_seed: u8| {
        let tx = N::Vector(
            (0..n)
                .map(|i| {
                    N::Map(vec![
                        (kw("db/id"), N::Long(-(i + 1))),
                        (kw("user/name"), N::Text(format!("{prefix}-{i}"))),
                    ])
                })
                .collect(),
        );
        let payload = N::Vector(vec![
            kw("tx-data+db-info"),
            txt(db),
            N::Bool(false),
            tx.clone(),
        ]);
        let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&frozen))
        };
        let req = Request::new("tx-data+db-info")
            .with("mode", kw("request"))
            .with("client-op-id", N::Uuid([op_seed; 16]))
            .with("client-op-hash", txt(&hash))
            .with("client-op-response-kind", kw("tx-data+db-info"))
            .with("args", N::Vector(vec![txt(db), tx, N::Bool(false)]));
        conn.exchange(&req, deadline()).expect("bulk tx");
    };
    open_db(&db_a);
    transact_bulk(&db_a, "a", 1050, 41);
    open_db(&db_b);
    transact_bulk(&db_b, "b", 600, 42);

    let query_form = N::Vector(vec![
        kw("find"),
        N::Symbol("?n".into()),
        kw("where"),
        N::Vector(vec![
            N::Symbol("_".into()),
            kw("user/name"),
            N::Symbol("?n".into()),
        ]),
    ]);
    let count_of = |response: &datalevin_client::message::Response| -> usize {
        match response {
            datalevin_client::message::Response::Complete(N::SpillableSet(v)) => match &**v {
                N::Vector(items) => items.len(),
                other => panic!("unexpected set payload {other:?}"),
            },
            datalevin_client::message::Response::Complete(N::Set(v)) => v.len(),
            other => panic!("expected complete relation, got {other:?}"),
        }
    };
    let legit_prepared = |db: &str| {
        let bound = N::Vector(vec![kw("remote-db-placeholder")]);
        let req = Request::new("q")
            .with(
                "args",
                N::Vector(vec![txt(db), query_form.clone(), bound.clone()]),
            )
            .with("value", bound)
            .prepared(10);
        conn.exchange(&req, deadline())
    };

    // 1. Legit prepared query on A registers handle 10 -> A.
    let r1 = legit_prepared(&db_a).expect("prepared A");
    assert_eq!(count_of(&r1), 1050, "{r1:?}");

    // 2. Raw request smuggling :prepare-id 10 for B (no .prepared()):
    // must execute plainly as B (600) WITHOUT registering server-side.
    let raw = Request::new("q")
        .with(
            "args",
            N::Vector(vec![
                txt(&db_b),
                query_form.clone(),
                N::Vector(vec![kw("remote-db-placeholder")]),
            ]),
        )
        .with("prepare-id", N::Long(10));
    let r2 = conn.exchange(&raw, deadline()).expect("raw B");
    assert_eq!(count_of(&r2), 600, "{r2:?}");

    // 3. Legit prepared query on A again: still A's binding (1050),
    // never B's 600 via a retargeted handle.
    let r3 = legit_prepared(&db_a).expect("prepared A again");
    assert_eq!(count_of(&r3), 1050, "{r3:?}");

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn prepared_binding_is_normalized_once() {
    let addr = server_addr();
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("connect");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("prep-bind-{unique}");
    conn.exchange(
        &Request::new("open-kv").with("db-name", txt(&db)),
        deadline(),
    )
    .expect("open-kv");
    conn.exchange(
        &Request::new("open-dbi").with("args", N::Vector(vec![txt(&db), txt("data"), N::Null])),
        deadline(),
    )
    .expect("open-dbi");
    let txs = N::Vector(vec![N::Vector(vec![kw("put"), N::Long(1), txt("one")])]);
    conn.exchange(
        &Request::new("transact-kv")
            .with("mode", kw("request"))
            .with(
                "args",
                N::Vector(vec![txt(&db), txt("data"), txs, kw("data"), kw("data")]),
            ),
        deadline(),
    )
    .expect("kv put");

    let get_prepared = |handle: i64, args2: N, value: N| {
        let req = Request::new("get-value")
            .with(
                "args",
                N::Vector(vec![
                    txt(&db),
                    txt("data"),
                    args2,
                    kw("data"),
                    kw("data"),
                    N::Bool(true),
                ]),
            )
            .with("value", value)
            .prepared(handle);
        conn.exchange(&req, deadline())
    };

    // Conflicting bindings (args[2]=1 vs :value="bogus"): the
    // normalized :value wins at BOTH registration and execution —
    // identical requests must not flip from "one" to nil.
    let r1 = get_prepared(7, N::Long(1), txt("bogus")).expect("conflicting 1st");
    let r2 = get_prepared(7, N::Long(1), txt("bogus")).expect("conflicting repeat");
    assert_eq!(r1, r2, "identical requests diverged: {r1:?} vs {r2:?}");
    assert_eq!(
        r1,
        datalevin_client::message::Response::Complete(N::Null),
        "normalized binding is :value (absent key): {r1:?}"
    );

    // Placeholder args[2]=nil with :value=1 folds to key 1.
    let r3 = get_prepared(8, N::Null, N::Long(1)).expect("placeholder 1st");
    let r4 = get_prepared(8, N::Null, N::Long(1)).expect("placeholder repeat");
    assert_eq!(r3, r4, "{r3:?} vs {r4:?}");
    assert_eq!(
        r3,
        datalevin_client::message::Response::Complete(txt("one")),
        "{r3:?}"
    );

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn prepared_exchange_acquisition_respects_deadline() {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn read_raw_frame(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).ok()?;
        let total = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if total < 5 {
            return None;
        }
        let mut frame = header.to_vec();
        let mut rest = vec![0u8; total - 5];
        stream.read_exact(&mut rest).ok()?;
        frame.extend_from_slice(&rest);
        Some(frame)
    }

    let addr = server_addr();
    let delay_armed = Arc::new(AtomicBool::new(false));
    let saw_query = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
    let proxy_addr = listener.local_addr().unwrap().to_string();
    {
        let target = addr.clone();
        let (delay0, saw0) = (delay_armed.clone(), saw_query.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut client) = stream else { continue };
                let Ok(mut upstream) = std::net::TcpStream::connect(&target) else {
                    continue;
                };
                let mut c2s_in = client.try_clone().unwrap();
                let mut c2s_out = upstream.try_clone().unwrap();
                let saw = saw0.clone();
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut c2s_in) {
                        if frame
                            .windows(b"remote-db-placeholder".len())
                            .any(|w| w == b"remote-db-placeholder")
                        {
                            saw.store(true, Ordering::SeqCst);
                        }
                        if c2s_out.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = c2s_out.shutdown(std::net::Shutdown::Both);
                });
                let delay = delay0.clone();
                std::thread::spawn(move || {
                    while let Some(frame) = read_raw_frame(&mut upstream) {
                        if frame.windows(b"alice".len()).any(|w| w == b"alice")
                            && delay.swap(false, Ordering::SeqCst)
                        {
                            std::thread::sleep(Duration::from_millis(600));
                        }
                        if client.write_all(&frame).is_err() {
                            break;
                        }
                    }
                    let _ = client.shutdown(std::net::Shutdown::Both);
                });
            }
        });
    }

    let conn = Arc::new(
        Connection::connect(
            &proxy_addr,
            Some("datalevin"),
            Some("datalevin"),
            WireOpts::default(),
            Duration::from_secs(30),
        )
        .expect("connect via delaying relay"),
    );
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("prep-deadline-{unique}");
    let schema = N::Map(vec![(
        kw("user/name"),
        N::Map(vec![(kw("db/valueType"), kw("db.type/string"))]),
    )]);
    conn.exchange(
        &Request::new("open")
            .with("db-name", txt(&db))
            .with("schema", schema)
            .with("return-db-info?", N::Bool(true))
            .with("opts", N::Map(vec![(kw("db-name"), txt(&db))])),
        deadline(),
    )
    .expect("open");
    let tx = N::Vector(vec![N::Map(vec![
        (kw("db/id"), N::Long(-1)),
        (kw("user/name"), txt("alice")),
    ])]);
    let payload = N::Vector(vec![
        kw("tx-data+db-info"),
        txt(&db),
        N::Bool(false),
        tx.clone(),
    ]);
    let frozen = datalevin_codec::nippy::fast_freeze(&payload).expect("freeze");
    let hash = {
        use sha2::Digest as _;
        format!("{:x}", sha2::Sha256::digest(&frozen))
    };
    conn.exchange(
        &Request::new("tx-data+db-info")
            .with("mode", kw("request"))
            .with("client-op-id", N::Uuid([61u8; 16]))
            .with("client-op-hash", txt(&hash))
            .with("client-op-response-kind", kw("tx-data+db-info"))
            .with("args", N::Vector(vec![txt(&db), tx, N::Bool(false)])),
        deadline(),
    )
    .expect("tx");

    let prepared_q = |db: &str, handle: i64| {
        let bound = N::Vector(vec![kw("remote-db-placeholder")]);
        let query_form = N::Vector(vec![
            kw("find"),
            N::Symbol("?n".into()),
            kw("where"),
            N::Vector(vec![
                N::Symbol("_".into()),
                kw("user/name"),
                N::Symbol("?n".into()),
            ]),
        ]);
        Request::new("q")
            .with("args", N::Vector(vec![txt(db), query_form, bound.clone()]))
            .with("value", bound)
            .prepared(handle)
    };

    // Thread A: prepared exchange whose response is delayed ~600 ms,
    // holding the prepared-exchange lock throughout.
    delay_armed.store(true, Ordering::SeqCst);
    let conn_a = conn.clone();
    let db_a = db.clone();
    let handle_a = std::thread::spawn(move || {
        conn_a.exchange(
            &prepared_q(&db_a, 10),
            Instant::now() + Duration::from_secs(30),
        )
    });
    let wait_deadline = Instant::now() + Duration::from_secs(10);
    while !saw_query.load(Ordering::SeqCst) && Instant::now() < wait_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        saw_query.load(Ordering::SeqCst),
        "relay did not see A's query"
    );

    // Thread B (main): prepared exchange with a 30 ms deadline must
    // time out at lock acquisition instead of blocking behind A.
    let started = Instant::now();
    let result_b = conn.exchange(
        &prepared_q(&db, 11),
        Instant::now() + Duration::from_millis(30),
    );
    let elapsed_b = started.elapsed();
    match result_b {
        Err(e) => {
            assert!(
                matches!(
                    e.kind,
                    datalevin_client::ErrorKind::Timeout {
                        phase: "prepared-exchange"
                    }
                ),
                "{e:?}"
            );
        }
        Ok(other) => panic!("short-deadline prepared exchange must time out, got {other:?}"),
    }
    assert!(
        elapsed_b < Duration::from_millis(400),
        "lock acquisition blocked unboundedly: {elapsed_b:?}"
    );

    let result_a = handle_a.join().expect("thread A");
    assert!(
        matches!(
            result_a,
            Ok(datalevin_client::message::Response::Complete(_))
        ),
        "{result_a:?}"
    );

    conn.close();
}

#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn standalone_close_and_drop_remove_server_session() {
    let addr = server_addr();
    let admin = datalevin_client::Client::connect(client_config(&addr)).expect("admin connect");

    let standalone_id = |conn: &Connection| match &conn.client_id {
        Some(N::Uuid(b)) => *b,
        other => panic!("expected uuid client id, got {other:?}"),
    };
    let wait_absent = |admin: &datalevin_client::Client, id: &[u8; 16]| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && session_present(admin, id) {
            std::thread::sleep(Duration::from_millis(200));
        }
        assert!(
            !session_present(admin, id),
            "standalone session {id:?} still present"
        );
    };

    // Victim 1: explicit close() on an independently-owned connection.
    let conn = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("standalone connect");
    let id1 = standalone_id(&conn);
    conn.exchange(&Request::new("list-databases"), deadline())
        .expect("warm standalone");
    assert!(
        session_present(&admin, &id1),
        "standalone session present before close"
    );
    conn.close();
    wait_absent(&admin, &id1);
    drop(conn);

    // Victim 2: drop without explicit close().
    let conn2 = Connection::connect(
        &addr,
        Some("datalevin"),
        Some("datalevin"),
        WireOpts::default(),
        Duration::from_secs(30),
    )
    .expect("standalone connect 2");
    let id2 = standalone_id(&conn2);
    assert!(
        session_present(&admin, &id2),
        "second standalone session present"
    );
    drop(conn2);
    wait_absent(&admin, &id2);

    admin.close();
}

/// After the server forgets a session, a search engine and a vector
/// index reopen with the options they were opened with: the server
/// refuses different ones while another session keeps them live.
#[test]
#[ignore = "live JVM server required: DATALEVIN_TEST_SERVER"]
fn reopening_keeps_engine_and_index_options() {
    let addr = server_addr();
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let db = format!("reopen-engine-{unique}");
    let engine_opts = N::Map(vec![
        (kw("domain"), txt("custom")),
        (kw("index-position?"), N::Bool(true)),
    ]);
    let index_opts = N::Map(vec![
        (kw("domain"), txt("vectors")),
        (kw("dimensions"), N::Long(3)),
    ]);
    let args = |items: Vec<N>| {
        let mut all = vec![txt(&db)];
        all.extend(items);
        N::Vector(all)
    };
    let open = |client: &datalevin_client::Client| {
        client
            .call(&Request::new("open-kv").with("db-name", txt(&db)))
            .expect("open-kv");
        client
            .call(&Request::new("new-search-engine").with("args", args(vec![engine_opts.clone()])))
            .expect("new-search-engine");
        client
            .call(&Request::new("new-vector-index").with("args", args(vec![index_opts.clone()])))
            .expect("new-vector-index");
    };
    let victim = datalevin_client::Client::connect(client_config(&addr)).expect("victim");
    let other = datalevin_client::Client::connect(client_config(&addr)).expect("other");
    open(&victim);
    open(&other);
    victim
        .call(&Request::new("add-doc").with("args", args(vec![N::Long(1), txt("hello world")])))
        .expect("add-doc");
    let invalidate = || {
        let id = victim.client_id().expect("client id");
        other
            .call(&Request::new("disconnect-client").with("args", N::Vector(vec![id.clone()])))
            .expect("disconnect-client");
        id
    };

    let first = invalidate();
    let count = victim
        .call(&Request::new("doc-count").with("args", args(Vec::new())))
        .expect("doc-count after reopening");
    assert_eq!(count, datalevin_codec::value::Value::Long(1));
    assert_ne!(victim.client_id(), Some(first));
    // Exercise the vector path before any search call can renew it.
    let second = invalidate();
    let info = victim
        .call(&Request::new("vecs-info").with("args", args(Vec::new())))
        .expect("vecs-info after reopening");
    assert_ne!(victim.client_id(), Some(second));
    assert!(format!("{info:?}").contains("dimensions"), "{info:?}");
    let count = other
        .call(&Request::new("doc-count").with("args", args(Vec::new())))
        .expect("doc-count on the other session");
    assert_eq!(count, datalevin_codec::value::Value::Long(1));
}

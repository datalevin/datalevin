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
    use std::sync::Arc;

    let addr = server_addr();
    let victim =
        Arc::new(datalevin_client::Client::connect(client_config(&addr)).expect("victim connect"));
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

    // Thread A triggers renewal (re-authentication takes a while).
    let victim_a = victim.clone();
    let db_a = db.clone();
    let handle_a = std::thread::spawn(move || {
        victim_a
            .pool()
            .request(&info_req(&db_a), Instant::now() + Duration::from_secs(30))
    });
    std::thread::sleep(Duration::from_millis(150));

    // Thread B, with a 30 ms deadline, must fail fast with a renewal
    // timeout instead of blocking until A's authentication finishes
    // and then returning success after its deadline.
    let victim_b = victim.clone();
    let started = Instant::now();
    let result_b = victim_b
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
        elapsed_b < Duration::from_millis(400),
        "waiter blocked unboundedly: {elapsed_b:?}"
    );

    // The owner completes renewal and its request succeeds.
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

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

//! Integration tests against a live JVM Datalevin server.
//! Ignored unless DATALEVIN_TEST_SERVER is set (host:port of a running
//! JVM server with the default datalevin/datalevin user), mirroring how
//! the shared suites gate on a started server.

use datalevin_client::connection::Connection;
use datalevin_client::frame::WireOpts;
use datalevin_client::message::Request;
use datalevin_codec::nippy::Value as N;
use std::time::Duration;

fn kw(s: &str) -> N {
    N::Keyword(s.into())
}
fn txt(s: &str) -> N {
    N::Text(s.into())
}

fn server_addr() -> Option<String> {
    std::env::var("DATALEVIN_TEST_SERVER").ok()
}

#[test]
fn handshake_transact_query_against_jvm_server() {
    let Some(addr) = server_addr() else {
        eprintln!("skipping: DATALEVIN_TEST_SERVER unset");
        return;
    };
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
    let opened = conn.exchange(&open).expect("open");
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
    let txr = conn.exchange(&treq).expect("tx-data");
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
    match conn.exchange(&q).expect("q") {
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

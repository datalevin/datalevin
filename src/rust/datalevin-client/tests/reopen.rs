//! A live session must survive a server that cannot reopen its engine.

use datalevin_client::frame::{read_frame, write_frame};
use datalevin_client::message::{field, kw};
use datalevin_client::{ErrorKind, Pool, Request, Response, WireOpts};
use datalevin_codec::nippy::Value as N;
use std::net::TcpListener;
use std::time::{Duration, Instant};

#[test]
fn repeated_engine_reopen_preserves_a_live_session() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let opts = WireOpts::default();
    let timeout = Duration::from_secs(5);
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(timeout)).unwrap();
        let mut reply = |command, response: &Request| {
            let frame = read_frame(&mut socket, &opts).unwrap().unwrap();
            assert_eq!(field(&frame.value, "type"), Some(&kw(command)));
            write_frame(&mut socket, &response.to_nippy(), &opts).unwrap();
        };
        let complete = Request::new("command-complete");
        let reopen = Request::new("reopen")
            .with("db-name", N::Text("docs".into()))
            .with("db-type", N::Text("engine".into()));
        reply("set-client-id", &Request::new("set-client-id-ok"));
        reply("doc-count", &reopen);
        reply("new-search-engine", &complete);
        reply("doc-count", &reopen);
        reply("admin-status", &complete);
        reply("doc-count", &complete.with("result", N::Long(7)));
    });

    let pool = Pool::new(addr, None, None, Some(N::Uuid([1; 16])), opts, 1);
    let count = Request::new("doc-count").with("args", N::Vector(vec![N::Text("docs".into())]));
    let deadline = Instant::now() + timeout;
    let error = pool.request(&count, deadline).unwrap_err();
    assert!(matches!(error.kind, ErrorKind::Protocol(_)));
    assert_eq!(pool.generation(), 0);
    assert!(matches!(
        pool.request(&count, deadline).unwrap(),
        Response::Complete(N::Long(7))
    ));
    server.join().unwrap();
}

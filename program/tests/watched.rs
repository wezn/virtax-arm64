//! A watched channel's connection is given up as a node's call gives it up:
//! a node that drops what is sent to it, as a host gone without a word does,
//! fails the call within seconds, not after the kernel's own retries.

use std::time::{Duration, Instant};

/// A listener whose queue of connections is full and never taken from: the
/// kernel drops what is sent to open another, as a host gone without a word
/// does. Answers its port, the listener and the connections that fill it.
async fn unanswering() -> (u16, tokio::net::TcpListener, Vec<tokio::net::TcpStream>) {
    let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
    socket
        .bind("127.0.0.1:0".parse().expect("an address"))
        .expect("bound");
    let listener = socket.listen(0).expect("listening");
    let port = listener.local_addr().expect("an address").port();
    let mut filling = Vec::new();
    loop {
        let connecting = tokio::net::TcpStream::connect(("127.0.0.1", port));
        match tokio::time::timeout(Duration::from_millis(300), connecting).await {
            Ok(stream) => filling.push(stream.expect("connected")),
            Err(_) => return (port, listener, filling),
        }
        assert!(filling.len() < 64, "the queue fills");
    }
}

#[tokio::test]
async fn a_watched_channel_to_a_node_that_drops_what_is_sent_fails_its_call_within_seconds() {
    let (port, _listener, _filling) = unanswering().await;
    let channel = virtax_program::watched_tcp_channel("127.0.0.1", port).expect("a channel");
    let started = Instant::now();
    let called = tokio::time::timeout(Duration::from_secs(20), async {
        use tower::ServiceExt;
        let request = tonic::codegen::http::Request::builder()
            .uri(format!("http://127.0.0.1:{port}/virtax.test.Nothing/Call"))
            .body(tonic::body::Body::empty())
            .expect("a request");
        channel.oneshot(request).await
    })
    .await;
    let took = started.elapsed();
    let Ok(Err(error)) = called else {
        panic!("the call is not failed within 20 s: {called:?}");
    };
    assert!(
        took < virtax_program::NODE_CONNECT + Duration::from_secs(2),
        "failed after {took:?}, past the connection's {:?}: {error:?}",
        virtax_program::NODE_CONNECT
    );
}

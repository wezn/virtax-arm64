use super::*;

/// Whether `stream` was closed by the ingress node within `within`: its end
/// read, or the connection reset.
async fn closed_within(stream: &mut TcpStream, within: Duration) -> bool {
    let mut byte = [0u8; 1];
    loop {
        match tokio::time::timeout(within, stream.read(&mut byte)).await {
            Err(_) => return false,
            Ok(Ok(0) | Err(_)) => return true,
            // What the node sends first, a ServerHello say: read on.
            Ok(Ok(_)) => {}
        }
    }
}

fn state(at: Ipv4Addr) -> String {
    let made = certificate(&["*.example.test"]);
    [
        host("t", "t.example.test", Mode::Http, "running", 8080, ""),
        certificate_entry(&made),
    ]
    .concat()
    .replace("ADDRESS", &at.to_string())
}

/// A connection to ports 80 and 443 that does not show what it is for
/// within 10 seconds is closed: one that sends nothing, and one that sends
/// its ClientHello and no more.
#[tokio::test]
async fn a_connection_that_does_not_show_what_it_is_for_within_10_seconds_is_closed() {
    let at = address(101);
    let ingress = Ingress::start(at, &state(at)).await;
    let started = Instant::now();
    let mut silent_80 = TcpStream::connect((at, 80)).await.unwrap();
    let mut silent_443 = TcpStream::connect((at, 443)).await.unwrap();
    let mut hello_only = TcpStream::connect((at, 443)).await.unwrap();
    hello_only
        .write_all(&hello("t.example.test"))
        .await
        .unwrap();
    let mut half_head = TcpStream::connect((at, 80)).await.unwrap();
    half_head
        .write_all(b"GET / HTTP/1.1\r\nHost: t.exa")
        .await
        .unwrap();
    for stream in [
        &mut silent_80,
        &mut silent_443,
        &mut hello_only,
        &mut half_head,
    ] {
        assert!(closed_within(stream, Duration::from_secs(12)).await);
    }
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(9) && took < Duration::from_secs(13),
        "{took:?}"
    );
    ingress.stop().await;
}

/// The ClientHello a caller sends for `name`, as bytes.
fn hello(name: &str) -> Vec<u8> {
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anything))
        .with_no_client_auth();
    let mut connection = rustls::ClientConnection::new(
        Arc::new(config),
        ServerName::try_from(name.to_owned()).unwrap(),
    )
    .unwrap();
    let mut hello = Vec::new();
    while connection.wants_write() {
        connection.write_tls(&mut hello).unwrap();
    }
    hello
}

/// A connection from `from` to `to`.
async fn from(from: Ipv4Addr, to: SocketAddr) -> TcpStream {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(SocketAddr::new(IpAddr::V4(from), 0)).unwrap();
    socket.connect(to).await.unwrap()
}

/// One address cannot take the node's whole count: one more connection
/// than it may have is closed at once, and another address's is taken.
#[tokio::test]
async fn one_address_cannot_take_the_nodes_whole_count() {
    // The test holds more connections than a shell's soft limit may allow.
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a live rlimit the call fills, then reads.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit), 0);
        limit.rlim_cur = limit.rlim_max;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit), 0);
    }
    let at = address(102);
    let ingress = Ingress::start(at, &state(at)).await;
    let to = SocketAddr::new(IpAddr::V4(at), 80);
    let [a, b, c, _] = at.octets();
    let (one, another) = (Ipv4Addr::new(a, b, c, 201), Ipv4Addr::new(a, b, c, 202));
    let mut taken = Vec::new();
    for _ in 0..4096 {
        taken.push(from(one, to).await);
    }
    let mut more = from(one, to).await;
    assert!(
        closed_within(&mut more, Duration::from_secs(1)).await,
        "one more from the same address is closed at once"
    );
    let mut theirs = from(another, to).await;
    assert!(
        !closed_within(&mut theirs, Duration::from_secs(1)).await,
        "another address's connection is taken"
    );
    drop(taken);
    ingress.stop().await;
}

/// An upgraded stream from `from` through the http host of `name`, open
/// and answering.
async fn upgraded_from(
    from_address: Ipv4Addr,
    at: Ipv4Addr,
    name: &str,
) -> TokioIo<hyper::upgrade::Upgraded> {
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anything))
        .with_no_client_auth();
    let stream = from(from_address, SocketAddr::new(IpAddr::V4(at), 443)).await;
    let stream = TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from(name.to_owned()).unwrap(), stream)
        .await
        .unwrap();
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection.with_upgrades());
    let request = Request::get("/socket")
        .header("host", name)
        .header("connection", "upgrade")
        .header("upgrade", "echo")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut upgraded = TokioIo::new(hyper::upgrade::on(response).await.unwrap());
    upgraded.write_all(b"open").await.unwrap();
    let mut back = [0u8; 4];
    upgraded.read_exact(&mut back).await.unwrap();
    upgraded
}

/// A stream a connection is upgraded to keeps the connection's place in
/// the count for as long as it is open, and gives it back when it ends.
#[tokio::test]
async fn an_upgraded_stream_keeps_its_place_in_the_count_while_it_is_open() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a live rlimit the call fills, then reads.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit), 0);
        limit.rlim_cur = limit.rlim_max;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit), 0);
    }
    let at = address(105);
    let made = certificate(&["a.example.test"]);
    let port = echo_upgraded(at).await;
    let state = [
        host("a", "a.example.test", Mode::Http, "running", port, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;
    let [a, b, c, _] = at.octets();
    let one = Ipv4Addr::new(a, b, c, 203);
    let mut streams = Vec::new();
    for _ in 0..10 {
        streams.push(upgraded_from(one, at, "a.example.test").await);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let to = SocketAddr::new(IpAddr::V4(at), 80);
    let mut taken = Vec::new();
    for _ in 0..(4096 - 10) {
        taken.push(from(one, to).await);
    }
    let mut more = from(one, to).await;
    assert!(
        closed_within(&mut more, Duration::from_secs(1)).await,
        "the ten upgraded streams hold ten of the address's places"
    );
    drop(streams);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut after = from(one, to).await;
    assert!(
        !closed_within(&mut after, Duration::from_secs(1)).await,
        "an upgraded stream that ended gave its place back"
    );
    drop(taken);
    ingress.stop().await;
}

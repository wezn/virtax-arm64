use super::*;

async fn get_with(
    send: &mut SendRequest<Empty<Bytes>>,
    headers: &[(&str, &str)],
) -> (StatusCode, String) {
    let mut request = Request::get("/");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = send
        .send_request(request.body(Empty::new()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn a_request_for_another_name_than_its_connections_reaches_no_machine() {
    let at = address(81);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let public = echo_http(at, "public").await;
    let admin = echo_http(at, "admin").await;
    let wildcard = echo_http(at, "wildcard").await;
    let state = [
        host(
            "p",
            "public.example.test",
            Mode::Http,
            "running",
            public,
            "",
        ),
        host(
            "a",
            "admin.example.test",
            Mode::Http,
            "running",
            admin,
            "from = [\"192.0.2.0/24\"]",
        ),
        host("w", "*.example.test", Mode::Http, "running", wildcard, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let mut send = http(tls(at, "public.example.test", &[]).await.unwrap()).await;
    for other in ["admin.example.test", "other.test", "x.example.test"] {
        let (status, body) = get(&mut send, other, "/").await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{other}: {body}");
        assert!(
            !body.starts_with("admin\n") && !body.starts_with("wildcard\n"),
            "{body}"
        );
    }
    let (status, body) = get(&mut send, "PUBLIC.example.test:443", "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.starts_with("public\n"), "{body}");

    let mut send = http(tls(at, "x.example.test", &[]).await.unwrap()).await;
    let (status, body) = get(&mut send, "y.example.test", "/").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a name the wildcard covers that no other host has"
    );
    assert!(body.starts_with("wildcard\n"), "{body}");
    for other in [
        "admin.example.test",
        "public.example.test",
        "a.b.example.test",
    ] {
        let (status, body) = get(&mut send, other, "/").await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{other}: {body}");
    }
    ingress.stop().await;
}

#[tokio::test]
async fn x_forwarded_host_is_always_a_name_of_the_machines_own_host() {
    let at = address(82);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let exact = echo_http(at, "exact").await;
    let wildcard = echo_http(at, "wildcard").await;
    let state = [
        host("a", "a.example.test", Mode::Http, "running", exact, ""),
        host("w", "*.example.test", Mode::Http, "running", wildcard, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let mut send = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    let (_, body) = get_with(
        &mut send,
        &[
            ("host", "a.example.test"),
            ("x-forwarded-host", "evil.test"),
        ],
    )
    .await;
    assert!(
        body.contains("\nx-forwarded-host: a.example.test\n"),
        "{body}"
    );
    let (_, body) = get_with(&mut send, &[("host", "evil.test")]).await;
    assert!(!body.contains("x-forwarded-host: evil.test"), "{body}");

    let mut send = http(tls(at, "x.example.test", &[]).await.unwrap()).await;
    let (_, body) = get_with(&mut send, &[("host", "y.example.test")]).await;
    assert!(
        body.contains("\nx-forwarded-host: y.example.test\n"),
        "{body}"
    );
    ingress.stop().await;
}

#[tokio::test]
async fn port_80_redirects_only_a_caller_the_hosts_from_lets_in() {
    let at = address(83);
    let made = certificate(&["*.example.test"]);
    let state = [
        host("o", "open.example.test", Mode::Http, "running", 8080, ""),
        host(
            "c",
            "closed.example.test",
            Mode::Http,
            "running",
            8080,
            "from = [\"192.0.2.0/24\"]",
        ),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;
    let open = plain(at, "open.example.test", "/p").await;
    assert_eq!(open.status(), StatusCode::PERMANENT_REDIRECT);
    let closed = plain(at, "closed.example.test", "/p").await;
    let nobody = plain(at, "nobody.test", "/p").await;
    assert_eq!(
        closed.status(),
        nobody.status(),
        "as for a name no host has"
    );
    assert!(closed.headers().get("location").is_none());
    ingress.stop().await;
}

#[tokio::test]
async fn an_http2_request_names_its_host_by_its_authority() {
    let at = address(84);
    let made = certificate(&["*.example.test"]);
    let one = echo_http(at, "one").await;
    let two = echo_http(at, "two").await;
    let state = [
        host("a", "a.example.test", Mode::Http, "running", one, ""),
        host("b", "b.example.test", Mode::Http, "running", two, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;
    let stream = tls(at, "a.example.test", &[b"h2"]).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let mut ask = async |uri: &str, host: Option<&str>| {
        let mut request = Request::get(uri);
        if let Some(host) = host {
            request = request.header("host", host);
        }
        let response = send
            .send_request(request.body(Empty::<Bytes>::new()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    };
    let (status, body) = ask("https://b.example.test/", None).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    let (status, body) = ask("https://a.example.test/", Some("a.example.test:443")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for (authority, host) in [
        ("https://a.example.test/", "b.example.test"),
        ("https://b.example.test/", "a.example.test"),
    ] {
        let (status, body) = ask(authority, Some(host)).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{authority} {host}: {body}"
        );
    }
    ingress.stop().await;
}

async fn raw_status(at: Ipv4Addr, name: &str, request: &str) -> String {
    let mut stream = tls(at, name, &[b"http/1.1"]).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = vec![0u8; 512];
    let read = tokio::time::timeout(PATIENCE, stream.read(&mut answer))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&answer[..read])
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn a_malformed_host_is_400_and_the_machine_is_sent_the_name_as_it_was_checked() {
    let at = address(85);
    let made = certificate(&["*.example.test"]);
    let public = echo_http(at, "public").await;
    let admin = echo_http(at, "admin").await;
    let state = [
        host(
            "p",
            "public.example.test",
            Mode::Http,
            "running",
            public,
            "",
        ),
        host("a", "admin.example.test", Mode::Http, "running", admin, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let mut send = http(tls(at, "public.example.test", &[]).await.unwrap()).await;
    for malformed in [
        "admin.example.test@public.example.test",
        "admin.example.test:x@public.example.test:443",
        "public.example.test:abc",
        "public.example.test:99999",
    ] {
        let (status, body) = get(&mut send, malformed, "/").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{malformed}: {body}");
        assert_eq!(body, "", "{malformed}");
    }
    for (spelled, sent) in [
        ("public.example.test.", "public.example.test"),
        ("PUBLIC.example.test:443", "public.example.test:443"),
    ] {
        let (status, body) = get(&mut send, spelled, "/").await;
        assert_eq!(status, StatusCode::OK, "{spelled}: {body}");
        assert!(body.starts_with("public\n"), "{spelled}: {body}");
        assert!(
            body.contains(&format!("\nhost: {sent}\n")),
            "{spelled}: {body}"
        );
        assert!(!body.contains("admin"), "{spelled}: {body}");
    }

    let stream = tls(at, "public.example.test", &[b"h2"]).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let request = Request::get("https://admin.example.test@public.example.test/")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a user in :authority"
    );
    for (uri, sent) in [(
        "https://public.example.test.:443/",
        "public.example.test:443",
    )] {
        let request = Request::get(uri).body(Empty::<Bytes>::new()).unwrap();
        let response = send.send_request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains(&format!("\nhost: {sent}\n")), "{uri}: {body}");
        assert!(!body.contains("admin"), "{uri}: {body}");
    }

    let two = "GET / HTTP/1.1\r\nHost: public.example.test\r\nHost: admin.example.test\r\n\r\n";
    assert!(
        raw_status(at, "public.example.test", two)
            .await
            .contains(" 400 "),
        "two Host headers"
    );
    let same = "GET / HTTP/1.1\r\nHost: public.example.test\r\nHost: public.example.test\r\n\r\n";
    assert!(
        raw_status(at, "public.example.test", same)
            .await
            .contains(" 400 "),
        "two Host headers, even of one name"
    );
    ingress.stop().await;
}

/// A machine that answers every request with five pieces, a moment apart.
async fn slow_answers(at: Ipv4Addr) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    if stream.read(&mut byte).await.unwrap_or(0) == 0 {
                        return;
                    }
                    head.push(byte[0]);
                }
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                    .await;
                for piece in 0..5 {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    let _ = stream
                        .write_all(format!("2\r\n{piece}\n\r\n").as_bytes())
                        .await;
                }
                let _ = stream.write_all(b"0\r\n\r\n").await;
            });
        }
    });
    port
}

/// A request for another name that the connection's wildcard covers is
/// answered as one for the connection's own: to its end by the machine it
/// went to, also when the host is pointed elsewhere meanwhile.
#[tokio::test]
async fn a_response_for_another_name_is_answered_to_its_end_when_its_host_is_pointed_elsewhere() {
    let at = address(104);
    let made = certificate(&["*.example.test"]);
    let one = slow_answers(at).await;
    let two = slow_answers(at).await;
    let pointed = |port: u16| {
        [
            host("w", "*.example.test", Mode::Http, "running", port, ""),
            certificate_entry(&made),
        ]
        .concat()
    };
    let ingress = Ingress::start(at, &pointed(one)).await;
    let mut send = http(tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let response = send
        .send_request(
            Request::get("/")
                .header("host", "b.example.test")
                .body(Empty::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reading = tokio::spawn(async move {
        response
            .into_body()
            .collect()
            .await
            .map(|body| body.to_bytes())
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    ingress.change(&pointed(two));
    let body = tokio::time::timeout(PATIENCE, reading)
        .await
        .unwrap()
        .unwrap()
        .expect("answered to its end");
    assert_eq!(&body[..], b"0\n1\n2\n3\n4\n");
    ingress.stop().await;
}

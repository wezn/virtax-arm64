use std::future::Future;

use tokio::io::AsyncRead;

use super::*;

/// How long a connection may go on once its node has learned that it is no
/// longer to: a moment, not until it is next used.
const ENDING: Duration = Duration::from_secs(5);

async fn learned<F, Seen>(what: &str, mut seen: F)
where
    F: FnMut() -> Seen,
    Seen: Future<Output = bool>,
{
    let started = Instant::now();
    while !seen().await {
        assert!(started.elapsed() < PATIENCE, "{what} was never learned");
        tokio::time::sleep(PAUSE).await;
    }
}

async fn ends<S: AsyncRead + Unpin>(stream: &mut S, what: &str) {
    let mut byte = [0u8; 1];
    match tokio::time::timeout(ENDING, stream.read(&mut byte)).await {
        Ok(Ok(0) | Err(_)) => {}
        Ok(Ok(_)) => panic!("{what} sent a byte instead of ending"),
        Err(_) => panic!("{what} went on"),
    }
}

async fn http_ends(send: &mut SendRequest<Empty<Bytes>>, what: &str) {
    match tokio::time::timeout(ENDING, async {
        while !send.is_closed() {
            tokio::time::sleep(PAUSE).await;
        }
    })
    .await
    {
        Ok(()) => {}
        Err(_) => panic!("{what} went on"),
    }
}

async fn fresh_get(at: Ipv4Addr, name: &str) -> Option<(StatusCode, String)> {
    let stream = tls(at, name, &[]).await.ok()?;
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .ok()?;
    tokio::spawn(connection);
    let request = Request::get("/")
        .header("host", name)
        .body(Empty::<Bytes>::new())
        .ok()?;
    let response = send.send_request(request).await.ok()?;
    let status = response.status();
    let body = response.into_body().collect().await.ok()?.to_bytes();
    Some((status, String::from_utf8_lossy(&body).into_owned()))
}

async fn fresh_refused(at: Ipv4Addr, name: &str) -> bool {
    match tls(at, name, &[]).await {
        Err(_) => true,
        Ok(mut stream) => {
            let mut byte = [0u8; 1];
            matches!(
                tokio::time::timeout(ENDING, stream.read(&mut byte)).await,
                Ok(Ok(0) | Err(_))
            )
        }
    }
}

/// A machine that says who it is to every connection, then echoes.
async fn labelled_raw(at: Ipv4Addr, label: &'static [u8; 3]) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                if stream.write_all(label).await.is_err() {
                    return;
                }
                let (mut read, mut write) = stream.into_split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    port
}

async fn said<S: AsyncRead + Unpin>(stream: &mut S) -> [u8; 3] {
    let mut label = [0u8; 3];
    stream.read_exact(&mut label).await.unwrap();
    label
}

fn at_nothing(id: &str, hostname: &str) -> String {
    format!(
        r#"
        [[hosts]]
        id = "{id}"
        hostname = "{hostname}"
        mode = "http"
        certificate = "c1"
        "#
    )
}

#[tokio::test]
async fn an_http_connections_next_request_goes_where_its_host_points_then() {
    let at = address(71);
    let made = certificate(&["*.example.test"]);
    let one = echo_http(at, "one").await;
    let two = echo_http(at, "two").await;
    let name = "a.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("a", name, Mode::Http, "running", one, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut kept = http(tls(at, name, &[]).await.unwrap()).await;
    assert!(get(&mut kept, name, "/").await.1.starts_with("one\n"));

    ingress.change(
        &[
            host("a", name, Mode::Http, "running", two, ""),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host pointed elsewhere", || async {
        fresh_get(at, name)
            .await
            .is_some_and(|(_, body)| body.starts_with("two\n"))
    })
    .await;
    let (status, body) = get(&mut kept, name, "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.starts_with("two\n"), "{body}");

    ingress.change(&[at_nothing("a", name), certificate_entry(&made)].concat());
    learned("the host pointed at nothing", || async {
        fresh_get(at, name)
            .await
            .is_some_and(|(status, _)| status == StatusCode::BAD_GATEWAY)
    })
    .await;
    assert_eq!(get(&mut kept, name, "/").await.0, StatusCode::BAD_GATEWAY);
    ingress.stop().await;
}

#[tokio::test]
async fn an_http_connection_ends_when_its_caller_is_let_in_no_longer_or_its_host_is_removed() {
    let at = address(72);
    let made = certificate(&["*.example.test"]);
    let port = echo_http(at, "machine").await;
    let others = host("b", "b.example.test", Mode::Http, "running", port, "");
    let ingress = Ingress::start(
        at,
        &[
            host("a", "a.example.test", Mode::Http, "running", port, ""),
            others.clone(),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut narrowed = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    assert_eq!(
        get(&mut narrowed, "a.example.test", "/").await.0,
        StatusCode::OK
    );
    let mut removed = http(tls(at, "b.example.test", &[]).await.unwrap()).await;
    assert_eq!(
        get(&mut removed, "b.example.test", "/").await.0,
        StatusCode::OK
    );

    ingress.change(
        &[
            host(
                "a",
                "a.example.test",
                Mode::Http,
                "running",
                port,
                "from = [\"192.0.2.0/24\"]",
            ),
            others,
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the narrowed from", || fresh_refused(at, "a.example.test")).await;
    http_ends(
        &mut narrowed,
        "a connection whose caller is let in no longer",
    )
    .await;

    ingress.change(&certificate_entry(&made));
    learned("the removed host", || fresh_refused(at, "b.example.test")).await;
    http_ends(&mut removed, "a connection whose host was removed").await;
    ingress.stop().await;
}

#[tokio::test]
async fn a_tls_connection_ends_when_its_host_points_elsewhere_or_is_removed() {
    let at = address(73);
    let made = certificate(&["*.example.test"]);
    let one = labelled_raw(at, b"one").await;
    let two = labelled_raw(at, b"two").await;
    let name = "t.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("t", name, Mode::Tls, "running", one, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut kept = tls(at, name, &[]).await.unwrap();
    assert_eq!(&said(&mut kept).await, b"one");

    ingress.change(
        &[
            host("t", name, Mode::Tls, "running", two, ""),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host pointed elsewhere", || async {
        match tls(at, name, &[]).await {
            Ok(mut fresh) => &said(&mut fresh).await == b"two",
            Err(_) => false,
        }
    })
    .await;
    ends(&mut kept, "a tls connection whose host points elsewhere").await;

    let mut kept = tls(at, name, &[]).await.unwrap();
    assert_eq!(&said(&mut kept).await, b"two");
    ingress.change(&certificate_entry(&made));
    learned("the removed host", || fresh_refused(at, name)).await;
    ends(&mut kept, "a tls connection whose host was removed").await;
    ingress.stop().await;
}

#[tokio::test]
async fn a_pass_connection_ends_when_its_host_points_elsewhere() {
    let at = address(74);
    let ingress_certificate = certificate(&["*.example.test"]);
    let first = certificate(&["p.example.test"]);
    let second = certificate(&["p.example.test"]);
    let one = echo_tls(at, &first).await;
    let two = echo_tls(at, &second).await;
    let name = "p.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("p", name, Mode::Pass, "running", one, ""),
            certificate_entry(&ingress_certificate),
        ]
        .concat(),
    )
    .await;
    let mut kept = tls(at, name, &[]).await.unwrap();
    assert_eq!(shown(&kept), first.der);
    kept.write_all(b"x").await.unwrap();
    let mut back = [0u8; 1];
    kept.read_exact(&mut back).await.unwrap();

    ingress.change(
        &[
            host("p", name, Mode::Pass, "running", two, ""),
            certificate_entry(&ingress_certificate),
        ]
        .concat(),
    );
    learned("the host pointed elsewhere", || async {
        tls(at, name, &[])
            .await
            .is_ok_and(|fresh| shown(&fresh) == second.der)
    })
    .await;
    ends(&mut kept, "a pass connection whose host points elsewhere").await;
    ingress.stop().await;
}

#[tokio::test]
async fn an_upgraded_connection_ends_when_its_host_points_elsewhere() {
    let at = address(75);
    let made = certificate(&["a.example.test"]);
    let sockets = echo_upgraded(at).await;
    let two = echo_http(at, "two").await;
    let name = "a.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("a", name, Mode::Http, "running", sockets, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let stream = tls(at, name, &[]).await.unwrap();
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
    upgraded.write_all(b"up").await.unwrap();
    let mut back = [0u8; 2];
    upgraded.read_exact(&mut back).await.unwrap();

    ingress.change(
        &[
            host("a", name, Mode::Http, "running", two, ""),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host pointed elsewhere", || async {
        fresh_get(at, name)
            .await
            .is_some_and(|(_, body)| body.starts_with("two\n"))
    })
    .await;
    ends(
        &mut upgraded,
        "an upgraded connection whose host points elsewhere",
    )
    .await;
    ingress.stop().await;
}

async fn slow_http(at: Ipv4Addr, label: &'static str, takes: Duration) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_: Request<Incoming>| async move {
                    tokio::time::sleep(takes).await;
                    Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(label))))
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    port
}

#[tokio::test]
async fn a_request_in_flight_as_its_host_points_elsewhere_is_answered_by_its_machine() {
    let at = address(76);
    let made = certificate(&["*.example.test"]);
    let slow = slow_http(at, "slow", Duration::from_secs(3)).await;
    let two = echo_http(at, "two").await;
    let name = "a.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("a", name, Mode::Http, "running", slow, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut kept = http(tls(at, name, &[]).await.unwrap()).await;
    let request = Request::get("/")
        .header("host", name)
        .body(Empty::<Bytes>::new())
        .unwrap();
    let answered = kept.send_request(request);
    let (answered, ()) = tokio::join!(answered, async {
        tokio::time::sleep(PAUSE).await;
        ingress.change(
            &[
                host("a", name, Mode::Http, "running", two, ""),
                certificate_entry(&made),
            ]
            .concat(),
        );
        learned("the host pointed elsewhere", || async {
            fresh_get(at, name)
                .await
                .is_some_and(|(_, body)| body.starts_with("two\n"))
        })
        .await;
    });
    let body = answered
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&body[..], b"slow");
    assert!(get(&mut kept, name, "/").await.1.starts_with("two\n"));
    ingress.stop().await;
}

/// A machine that counts the connections made to it, and says nothing.
async fn counted(at: Ipv4Addr) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let made = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counting = Arc::clone(&made);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let (mut read, mut write) = stream.into_split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    (port, made)
}

fn hibernated(at: Ipv4Addr, phase: &str) -> String {
    format!(
        r#"
        [[machines]]
        id = "sleeping"
        address = "{at}"
        on = "worker-0"
        phase = "{phase}"
        "#
    )
}

#[tokio::test]
async fn a_host_removed_while_its_machine_wakes_never_reaches_the_machine() {
    let at = address(77);
    let made = certificate(&["*.example.test"]);
    let (pass_port, passed) = counted(at).await;
    let (tls_port, tlsed) = counted(at).await;
    let hosts = [
        host(
            "p",
            "p.example.test",
            Mode::Pass,
            "sleeping",
            pass_port,
            "wakes = true",
        ),
        host(
            "t",
            "t.example.test",
            Mode::Tls,
            "sleeping",
            tls_port,
            "wakes = true\nproxy-protocol = true",
        ),
    ]
    .concat();
    let ingress = Ingress::start(
        at,
        &[
            hibernated(at, "hibernated"),
            hosts.clone(),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let pass = tokio::spawn(async move { tls(at, "p.example.test", &[]).await });
    // A tls host's caller is held once its handshake is done.
    let mut shaken = tls(at, "t.example.test", &[]).await.unwrap();
    let tls_host = tokio::spawn(async move {
        let mut byte = [0u8; 1];
        shaken.read(&mut byte).await
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !pass.is_finished(),
        "the pass connection is held while its machine wakes"
    );
    assert!(
        !tls_host.is_finished(),
        "the tls connection is held while its machine wakes"
    );

    ingress.change(&[hibernated(at, "running"), certificate_entry(&made)].concat());
    refused(tokio::time::timeout(ENDING, pass).await.unwrap().unwrap()).await;
    let read = tokio::time::timeout(ENDING, tls_host)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "the tls connection ends: {read:?}"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        passed.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the pass host's machine was never dialed"
    );
    assert_eq!(
        tlsed.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the tls host's machine was never dialed"
    );
    ingress.stop().await;
}

#[tokio::test]
async fn an_http2_connections_streams_go_where_its_host_points_and_end_with_it() {
    let at = address(78);
    let made = certificate(&["*.example.test"]);
    let one = echo_http(at, "one").await;
    let two = echo_http(at, "two").await;
    let name = "a.example.test";
    let ingress = Ingress::start(
        at,
        &[
            host("a", name, Mode::Http, "running", one, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let stream = tls(at, name, &[b"h2"]).await.unwrap();
    let (send, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap();
    let connection = tokio::spawn(connection);
    let several = async |send: &hyper::client::conn::http2::SendRequest<Empty<Bytes>>| {
        let asked: Vec<_> = (0..4)
            .map(|_| {
                let mut send = send.clone();
                tokio::spawn(async move {
                    let request = Request::get("https://a.example.test/")
                        .body(Empty::new())
                        .unwrap();
                    let response = send.send_request(request).await.unwrap();
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    String::from_utf8(body.to_vec()).unwrap()
                })
            })
            .collect();
        let mut bodies = Vec::new();
        for one in asked {
            bodies.push(one.await.unwrap());
        }
        bodies
    };
    for body in several(&send).await {
        assert!(body.starts_with("one\n"), "{body}");
    }

    ingress.change(
        &[
            host("a", name, Mode::Http, "running", two, ""),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host pointed elsewhere", || async {
        fresh_get(at, name)
            .await
            .is_some_and(|(_, body)| body.starts_with("two\n"))
    })
    .await;
    for body in several(&send).await {
        assert!(body.starts_with("two\n"), "{body}");
    }

    ingress.change(
        &[
            host(
                "a",
                name,
                Mode::Http,
                "running",
                two,
                "from = [\"192.0.2.0/24\"]",
            ),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the narrowed from", || fresh_refused(at, name)).await;
    tokio::time::timeout(ENDING, connection)
        .await
        .expect("an http2 connection whose caller is let in no longer went on")
        .unwrap()
        .ok();
    ingress.stop().await;
}

#[tokio::test]
async fn a_connection_ends_when_its_hosts_mode_changes_or_another_host_takes_its_name() {
    let at = address(79);
    let made = certificate(&["*.example.test"]);
    let port = echo_http(at, "exact").await;
    let wildcard = echo_http(at, "wildcard").await;
    let raw = labelled_raw(at, b"raw").await;
    let ingress = Ingress::start(
        at,
        &[
            host("a", "a.example.test", Mode::Http, "running", port, ""),
            host("b", "b.example.test", Mode::Http, "running", port, ""),
            host("w", "*.example.test", Mode::Http, "running", wildcard, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut moded = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    assert!(
        get(&mut moded, "a.example.test", "/")
            .await
            .1
            .starts_with("exact\n")
    );
    let mut taken = http(tls(at, "b.example.test", &[]).await.unwrap()).await;
    assert!(
        get(&mut taken, "b.example.test", "/")
            .await
            .1
            .starts_with("exact\n")
    );

    ingress.change(
        &[
            host("a", "a.example.test", Mode::Tls, "running", raw, ""),
            host("w", "*.example.test", Mode::Http, "running", wildcard, ""),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the mode changed and the name taken", || async {
        let moded = match tls(at, "a.example.test", &[]).await {
            Ok(mut fresh) => {
                let mut label = [0u8; 3];
                let read = tokio::time::timeout(PAUSE, fresh.read_exact(&mut label)).await;
                matches!(read, Ok(Ok(_))) && &label == b"raw"
            }
            Err(_) => false,
        };
        moded
            && fresh_get(at, "b.example.test")
                .await
                .is_some_and(|(_, body)| body.starts_with("wildcard\n"))
    })
    .await;
    http_ends(&mut moded, "an http connection whose host is now tls").await;
    http_ends(&mut taken, "a connection whose name another host now has").await;
    ingress.stop().await;
}

#[tokio::test]
async fn a_change_to_another_host_leaves_a_connection_as_it_is() {
    let at = address(80);
    let made = certificate(&["*.example.test"]);
    let port = echo_http(at, "machine").await;
    let other = echo_http(at, "other").await;
    let raw = labelled_raw(at, b"raw").await;
    let kept = [
        host("a", "a.example.test", Mode::Http, "running", port, ""),
        host("t", "t.example.test", Mode::Tls, "running", raw, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(
        at,
        &[
            kept.clone(),
            host("b", "b.example.test", Mode::Http, "running", port, ""),
        ]
        .concat(),
    )
    .await;
    let mut send = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    assert_eq!(
        get(&mut send, "a.example.test", "/").await.0,
        StatusCode::OK
    );
    let mut bytes = tls(at, "t.example.test", &[]).await.unwrap();
    assert_eq!(&said(&mut bytes).await, b"raw");

    for change in [
        host("b", "b.example.test", Mode::Http, "running", other, ""),
        host(
            "b",
            "b.example.test",
            Mode::Http,
            "running",
            other,
            "from = [\"192.0.2.0/24\"]",
        ),
        String::new(),
    ] {
        ingress.change(&[kept.clone(), change.clone()].concat());
        learned("the other host's change", || async {
            match change.is_empty() || change.contains("from") {
                true => fresh_refused(at, "b.example.test").await,
                false => fresh_get(at, "b.example.test")
                    .await
                    .is_some_and(|(_, body)| body.starts_with("other\n")),
            }
        })
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (status, body) = get(&mut send, "a.example.test", "/").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.starts_with("machine\n"), "{body}");
        bytes.write_all(b"x").await.unwrap();
        let mut back = [0u8; 1];
        bytes.read_exact(&mut back).await.unwrap();
        assert_eq!(&back, b"x");
    }
    ingress.stop().await;
}

/// An upgraded stream on `stream` for `name`, its echo answered once.
async fn upgraded_for<S>(stream: S, name: &str, upgrade: &str) -> TokioIo<hyper::upgrade::Upgraded>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection.with_upgrades());
    let request = Request::get("/socket")
        .header("host", name)
        .header("connection", "upgrade")
        .header("upgrade", upgrade)
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut upgraded = TokioIo::new(hyper::upgrade::on(response).await.unwrap());
    upgraded.write_all(b"up").await.unwrap();
    let mut back = [0u8; 2];
    upgraded.read_exact(&mut back).await.unwrap();
    upgraded
}

/// A connection to the cluster's own names, the control API's and the
/// console's (an upgraded stream of it too), ends when their from no longer
/// lets its caller in, as a host's connection does.
#[tokio::test]
async fn a_connection_to_an_own_name_ends_when_its_caller_is_let_in_no_longer() {
    let at = address(86);
    let control = address(87);
    control_api(control).await;
    console(control).await;
    let made = certificate(&["api.example.test", "console.example.test"]);
    let names = ["api.example.test", "console.example.test"];
    let open = own_names(
        &names,
        &made,
        &[
            own_name("api", "api.example.test", ""),
            own_name("console", "console.example.test", ""),
        ]
        .concat(),
    );
    let ingress = Ingress::with_control(at, control, &open).await;
    let mut api = tls(at, "api.example.test", &[b"h2"]).await.unwrap();
    let mut greeting = [0u8; 12];
    api.read_exact(&mut greeting).await.unwrap();
    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    assert_eq!(
        get(&mut send, "console.example.test", "/").await.0,
        StatusCode::OK
    );
    let mut live = upgraded_for(
        tls(at, "console.example.test", &[]).await.unwrap(),
        "console.example.test",
        "websocket",
    )
    .await;

    let narrowed = "from = [\"192.0.2.0/24\"]";
    ingress.change(&own_names(
        &names,
        &made,
        &[
            own_name("api", "api.example.test", narrowed),
            own_name("console", "console.example.test", narrowed),
        ]
        .concat(),
    ));
    learned("the narrowed from", || {
        fresh_refused(at, "api.example.test")
    })
    .await;
    ends(
        &mut api,
        "a connection to the API whose caller is let in no longer",
    )
    .await;
    http_ends(
        &mut send,
        "a connection to the console whose caller is let in no longer",
    )
    .await;
    ends(
        &mut live,
        "an upgraded console stream whose caller is let in no longer",
    )
    .await;
    ingress.stop().await;
}

/// A stream upgraded for a name its connection's wildcard host covers holds
/// to that name: once another host has it and does not let the caller in,
/// the stream ends, though the connection's own name is as it was.
#[tokio::test]
async fn an_upgraded_stream_holds_to_the_name_it_was_asked_for() {
    let at = address(88);
    let made = certificate(&["*.example.test"]);
    let sockets = echo_upgraded(at).await;
    let ingress = Ingress::start(
        at,
        &[
            host("w", "*.example.test", Mode::Http, "running", sockets, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut upgraded = upgraded_for(
        tls(at, "a.example.test", &[]).await.unwrap(),
        "b.example.test",
        "echo",
    )
    .await;

    ingress.change(
        &[
            host("w", "*.example.test", Mode::Http, "running", sockets, ""),
            host(
                "b",
                "b.example.test",
                Mode::Http,
                "running",
                sockets,
                "from = [\"192.0.2.0/24\"]",
            ),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host made for the name", || {
        fresh_refused(at, "b.example.test")
    })
    .await;
    ends(
        &mut upgraded,
        "a stream upgraded for a name another host now has",
    )
    .await;
    ingress.stop().await;
}

/// A machine whose every answer is a body that never ends: a byte every
/// tenth of a second.
async fn trickling_http(at: Ipv4Addr) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|_: Request<Incoming>| async {
                    let ticks = tokio_stream::wrappers::IntervalStream::new(tokio::time::interval(
                        Duration::from_millis(100),
                    ));
                    let body = http_body_util::StreamBody::new(tokio_stream::StreamExt::map(
                        ticks,
                        |_| {
                            Ok::<_, std::convert::Infallible>(hyper::body::Frame::data(
                                Bytes::from_static(b"."),
                            ))
                        },
                    ));
                    Ok::<_, hyper::Error>(Response::new(body))
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    port
}

/// A response for a name its connection's wildcard host covers holds to
/// that name, as a stream upgraded for it does: once another host has the
/// name and does not let the caller in, the response's body ends, and the
/// connection goes on for its own name.
#[tokio::test]
async fn a_response_holds_to_the_name_it_was_asked_for() {
    let at = address(89);
    let made = certificate(&["*.example.test"]);
    let trickling = trickling_http(at).await;
    let wildcard = host("w", "*.example.test", Mode::Http, "running", trickling, "");
    let ingress = Ingress::start(at, &[wildcard.clone(), certificate_entry(&made)].concat()).await;
    let stream = tls(at, "a.example.test", &[b"h2"]).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let ask = |uri: &'static str| Request::get(uri).body(Empty::<Bytes>::new()).unwrap();
    let response = send
        .send_request(ask("https://b.example.test/"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap();
    assert_eq!(first.into_data().unwrap(), Bytes::from_static(b"."));

    ingress.change(
        &[
            wildcard,
            host(
                "b",
                "b.example.test",
                Mode::Http,
                "running",
                trickling,
                "from = [\"192.0.2.0/24\"]",
            ),
            certificate_entry(&made),
        ]
        .concat(),
    );
    learned("the host made for the name", || {
        fresh_refused(at, "b.example.test")
    })
    .await;
    let ended = tokio::time::timeout(ENDING, async {
        loop {
            match body.frame().await {
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return,
            }
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "a response for a name another host now has went on"
    );

    let response = send
        .send_request(ask("https://a.example.test/"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    assert!(
        body.frame().await.unwrap().is_ok(),
        "the connection goes on for its own name"
    );
    ingress.stop().await;
}

#![cfg(test)]

#[path = "hosts/nothing.rs"]
mod nothing;

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, ring};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::client::TlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use virtax_program::testing::{Running, loopback};

#[path = "hosts/waking.rs"]
mod waking;

#[path = "hosts/bounded.rs"]
mod bounded;

#[path = "hosts/changed.rs"]
mod changed;

const PATIENCE: Duration = Duration::from_secs(20);
const PAUSE: Duration = Duration::from_millis(50);

struct Made {
    chain: String,
    key: String,
    der: CertificateDer<'static>,
}

fn certificate(names: &[&str]) -> Made {
    let made = rcgen::generate_simple_self_signed(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    Made {
        chain: made.cert.pem(),
        key: made.signing_key.serialize_pem(),
        der: made.cert.der().clone(),
    }
}

fn address(test: u8) -> Ipv4Addr {
    let [a, b, c, _] = loopback().octets();
    Ipv4Addr::new(a, b, c, test)
}

struct Ingress {
    _directory: tempfile::TempDir,
    state: PathBuf,
    address: Ipv4Addr,
    running: Running,
}

impl Ingress {
    async fn start(address: Ipv4Addr, state: &str) -> Self {
        Self::with_control(address, Ipv4Addr::LOCALHOST, state).await
    }

    async fn with_control(address: Ipv4Addr, control: Ipv4Addr, state: &str) -> Self {
        Self::with_controls(address, &[control], state).await
    }

    async fn with_controls(address: Ipv4Addr, controls: &[Ipv4Addr], state: &str) -> Self {
        let controls = controls
            .iter()
            .enumerate()
            .map(|(index, at)| format!(r#"{{ name = "ctl-{index}", at = "{at}" }}"#))
            .collect::<Vec<_>>()
            .join(", ");
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("ingress.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{controls}]
                kek = "kek"
                node_key = "node key"

                [own]
                name = "ingress-0"
                at = "{address}"
                listen = "{address}"
                addresses = []
                "#
            ),
        )
        .unwrap();
        let state_path = directory.path().join("state.toml");
        write(&state_path, &held(address, state));
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-ingress"),
            &[
                "--config",
                config.to_str().unwrap(),
                "--state",
                state_path.to_str().unwrap(),
            ],
        );
        let started = Instant::now();
        while TcpStream::connect((address, 80)).await.is_err() {
            if let Some(status) = running.exited() {
                panic!("the ingress node exited: {status}");
            }
            assert!(
                started.elapsed() < PATIENCE,
                "the ingress node never listened"
            );
            tokio::time::sleep(PAUSE).await;
        }
        Self {
            _directory: directory,
            state: state_path,
            address,
            running,
        }
    }

    fn change(&self, state: &str) {
        write(&self.state, &held(self.address, state));
    }

    async fn stop(self) {
        assert!(self.running.stop().await.success());
    }
}

fn write(path: &Path, text: &str) {
    let fresh = path.with_extension("new");
    std::fs::write(&fresh, text).unwrap();
    std::fs::rename(fresh, path).unwrap();
}

fn held(address: Ipv4Addr, rest: &str) -> String {
    format!(
        r#"
        [[ranges]]
        name = "web"
        use = "hosts"
        blocks = ["{address}/32"]
        held = [{{ address = "{address}", by = "ingress-0" }}]

        [[machines]]
        id = "running"
        address = "{address}"
        on = "worker-0"
        phase = "running"

        [[machines]]
        id = "stopped"
        address = "{address}"
        on = "worker-0"
        phase = "stopped"

        {rest}
        "#
    )
}

#[derive(Clone, Copy)]
enum Mode {
    Http,
    Tls,
    Pass,
}

fn host(id: &str, hostname: &str, mode: Mode, machine: &str, port: u16, more: &str) -> String {
    let (mode, certificate) = match mode {
        Mode::Http => ("http", "certificate = \"c1\""),
        Mode::Tls => ("tls", "certificate = \"c1\""),
        Mode::Pass => ("pass", ""),
    };
    format!(
        r#"
        [[hosts]]
        id = "{id}"
        hostname = "{hostname}"
        mode = "{mode}"
        {certificate}
        to = {{ machine = "{machine}", port = {port} }}
        {more}
        "#
    )
}

fn certificate_entry(made: &Made) -> String {
    format!(
        r#"
        [[certificates]]
        id = "c1"
        hostnames = ["*.example.test", "a.example.test"]
        chain = '''
{}'''
        key = '''
{}'''
        "#,
        made.chain, made.key
    )
}

async fn echo_http(at: Ipv4Addr, label: &'static str) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                    let mut body = format!("{label}\n{}\n", request.uri());
                    for (name, value) in request.headers() {
                        writeln!(body, "{name}: {}", value.to_str().unwrap()).unwrap();
                    }
                    async move { Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(body)))) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    port
}

async fn echo_upgraded(at: Ipv4Addr) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(|mut request: Request<Incoming>| async move {
                        let upgrade = hyper::upgrade::on(&mut request);
                        tokio::spawn(async move {
                            let Ok(upgraded) = upgrade.await else {
                                return;
                            };
                            let upgraded = TokioIo::new(upgraded);
                            let (mut read, mut write) = tokio::io::split(upgraded);
                            let _ = tokio::io::copy(&mut read, &mut write).await;
                        });
                        let response = Response::builder()
                            .status(StatusCode::SWITCHING_PROTOCOLS)
                            .header("connection", "upgrade")
                            .header("upgrade", "echo")
                            .body(Empty::<Bytes>::new())
                            .unwrap();
                        Ok::<_, hyper::Error>(response)
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades()
                    .await;
            });
        }
    });
    port
}

async fn echo_raw(at: Ipv4Addr) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut read, mut write) = stream.into_split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    port
}

async fn echo_tls(at: Ipv4Addr, made: &Made) -> u16 {
    let listener = TcpListener::bind((at, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![made.der.clone()],
            PrivateKeyDer::from_pem_slice(made.key.as_bytes()).unwrap(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(stream).await else {
                    return;
                };
                let (mut read, mut write) = tokio::io::split(tls);
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    port
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

#[derive(Debug)]
struct Anything;

impl ServerCertVerifier for Anything {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

async fn tls(at: Ipv4Addr, name: &str, alpn: &[&[u8]]) -> std::io::Result<TlsStream<TcpStream>> {
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anything))
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    let stream = TcpStream::connect((at, 443)).await?;
    TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from(name.to_owned()).unwrap(), stream)
        .await
}

fn shown(stream: &TlsStream<TcpStream>) -> CertificateDer<'static> {
    stream.get_ref().1.peer_certificates().unwrap()[0].clone()
}

async fn http(stream: TlsStream<TcpStream>) -> SendRequest<Empty<Bytes>> {
    let (send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    send
}

async fn get(send: &mut SendRequest<Empty<Bytes>>, host: &str, path: &str) -> (StatusCode, String) {
    let request = Request::get(path)
        .header("host", host)
        .header("x-forwarded-for", "192.0.2.7")
        .header("virtax-browser", "198.51.100.66")
        .header("virtax-browser-vouch", "a caller's own")
        .body(Empty::new())
        .unwrap();
    send.ready().await.unwrap();
    let response = send.send_request(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn plain(at: Ipv4Addr, host: &str, path: &str) -> Response<String> {
    let stream = TcpStream::connect((at, 80)).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let request = Request::get(path)
        .header("host", host)
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    Response::from_parts(parts, String::from_utf8(body.to_vec()).unwrap())
}

async fn refused(stream: std::io::Result<TlsStream<TcpStream>>) {
    match stream {
        Err(_) => {}
        Ok(mut stream) => {
            let mut byte = [0u8; 1];
            assert!(matches!(stream.read(&mut byte).await, Ok(0) | Err(_)));
        }
    }
}

#[tokio::test]
async fn http_hosts_get_requests_with_the_callers_address_exact_names_first() {
    let at = address(11);
    let made = certificate(&["*.example.test", "a.example.test"]);
    let exact = echo_http(at, "exact").await;
    let wildcard = echo_http(at, "wildcard").await;
    let state = [
        host("w", "*.example.test", Mode::Http, "running", wildcard, ""),
        host("a", "a.example.test", Mode::Http, "running", exact, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let stream = tls(at, "a.example.test", &[b"http/1.1"]).await.unwrap();
    assert_eq!(shown(&stream), made.der);
    let caller = stream.get_ref().0.local_addr().unwrap().ip();
    let mut send = http(stream).await;
    let (status, body) = get(&mut send, "a.example.test", "/x?y=1").await;
    assert_eq!(status, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines[0], "exact");
    assert_eq!(lines[1], "/x?y=1");
    assert!(lines.contains(&"host: a.example.test"), "{body}");
    assert!(
        lines.contains(&"x-forwarded-host: a.example.test"),
        "{body}"
    );
    assert!(lines.contains(&"x-forwarded-proto: https"), "{body}");
    let forwarded = format!("x-forwarded-for: 192.0.2.7, {caller}");
    assert!(lines.contains(&forwarded.as_str()), "{body}");

    let mut send = http(tls(at, "b.example.test", &[]).await.unwrap()).await;
    let (_, body) = get(&mut send, "b.example.test", "/").await;
    assert!(body.starts_with("wildcard\n"), "{body}");

    refused(tls(at, "a.b.example.test", &[]).await).await;
    refused(tls(at, "other.test", &[]).await).await;
    ingress.stop().await;
}

#[tokio::test]
async fn an_http_host_speaks_http2_to_a_caller_that_asks() {
    let at = address(12);
    let made = certificate(&["a.example.test"]);
    let port = echo_http(at, "machine").await;
    let state = [
        host("a", "a.example.test", Mode::Http, "running", port, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let stream = tls(at, "a.example.test", &[b"h2"]).await.unwrap();
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (mut send, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    // A caller of HTTP/2 may send each cookie in a field of its own: the
    // machine, asked over HTTP/1.1, gets them in one, in the order they came.
    let request = Request::get("https://a.example.test/two")
        .header("cookie", "csrftoken=abc")
        .header("cookie", "sessionid=xyz")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("host: a.example.test\n"), "{body}");
    assert!(
        body.contains("x-forwarded-host: a.example.test\n"),
        "{body}"
    );
    let cookies: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("cookie:"))
        .collect();
    assert_eq!(cookies, ["cookie: csrftoken=abc; sessionid=xyz"], "{body}");

    // Over HTTP/1.1 a request's cookie field goes on as it came.
    let mut send = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    let request = Request::get("/one")
        .header("host", "a.example.test")
        .header("cookie", "a=1; b=2")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    let cookies: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("cookie:"))
        .collect();
    assert_eq!(cookies, ["cookie: a=1; b=2"], "{body}");
    ingress.stop().await;
}

#[tokio::test]
async fn an_http_host_passes_an_upgraded_connection_both_ways() {
    let at = address(19);
    let made = certificate(&["a.example.test"]);
    let port = echo_upgraded(at).await;
    let state = [
        host("a", "a.example.test", Mode::Http, "running", port, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let stream = tls(at, "a.example.test", &[]).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection.with_upgrades());
    let request = Request::get("/socket")
        .header("host", "a.example.test")
        .header("connection", "upgrade")
        .header("upgrade", "echo")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut upgraded = TokioIo::new(hyper::upgrade::on(response).await.unwrap());
    upgraded.write_all(b"both ways").await.unwrap();
    let mut back = [0u8; 9];
    upgraded.read_exact(&mut back).await.unwrap();
    assert_eq!(&back, b"both ways");
    ingress.stop().await;
}

#[tokio::test]
async fn an_http_host_answers_502_when_its_machine_is_stopped_or_silent() {
    let at = address(13);
    let made = certificate(&["*.example.test"]);
    let silent = TcpListener::bind((at, 0)).await.unwrap();
    let silent_port = silent.local_addr().unwrap().port();
    drop(silent);
    let state = [
        host("s", "stopped.example.test", Mode::Http, "stopped", 8080, ""),
        host(
            "q",
            "silent.example.test",
            Mode::Http,
            "running",
            silent_port,
            "",
        ),
        host("g", "gone.example.test", Mode::Http, "nowhere", 8080, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    for (name, words) in [
        ("stopped.example.test", "the machine is not running\n"),
        ("silent.example.test", "the machine does not answer\n"),
        ("gone.example.test", "the machine cannot be reached\n"),
    ] {
        let mut send = http(tls(at, name, &[]).await.unwrap()).await;
        let (status, body) = get(&mut send, name, "/").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{name}");
        assert_eq!(body, words);
    }
    ingress.stop().await;
}

#[tokio::test]
async fn a_tls_host_passes_the_plain_bytes_after_a_proxy_header() {
    let at = address(14);
    let made = certificate(&["*.example.test"]);
    let port = echo_raw(at).await;
    let state = [
        host(
            "t",
            "t.example.test",
            Mode::Tls,
            "running",
            port,
            "proxy-protocol = true",
        ),
        host("u", "u.example.test", Mode::Tls, "running", port, ""),
        host("s", "s.example.test", Mode::Tls, "stopped", port, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let mut stream = tls(at, "t.example.test", &[]).await.unwrap();
    assert_eq!(shown(&stream), made.der);
    let caller = stream.get_ref().0.local_addr().unwrap();
    stream.write_all(b"ping").await.unwrap();
    let mut header = [0u8; 16 + 12];
    stream.read_exact(&mut header).await.unwrap();
    let mut expected = b"\r\n\r\n\0\r\nQUIT\n\x21\x11\x00\x0c".to_vec();
    let IpAddr::V4(caller_ip) = caller.ip() else {
        panic!("a v4 caller")
    };
    expected.extend_from_slice(&caller_ip.octets());
    expected.extend_from_slice(&at.octets());
    expected.extend_from_slice(&caller.port().to_be_bytes());
    expected.extend_from_slice(&443u16.to_be_bytes());
    assert_eq!(header.to_vec(), expected);
    let mut ping = [0u8; 4];
    stream.read_exact(&mut ping).await.unwrap();
    assert_eq!(&ping, b"ping");

    let mut stream = tls(at, "u.example.test", &[]).await.unwrap();
    stream.write_all(b"pong").await.unwrap();
    let mut pong = [0u8; 4];
    stream.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"pong");

    refused(tls(at, "s.example.test", &[]).await).await;
    ingress.stop().await;
}

#[tokio::test]
async fn a_pass_host_gets_the_whole_connection_and_shows_its_own_certificate() {
    let at = address(15);
    let ingress_certificate = certificate(&["*.example.test"]);
    let own = certificate(&["p.example.test"]);
    let port = echo_tls(at, &own).await;
    let state = [
        host("p", "p.example.test", Mode::Pass, "running", port, ""),
        host(
            "f",
            "f.example.test",
            Mode::Pass,
            "running",
            port,
            "from = [\"192.0.2.0/24\"]",
        ),
        certificate_entry(&ingress_certificate),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let mut stream = tls(at, "p.example.test", &[]).await.unwrap();
    assert_eq!(shown(&stream), own.der);
    stream.write_all(b"through").await.unwrap();
    let mut through = [0u8; 7];
    stream.read_exact(&mut through).await.unwrap();
    assert_eq!(&through, b"through");

    refused(tls(at, "f.example.test", &[]).await).await;
    ingress.stop().await;
}

#[tokio::test]
async fn port_80_answers_proofs_redirects_http_hosts_and_refuses_the_rest() {
    let at = address(16);
    let made = certificate(&["*.example.test"]);
    let state = [
        host("a", "a.example.test", Mode::Http, "running", 8080, ""),
        host("t", "t.example.test", Mode::Tls, "running", 8080, ""),
        certificate_entry(&made),
        "[[challenges]]\ntoken = \"tok3n\"\nanswer = \"tok3n.thumbprint\"\n".to_owned(),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;

    let proof = plain(at, "anything.test", "/.well-known/acme-challenge/tok3n").await;
    assert_eq!(proof.status(), StatusCode::OK);
    assert_eq!(proof.body(), "tok3n.thumbprint");
    let unknown = plain(at, "a.example.test", "/.well-known/acme-challenge/other").await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

    let redirect = plain(at, "a.example.test", "/some/path?q=1").await;
    assert_eq!(redirect.status(), StatusCode::PERMANENT_REDIRECT);
    assert_eq!(
        redirect.headers()["location"],
        "https://a.example.test/some/path?q=1"
    );
    assert_eq!(
        plain(at, "t.example.test", "/").await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        plain(at, "nobody.test", "/").await.status(),
        StatusCode::NOT_FOUND
    );
    ingress.stop().await;
}

#[tokio::test]
async fn a_new_certificate_is_shown_to_new_connections_while_old_ones_stay_up() {
    let at = address(17);
    let first = certificate(&["a.example.test"]);
    let second = certificate(&["a.example.test"]);
    let port = echo_http(at, "machine").await;
    let hosts = host("a", "a.example.test", Mode::Http, "running", port, "");
    let ingress = Ingress::start(at, &[hosts.clone(), certificate_entry(&first)].concat()).await;

    let old = tls(at, "a.example.test", &[]).await.unwrap();
    assert_eq!(shown(&old), first.der);
    let mut old = http(old).await;
    assert_eq!(get(&mut old, "a.example.test", "/").await.0, StatusCode::OK);

    ingress.change(&[hosts, certificate_entry(&second)].concat());
    let started = Instant::now();
    loop {
        let fresh = tls(at, "a.example.test", &[]).await.unwrap();
        if shown(&fresh) == second.der {
            break;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "the new certificate was never shown"
        );
        tokio::time::sleep(PAUSE).await;
    }
    assert_eq!(get(&mut old, "a.example.test", "/").await.0, StatusCode::OK);
    ingress.stop().await;
}

#[tokio::test]
async fn an_address_no_longer_held_stops_taking_connections() {
    let at = address(18);
    let ingress = Ingress::start(at, "").await;
    let gone = std::fs::read_to_string(&ingress.state).unwrap().replace(
        &format!("held = [{{ address = \"{at}\", by = \"ingress-0\" }}]"),
        "held = []",
    );
    write(&ingress.state, &gone);
    let started = Instant::now();
    while TcpStream::connect(SocketAddr::new(at.into(), 80))
        .await
        .is_ok()
    {
        assert!(started.elapsed() < PATIENCE, "the address was never let go");
        tokio::time::sleep(PAUSE).await;
    }
    ingress.stop().await;
}

fn own_names(names: &[&str], made: &Made, more: &str) -> String {
    let hostnames = names
        .iter()
        .map(|name| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"
        [[certificates]]
        id = "own"
        hostnames = [{hostnames}]
        chain = '''
{}'''
        key = '''
{}'''

        {more}
        "#,
        made.chain, made.key
    )
}

fn own_name(program: &str, hostname: &str, more: &str) -> String {
    format!(
        r#"
        [[own-names]]
        program = "{program}"
        hostname = "{hostname}"
        certificate = "own"
        {more}
        "#
    )
}

async fn control_api(at: Ipv4Addr) {
    let listener = TcpListener::bind((at, 7400)).await.unwrap();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut read, mut write) = stream.into_split();
                write.write_all(b"control api\n").await.unwrap();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
}

async fn console(at: Ipv4Addr) {
    let listener = TcpListener::bind((at, 7480)).await.unwrap();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(|mut request: Request<Incoming>| async move {
                        if request.headers().contains_key("upgrade") {
                            let upgrade = hyper::upgrade::on(&mut request);
                            tokio::spawn(async move {
                                let Ok(upgraded) = upgrade.await else {
                                    return;
                                };
                                let upgraded = TokioIo::new(upgraded);
                                let (mut read, mut write) = tokio::io::split(upgraded);
                                let _ = tokio::io::copy(&mut read, &mut write).await;
                            });
                            let response = Response::builder()
                                .status(StatusCode::SWITCHING_PROTOCOLS)
                                .header("connection", "upgrade")
                                .header("upgrade", "websocket")
                                .body(Full::new(Bytes::new()))
                                .unwrap();
                            return Ok::<_, hyper::Error>(response);
                        }
                        let mut body = format!("console\n{}\n", request.uri());
                        for (name, value) in request.headers() {
                            writeln!(body, "{name}: {}", value.to_str().unwrap()).unwrap();
                        }
                        Ok(Response::new(Full::new(Bytes::from(body))))
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades()
                    .await;
            });
        }
    });
}

#[tokio::test]
async fn the_clusters_own_names_reach_a_control_nodes_api_and_its_console() {
    let at = address(21);
    let control = address(22);
    let made = certificate(&["api.example.test", "console.example.test", "*.example.test"]);
    control_api(control).await;
    console(control).await;
    let shadow = echo_http(at, "a caller's host").await;
    let state = own_names(
        &["api.example.test", "console.example.test", "*.example.test"],
        &made,
        &[
            own_name("api", "api.example.test", ""),
            own_name("console", "console.example.test", ""),
            format!(
                r#"
                [[hosts]]
                id = "shadow"
                hostname = "*.example.test"
                mode = "http"
                certificate = "own"
                to = {{ machine = "running", port = {shadow} }}

                [[hosts]]
                id = "exact"
                hostname = "console.example.test"
                mode = "http"
                certificate = "own"
                to = {{ machine = "running", port = {shadow} }}
                "#
            ),
        ]
        .concat(),
    );
    let ingress = Ingress::with_control(at, control, &state).await;

    let mut api = tls(at, "api.example.test", &[b"h2"]).await.unwrap();
    assert_eq!(shown(&api), made.der);
    assert_eq!(api.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let mut greeting = [0u8; 12];
    api.read_exact(&mut greeting).await.unwrap();
    assert_eq!(&greeting, b"control api\n");
    api.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await
        .unwrap();
    let mut back = [0u8; 24];
    api.read_exact(&mut back).await.unwrap();
    assert_eq!(&back, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

    let stream = tls(at, "console.example.test", &[b"http/1.1"])
        .await
        .unwrap();
    let caller = stream.get_ref().0.local_addr().unwrap().ip();
    let mut send = http(stream).await;
    let (status, body) = get(&mut send, "console.example.test", "/machines").await;
    assert_eq!(status, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines[0], "console", "{body}");
    assert_eq!(lines[1], "/machines");
    assert!(
        lines.contains(&"x-forwarded-host: console.example.test"),
        "{body}"
    );
    assert!(lines.contains(&"x-forwarded-proto: https"), "{body}");
    let forwarded = format!("x-forwarded-for: 192.0.2.7, {caller}");
    assert!(lines.contains(&forwarded.as_str()), "{body}");
    // The console is told the browser by this node alone, with what it says
    // of it; what the caller sent of its own is not passed on.
    let named = format!("virtax-browser: {caller}");
    assert!(lines.contains(&named.as_str()), "{body}");
    assert!(
        !body.contains("198.51.100.66") && !body.contains("a caller's own"),
        "{body}"
    );
    let said = lines
        .iter()
        .find_map(|line| line.strip_prefix("virtax-browser-vouch: "))
        .expect("the browser vouched for");
    let said = {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(said)
            .unwrap()
    };
    let key: virtax_cluster::configuration::NodeKey = toml::Value::String("node key".to_owned())
        .try_into()
        .unwrap();
    assert!(virtax_cluster::proof::Vouch::new(&key).holds(
        &virtax_cluster::proof::Vouched::Browser(caller),
        &said,
        std::time::SystemTime::now()
    ));

    let stream = tls(at, "console.example.test", &[]).await.unwrap();
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection.with_upgrades());
    let request = Request::get("/live")
        .header("host", "console.example.test")
        .header("connection", "upgrade")
        .header("upgrade", "websocket")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut live = TokioIo::new(hyper::upgrade::on(response).await.unwrap());
    live.write_all(b"both ways").await.unwrap();
    let mut back = [0u8; 9];
    live.read_exact(&mut back).await.unwrap();
    assert_eq!(&back, b"both ways");

    let mut send = http(tls(at, "other.example.test", &[]).await.unwrap()).await;
    let (_, body) = get(&mut send, "other.example.test", "/").await;
    assert!(body.starts_with("a caller's host\n"), "{body}");

    for name in ["api.example.test", "console.example.test"] {
        let redirect = plain(at, name, "/p?q=1").await;
        assert_eq!(redirect.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(
            redirect.headers()["location"],
            format!("https://{name}/p?q=1").as_str()
        );
    }
    ingress.stop().await;
}

#[tokio::test]
async fn an_own_name_lets_in_only_whom_it_names_and_says_when_no_console_can_be_reached() {
    let at = address(23);
    let control = address(24);
    let made = certificate(&["api.example.test", "console.example.test"]);
    let state = own_names(
        &["api.example.test", "console.example.test"],
        &made,
        &[
            own_name("api", "api.example.test", "from = [\"192.0.2.0/24\"]"),
            own_name("console", "console.example.test", ""),
        ]
        .concat(),
    );
    let ingress = Ingress::with_control(at, control, &state).await;

    refused(tls(at, "api.example.test", &[b"h2"]).await).await;

    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    let (status, body) = get(&mut send, "console.example.test", "/").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, "the console cannot be reached\n");
    ingress.stop().await;
}

#[tokio::test]
async fn a_control_node_that_does_not_answer_is_passed_over_for_the_next() {
    let at = address(25);
    let silent = address(26);
    let alive = address(27);
    let made = certificate(&["api.example.test", "console.example.test"]);
    control_api(alive).await;
    console(alive).await;
    let state = own_names(
        &["api.example.test", "console.example.test"],
        &made,
        &[
            own_name("api", "api.example.test", ""),
            own_name("console", "console.example.test", ""),
        ]
        .concat(),
    );
    let ingress = Ingress::with_controls(at, &[silent, alive], &state).await;

    let mut api = tls(at, "api.example.test", &[b"h2"]).await.unwrap();
    let mut greeting = [0u8; 12];
    api.read_exact(&mut greeting).await.unwrap();
    assert_eq!(&greeting, b"control api\n");

    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    for path in ["/one", "/two"] {
        let (status, body) = get(&mut send, "console.example.test", path).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.starts_with(&format!("console\n{path}\n")), "{body}");
    }
    ingress.stop().await;
}

#[tokio::test]
async fn the_handshake_ends_at_once_and_a_control_node_that_starts_late_is_waited_for() {
    let at = address(28);
    let late = address(29);
    let made = certificate(&["api.example.test", "console.example.test"]);
    let state = own_names(
        &["api.example.test", "console.example.test"],
        &made,
        &[
            own_name("api", "api.example.test", ""),
            own_name("console", "console.example.test", ""),
        ]
        .concat(),
    );
    let ingress = Ingress::with_control(at, late, &state).await;
    let asked = Instant::now();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        control_api(late).await;
        console(late).await;
    });

    let mut api = tls(at, "api.example.test", &[b"h2"]).await.unwrap();
    assert!(asked.elapsed() < Duration::from_secs(2));
    assert_eq!(shown(&api), made.der);
    let console_stream = tls(at, "console.example.test", &[]).await.unwrap();
    assert!(asked.elapsed() < Duration::from_secs(2));

    let mut greeting = [0u8; 12];
    api.read_exact(&mut greeting).await.unwrap();
    assert_eq!(&greeting, b"control api\n");
    assert!(asked.elapsed() >= Duration::from_secs(5));

    let mut send = http(console_stream).await;
    let (status, body) = get(&mut send, "console.example.test", "/late").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.starts_with("console\n/late\n"), "{body}");
    ingress.stop().await;
}

#[path = "hosts/names.rs"]
mod names;

#[path = "hosts/bench.rs"]
mod bench;

/// The console is asked for by its own name only, checked as a machine's
/// host is: another name is answered 421, one that is not a name 400, and
/// the console is sent the name as checked, its port kept in Host and
/// X-Forwarded-Host alike, as its same-origin check compares Origin with them.
#[tokio::test]
async fn the_console_is_asked_for_by_its_own_name_only() {
    let at = address(93);
    let control = address(94);
    console(control).await;
    let made = certificate(&["console.example.test", "other.example.test"]);
    let state = own_names(
        &["console.example.test"],
        &made,
        &own_name("console", "console.example.test", ""),
    );
    let ingress = Ingress::with_control(at, control, &state).await;
    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    let (status, _) = get(&mut send, "other.example.test", "/").await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    let (status, _) = get(&mut send, "user@console.example.test", "/").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let mut send = http(tls(at, "console.example.test", &[]).await.unwrap()).await;
    let (status, body) = get(&mut send, "console.example.test:8443", "/").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let lines: Vec<&str> = body.lines().collect();
    assert!(lines.contains(&"host: console.example.test:8443"), "{body}");
    assert!(
        lines.contains(&"x-forwarded-host: console.example.test:8443"),
        "{body}"
    );
    ingress.stop().await;
}

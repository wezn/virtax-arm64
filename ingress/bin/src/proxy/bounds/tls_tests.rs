//! The stall bound through TLS on a real socket: what the caller does not
//! take waits first in rustls's own buffer and then in the kernel's, and a
//! write is pending only once both are full.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use super::*;

const BETWEEN: Duration = Duration::from_secs(60);

/// A caller connected over TLS on a real socket of loopback: the node's end,
/// as the proxy holds it, and the caller's.
async fn connected() -> (
    tokio_rustls::server::TlsStream<TcpStream>,
    tokio_rustls::client::TlsStream<TcpStream>,
) {
    let made = rcgen::generate_simple_self_signed(vec!["app.example.test".to_owned()]).unwrap();
    let certificate = CertificateDer::from(made.cert.der().to_vec());
    let key = PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let node = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], key)
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificate).unwrap();
    let caller = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let at = listener.local_addr().unwrap();
    let accepting = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        tokio_rustls::TlsAcceptor::from(Arc::new(node))
            .accept(stream)
            .await
            .unwrap()
    });
    let caller = tokio_rustls::TlsConnector::from(Arc::new(caller))
        .connect(
            ServerName::try_from("app.example.test").unwrap(),
            TcpStream::connect(at).await.unwrap(),
        )
        .await
        .unwrap();
    (accepting.await.unwrap(), caller)
}

/// An answer larger than the caller takes, written for good under `under`,
/// counting what was taken.
fn answering(under: &UnderWay, node: tokio_rustls::server::TlsStream<TcpStream>) -> Arc<AtomicU64> {
    let written = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&written);
    let mut writing = under.writing(node);
    tokio::spawn(async move {
        let chunk = vec![7u8; 16 * 1024];
        while writing.write_all(&chunk).await.is_ok() {
            counted.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        }
    });
    written
}

/// Time moves only as the test moves it: a task that never rests keeps the
/// runtime from passing time on while a write waits on the kernel.
fn time_held() -> tokio::task::JoinHandle<()> {
    tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    })
}

/// Until `written` stops growing: what the kernel and rustls take is taken.
async fn settled(written: &AtomicU64) -> u64 {
    let mut seen = written.load(Ordering::Relaxed);
    let mut still = 0;
    let began = std::time::Instant::now();
    while still < 200 && began.elapsed() < std::time::Duration::from_secs(10) {
        tokio::task::yield_now().await;
        std::thread::sleep(std::time::Duration::from_micros(200));
        let now = written.load(Ordering::Relaxed);
        if now == seen {
            still += 1;
        } else {
            seen = now;
            still = 0;
        }
    }
    seen
}

/// A caller over TLS that takes nothing has its connection closed a minute
/// after the node's write began to wait, rustls's buffer and the socket's
/// full: not before.
#[tokio::test(start_paused = true)]
async fn a_caller_over_tls_that_takes_nothing_is_closed_after_the_minute() {
    let (node, _caller) = connected().await;
    let under = UnderWay::new();
    let _answering = under.begin();
    let written = answering(&under, node);
    let held = time_held();
    let stalled = settled(&written).await;
    assert!(
        stalled > 64 * 1024,
        "more than rustls holds was sent: {stalled}"
    );
    let idle = {
        let under = under.clone();
        tokio::spawn(async move { under.idle(BETWEEN).await })
    };
    tokio::time::advance(Duration::from_secs(59)).await;
    tokio::task::yield_now().await;
    assert!(!idle.is_finished(), "closed before the minute");
    tokio::time::advance(Duration::from_secs(2)).await;
    let began = std::time::Instant::now();
    while !idle.is_finished() && began.elapsed() < std::time::Duration::from_secs(2) {
        tokio::task::yield_now().await;
    }
    assert!(idle.is_finished(), "closed once the minute is gone by");
    held.abort();
}

/// A slow caller over TLS that takes, each 50 s, enough to let the node's
/// write go on (the kernel wakes a waiting write once a third or so of its
/// buffer is free) keeps its connection.
#[tokio::test(start_paused = true)]
async fn a_slow_caller_over_tls_keeps_its_connection() {
    let (node, mut caller) = connected().await;
    let under = UnderWay::new();
    let _answering = under.begin();
    let written = answering(&under, node);
    let held = time_held();
    settled(&written).await;
    let idle = {
        let under = under.clone();
        tokio::spawn(async move { under.idle(BETWEEN).await })
    };
    let mut taken = vec![0u8; 256 * 1024];
    for round in 0..6 {
        tokio::time::advance(Duration::from_secs(50)).await;
        let before = written.load(Ordering::Relaxed);
        let mut took = 0;
        while settled(&written).await == before && took < 64 * 1024 * 1024 {
            took += caller.read(&mut taken).await.unwrap();
        }
        println!("round {round}: the caller took {took} bytes before the write went on");
        assert!(
            written.load(Ordering::Relaxed) > before,
            "round {round}: the write went on"
        );
        assert!(!idle.is_finished(), "round {round}: closed");
    }
    held.abort();
}

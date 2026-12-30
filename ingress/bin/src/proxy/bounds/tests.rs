use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use super::*;

fn v4(last: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(192, 0, 2, last))
}

fn v6(text: &str) -> IpAddr {
    IpAddr::V6(text.parse::<Ipv6Addr>().unwrap())
}

/// One more connection than the node holds, or than one address may have,
/// is closed at once; one that ends gives its place back.
#[test]
fn one_more_than_the_node_or_one_address_may_hold_is_refused_at_once() {
    let bounds = Bounds::new(3, 2);
    let first = bounds.admit(v4(1)).unwrap();
    let _second = bounds.admit(v4(1)).unwrap();
    assert!(
        bounds.admit(v4(1)).is_none(),
        "one address holds two at most"
    );
    let _third = bounds.admit(v4(2)).unwrap();
    assert!(
        bounds.admit(v4(3)).is_none(),
        "the node holds three at most"
    );
    drop(first);
    assert!(bounds.admit(v4(3)).is_some(), "a place given back is taken");
}

/// An IPv6 caller is counted by its /64, and an IPv4 one in IPv6 form as
/// the IPv4 address it is.
#[test]
fn an_ipv6_caller_is_counted_by_its_64_and_a_mapped_one_as_ipv4() {
    let bounds = Bounds::new(100, 2);
    let _one = bounds.admit(v6("2001:db8:1:2::1")).unwrap();
    let _two = bounds.admit(v6("2001:db8:1:2:ffff::9")).unwrap();
    assert!(
        bounds.admit(v6("2001:db8:1:2::77")).is_none(),
        "the same /64"
    );
    assert!(bounds.admit(v6("2001:db8:1:3::1")).is_some(), "another /64");
    let _mapped = bounds.admit(v6("::ffff:192.0.2.9")).unwrap();
    let _again = bounds.admit(v4(9)).unwrap();
    assert!(bounds.admit(v4(9)).is_none(), "the same IPv4 address");
}

#[test]
fn the_node_holds_a_quarter_of_its_hosts_memory_at_32_kib_a_connection_and_never_under_1024() {
    assert_eq!(most_at_once(512 << 20), 4096);
    assert_eq!(most_at_once(64 << 20), 1024);
    assert_eq!(most_at_once(16 << 30), 131_072);
}

/// A connection is idle only while no request is under way, and only for
/// as long as it has been so.
#[tokio::test(start_paused = true)]
async fn a_connection_is_idle_only_after_the_while_with_no_request_under_way() {
    let under = UnderWay::new();
    let started = tokio::time::Instant::now();
    let answering = under.begin();
    let watching = tokio::spawn({
        let under = under.clone();
        async move { under.idle(Duration::from_secs(60)).await }
    });
    tokio::time::sleep(Duration::from_secs(200)).await;
    assert!(
        !watching.is_finished(),
        "a response under way is never idle"
    );
    drop(answering);
    tokio::time::sleep(Duration::from_secs(30)).await;
    drop(under.begin());
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(
        !watching.is_finished(),
        "a request meanwhile starts the while again"
    );
    watching.await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(290));
}

/// A write to a caller that has not read for less than the while waits, and
/// the connection is not idle while it does; once the caller has taken it,
/// the while is counted from then (#2848).
#[tokio::test(start_paused = true)]
async fn a_connection_is_not_idle_while_a_write_to_its_caller_waits_less_than_the_while() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let between = Duration::from_secs(60);
    let under = UnderWay::new();
    let (ours, mut caller) = tokio::io::duplex(1024);
    let mut writing = under.writing(ours);
    let tail = vec![7u8; 4096];
    let written = tokio::spawn(async move {
        writing.write_all(&tail).await.unwrap();
        writing.flush().await.unwrap();
        writing
    });
    tokio::task::yield_now().await;
    let idle = {
        let under = under.clone();
        tokio::spawn(async move { under.idle(between).await })
    };
    tokio::time::sleep(Duration::from_secs(50)).await;
    assert!(
        !idle.is_finished(),
        "closed while the end waits for its caller"
    );
    let mut taken = vec![0u8; 4096];
    caller.read_exact(&mut taken).await.unwrap();
    let _writing = written.await.unwrap();
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(
        !idle.is_finished(),
        "the while is counted from the last write"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        idle.is_finished(),
        "idle once nothing waits and nothing is asked"
    );
}

/// Writes to `writing` for good, as an answer larger than the caller takes.
fn answer_for_good(mut writing: Writing<tokio::io::DuplexStream>) -> tokio::task::JoinHandle<()> {
    use tokio::io::AsyncWriteExt as _;
    tokio::spawn(async move {
        let chunk = vec![7u8; 4096];
        while writing.write_all(&chunk).await.is_ok() {}
    })
}

/// A caller that takes nothing of what is sent it for the while has its
/// connection closed, though its answer is still under way.
#[tokio::test(start_paused = true)]
async fn a_caller_that_takes_nothing_for_the_while_has_its_connection_closed() {
    let between = Duration::from_secs(60);
    let under = UnderWay::new();
    let _answering = under.begin();
    let (ours, _caller) = tokio::io::duplex(1024);
    let _written = answer_for_good(under.writing(ours));
    tokio::task::yield_now().await;
    let started = tokio::time::Instant::now();
    let idle = {
        let under = under.clone();
        tokio::spawn(async move { under.idle(between).await })
    };
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(!idle.is_finished(), "closed before the while");
    tokio::time::timeout(Duration::from_secs(10), idle)
        .await
        .expect("closed once the while is gone by")
        .unwrap();
    assert!(
        started.elapsed() <= Duration::from_secs(61),
        "closed after {:?}",
        started.elapsed()
    );
}

/// A slow caller that takes something each while keeps its connection.
#[tokio::test(start_paused = true)]
async fn a_caller_that_takes_a_little_each_while_keeps_its_connection() {
    use tokio::io::AsyncReadExt as _;
    let between = Duration::from_secs(60);
    let under = UnderWay::new();
    let _answering = under.begin();
    let (ours, mut caller) = tokio::io::duplex(1024);
    let _written = answer_for_good(under.writing(ours));
    tokio::task::yield_now().await;
    let idle = {
        let under = under.clone();
        tokio::spawn(async move { under.idle(between).await })
    };
    let mut taken = vec![0u8; 1024];
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_secs(50)).await;
        caller.read_exact(&mut taken).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert!(
        !idle.is_finished(),
        "a caller that takes 1 KiB each 50 s is let go"
    );
}

/// A caller's socket that takes nothing at all.
struct Deaf(tokio::io::DuplexStream);

impl tokio::io::AsyncRead for Deaf {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Pending
    }
}

impl tokio::io::AsyncWrite for Deaf {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// An HTTP/2 connection whose caller's socket takes nothing for the while is
/// closed too: the connection's own write waits, though its answer is under
/// way.
#[tokio::test(start_paused = true)]
async fn an_http2_connection_whose_socket_takes_nothing_for_the_while_is_closed() {
    use http_body_util::BodyExt as _;
    let between = Duration::from_secs(60);
    let under = UnderWay::new();
    let (ours, theirs) = tokio::io::duplex(4096);
    let _answering = under.begin();
    let service =
        hyper::service::service_fn(move |_: hyper::Request<hyper::body::Incoming>| async move {
            let body = http_body_util::Full::new(bytes::Bytes::from(vec![7u8; 1 << 20]))
                .map_err(|never| match never {})
                .boxed();
            Ok::<_, std::convert::Infallible>(hyper::Response::new(body))
        });
    let server = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let serving = tokio::spawn({
        let under = under.clone();
        async move {
            let connection = server.serve_connection_with_upgrades(
                hyper_util::rt::TokioIo::new(under.writing(ours)),
                service,
            );
            tokio::select! {
                () = under.idle(between) => true,
                _ = connection => false,
            }
        }
    });
    let (mut asking, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(Deaf(theirs)),
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    let request = hyper::Request::builder()
        .uri("https://echo.test/")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let _asked = tokio::spawn(async move { asking.send_request(request).await });
    let started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(!serving.is_finished(), "closed before the while");
    let closed = tokio::time::timeout(Duration::from_secs(10), serving)
        .await
        .expect("closed once the while is gone by");
    assert!(closed.unwrap(), "closed as idle, not ended otherwise");
    assert!(
        started.elapsed() <= Duration::from_secs(61),
        "closed after {:?}",
        started.elapsed()
    );
}

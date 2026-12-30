//! Measures, run by hand: `cargo test --release -p virtax-ingress --test hosts
//! bench -- --ignored --nocapture`. BENCH_HOSTS sets how many hosts the
//! node holds; the one asked for is written last.

use super::*;

fn hosts(count: usize, port: u16) -> String {
    let mut state = Vec::with_capacity(count + 1);
    for i in 0..count.saturating_sub(1) {
        state.push(host(
            &format!("h{i}"),
            &format!("h{i}.example.test"),
            Mode::Http,
            "running",
            port,
            "",
        ));
    }
    state.push(host("a", "a.example.test", Mode::Http, "running", port, ""));
    state.concat()
}

fn count() -> usize {
    std::env::var("BENCH_HOSTS")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(201)
}

async fn asked(send: &mut SendRequest<Empty<Bytes>>) -> Result<(), String> {
    let request = Request::get("/")
        .header("host", "a.example.test")
        .body(Empty::new())
        .map_err(|error| error.to_string())?;
    send.ready()
        .await
        .map_err(|error| format!("not ready: {error:?}"))?;
    let response = send
        .send_request(request)
        .await
        .map_err(|error| format!("{error:?}"))?;
    response
        .into_body()
        .collect()
        .await
        .map_err(|error| format!("{error:?}"))?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure, run by hand"]
async fn bench_small_http_requests() {
    let at = address(90);
    let made = certificate(&["*.example.test"]);
    let port = echo_http(at, "m").await;
    let ingress = Ingress::start(
        at,
        &[hosts(count(), port), certificate_entry(&made)].concat(),
    )
    .await;
    let mut send = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
    for _ in 0..500 {
        asked(&mut send).await.expect("a warming request");
    }
    let mut took = Vec::with_capacity(5000);
    for at_request in 0..5000 {
        let started = Instant::now();
        if let Err(error) = asked(&mut send).await {
            panic!("one connection, request {at_request}: {error}");
        }
        took.push(started.elapsed());
    }
    took.sort();
    let median = took[took.len() / 2];
    let done = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let until = Instant::now() + Duration::from_secs(5);
    let mut all = Vec::new();
    for connection in 0..16 {
        let done = Arc::clone(&done);
        let mut send = http(tls(at, "a.example.test", &[]).await.unwrap()).await;
        all.push(tokio::spawn(async move {
            let mut asked_here = 0u64;
            while Instant::now() < until {
                if let Err(error) = asked(&mut send).await {
                    return Err(format!(
                        "connection {connection}, request {asked_here}: {error}"
                    ));
                }
                asked_here += 1;
                done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        }));
    }
    for one in all {
        one.await.unwrap().unwrap();
    }
    let rps = done.load(std::sync::atomic::Ordering::Relaxed) as f64 / 5.0;
    let mut handshakes = Vec::with_capacity(200);
    let mut firsts = Vec::with_capacity(200);
    for _ in 0..200 {
        let started = Instant::now();
        let stream = tls(at, "a.example.test", &[]).await.unwrap();
        let shaken = started.elapsed();
        let mut send = http(stream).await;
        let asking = Instant::now();
        asked(&mut send).await.expect("a first request");
        handshakes.push(shaken);
        firsts.push(asking.elapsed());
    }
    handshakes.sort();
    firsts.sort();
    println!(
        "BENCH http hosts={} median={median:?} rps16={rps:.0} new_connection_handshake={:?} its_first_request={:?}",
        count(),
        handshakes[100],
        firsts[100]
    );
    ingress.stop().await;
}

fn median(mut took: Vec<Duration>) -> Duration {
    took.sort();
    took[took.len() / 2]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure, run by hand"]
async fn bench_tls_handshakes() {
    let at = address(91);
    let made = certificate(&["*.example.test"]);
    let port = echo_raw(at).await;
    let ingress = Ingress::start(
        at,
        &[
            host("t", "t.example.test", Mode::Tls, "running", port, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    let mut took = Vec::with_capacity(500);
    for _ in 0..550 {
        let started = Instant::now();
        let stream = tls(at, "t.example.test", &[]).await.unwrap();
        took.push(started.elapsed());
        drop(stream);
    }
    let one = median(took.split_off(50));
    let done = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let until = Instant::now() + Duration::from_secs(5);
    let mut all = Vec::new();
    for _ in 0..16 {
        let done = Arc::clone(&done);
        all.push(tokio::spawn(async move {
            while Instant::now() < until {
                let stream = tls(at, "t.example.test", &[]).await.unwrap();
                drop(stream);
                done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }));
    }
    for one in all {
        one.await.unwrap();
    }
    let per_second = done.load(std::sync::atomic::Ordering::Relaxed) as f64 / 5.0;
    println!("BENCH handshakes median={one:?} per_second16={per_second:.0}");
    ingress.stop().await;
}

/// Bytes both ways through one connection: what is written comes back, and
/// the time is from the first byte written to the last read back.
async fn through<S>(stream: S, bytes: usize) -> f64
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
{
    let (mut read, mut write) = tokio::io::split(stream);
    let started = Instant::now();
    let writing = tokio::spawn(async move {
        let chunk = vec![7u8; 256 * 1024];
        let mut left = bytes;
        while left > 0 {
            let now = left.min(chunk.len());
            write.write_all(&chunk[..now]).await.unwrap();
            left -= now;
        }
        write
    });
    let mut buffer = vec![0u8; 256 * 1024];
    let mut back = 0;
    while back < bytes {
        let read_now = read.read(&mut buffer).await.unwrap();
        assert!(read_now > 0, "the connection ended after {back} bytes");
        back += read_now;
    }
    drop(writing.await.unwrap());
    bytes as f64 / started.elapsed().as_secs_f64() / f64::from(1 << 20)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure, run by hand"]
async fn bench_tls_and_pass_throughput() {
    let at = address(92);
    let made = certificate(&["*.example.test"]);
    let own = certificate(&["p.example.test"]);
    let raw = echo_raw(at).await;
    let ends = echo_tls(at, &own).await;
    let ingress = Ingress::start(
        at,
        &[
            host("t", "t.example.test", Mode::Tls, "running", raw, ""),
            host("p", "p.example.test", Mode::Pass, "running", ends, ""),
            certificate_entry(&made),
        ]
        .concat(),
    )
    .await;
    const BYTES: usize = 512 << 20;
    let mut tls_rates = Vec::new();
    let mut pass_rates = Vec::new();
    for _ in 0..3 {
        tls_rates.push(through(tls(at, "t.example.test", &[]).await.unwrap(), BYTES).await);
        pass_rates.push(through(tls(at, "p.example.test", &[]).await.unwrap(), BYTES).await);
    }
    tls_rates.sort_by(f64::total_cmp);
    pass_rates.sort_by(f64::total_cmp);
    println!(
        "BENCH throughput tls={:.0}MiB/s pass={:.0}MiB/s",
        tls_rates[1], pass_rates[1]
    );
    ingress.stop().await;
}

fn rss_kib(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
        .unwrap()
}

fn percentiles(mut took: Vec<Duration>) -> (Duration, Duration) {
    took.sort();
    (took[took.len() / 2], took[took.len() * 99 / 100])
}

/// Connections a second through an http host (a handshake and one
/// request each, 16 at once), the p50 and p99 of a request through an http
/// and a tls host on a connection kept, and what 5,000 idle connections
/// take of the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure, run by hand"]
async fn bench_connections_requests_and_idle_memory() {
    let at = address(103);
    let made = certificate(&["*.example.test"]);
    let web = echo_http(at, "web").await;
    let raw = echo_raw(at).await;
    let state = [
        host("h", "h.example.test", Mode::Http, "running", web, ""),
        host("t", "t.example.test", Mode::Tls, "running", raw, ""),
        certificate_entry(&made),
    ]
    .concat();
    let ingress = Ingress::start(at, &state).await;
    let pid = ingress.running.id().unwrap();
    let done = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let until = Instant::now() + Duration::from_secs(5);
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let done = Arc::clone(&done);
        tasks.push(tokio::spawn(async move {
            while Instant::now() < until {
                let mut send = http(tls(at, "h.example.test", &[b"http/1.1"]).await.unwrap()).await;
                let (status, _) = get(&mut send, "h.example.test", "/").await;
                assert_eq!(status, StatusCode::OK);
                done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let per_second = done.load(std::sync::atomic::Ordering::Relaxed) as f64 / 5.0;
    let mut send = http(tls(at, "h.example.test", &[b"http/1.1"]).await.unwrap()).await;
    let mut through_http = Vec::with_capacity(2000);
    for _ in 0..2000 {
        let started = Instant::now();
        let (status, _) = get(&mut send, "h.example.test", "/").await;
        assert_eq!(status, StatusCode::OK);
        through_http.push(started.elapsed());
    }
    let mut stream = tls(at, "t.example.test", &[]).await.unwrap();
    let mut through_tls = Vec::with_capacity(2000);
    let mut back = [0u8; 64];
    for _ in 0..2000 {
        let started = Instant::now();
        stream.write_all(&[7u8; 64]).await.unwrap();
        stream.read_exact(&mut back).await.unwrap();
        through_tls.push(started.elapsed());
    }
    let before = rss_kib(pid);
    let mut idle = Vec::with_capacity(5000);
    for _ in 0..5000 {
        idle.push(TcpStream::connect((at, 80)).await.unwrap());
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let each = (rss_kib(pid) - before) * 1024 / 5000;
    drop(idle);
    let (http_50, http_99) = percentiles(through_http);
    let (tls_50, tls_99) = percentiles(through_tls);
    println!(
        "BENCH connections_per_second={per_second:.0} http_request p50={http_50:?} p99={http_99:?} tls_request p50={tls_50:?} p99={tls_99:?} idle_on_80={each} B each"
    );
    ingress.stop().await;
}

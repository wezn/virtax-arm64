//! A ranged read against a store whose answer is given here, head and body
//! as written: what the read takes of each.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use virtax_bucket::{
    Addressing, Client, Config, Credentials, Deadlines, Endpoint, Error, Key, Piece, Provider,
    Secret, Service, Wire,
};

/// Serves `answer` to every request, each on a connection closed after it.
async fn answering(answer: Vec<u8>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listener.local_addr().expect("an address");
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let answer = answer.clone();
            tokio::spawn(async move {
                let mut asked = Vec::new();
                let mut buffer = [0; 4096];
                while !asked.windows(4).any(|end| end == b"\r\n\r\n") {
                    match stream.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => asked.extend_from_slice(&buffer[..read]),
                    }
                }
                let _ = stream.write_all(&answer).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    at
}

/// A read of `len` bytes from `at`, answered `answer`: what it gives and the
/// buffer after it.
async fn read(answer: &[u8], at: u64, len: usize) -> (Result<u64, Error>, Vec<u8>) {
    let served = answering(answer.to_vec()).await;
    let client = Client::connect(Config {
        endpoint: Endpoint {
            host: served.ip().to_string(),
            port: served.port(),
            address: None,
        },
        bucket: String::from("b"),
        region: String::from("us-east-1"),
        addressing: Addressing::Path,
        service: Service::S3,
        credentials: Provider::fixed(Credentials {
            access_key: String::from("a"),
            secret: Secret::new(String::from("s")),
            token: None,
        }),
        wire: Wire::Plain,
        deadlines: Deadlines {
            connect: Duration::from_secs(2),
            first_byte: Duration::from_secs(2),
            stall: Duration::from_secs(2),
            ..Deadlines::default()
        },
    })
    .await
    .expect("connected");
    let mut into = vec![0; len];
    let got = client
        .get_pieces(
            &Key::new("p/a").expect("a key"),
            &mut [Piece {
                at,
                into: &mut into,
            }],
        )
        .await;
    (got, into)
}

fn answer(head: &str, body: &[u8]) -> Vec<u8> {
    let mut answer = format!("{head}\r\nConnection: close\r\n\r\n").into_bytes();
    answer.extend_from_slice(body);
    answer
}

fn ranged(span: &str, body: &[u8]) -> Vec<u8> {
    answer(
        &format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {span}\r\nContent-Length: {}",
            body.len()
        ),
        body,
    )
}

fn counting(len: u8) -> Vec<u8> {
    (0..len).collect()
}

/// A ranged answer is taken only as the bytes from where its range began to
/// where it ends, or to the object's end before it; any other span is
/// refused, its bytes taken nowhere.
#[tokio::test]
async fn a_ranged_answer_is_taken_only_from_where_its_range_began() {
    let (got, into) = read(&ranged("0-15/100", &counting(16)), 0, 16).await;
    assert_eq!((got.ok(), into), (Some(16), counting(16)));
    let (got, into) = read(&ranged("50-57/58", &counting(8)), 50, 16).await;
    assert_eq!(got.ok(), Some(58), "the object ends within the range");
    assert_eq!(&into[..8], &counting(8)[..]);
    let (got, _) = read(&ranged("0-15/*", &counting(16)), 0, 16).await;
    assert_eq!(
        got.ok(),
        Some(16),
        "the whole range, of an object of unsaid size"
    );
    for (span, at, body) in [
        ("8-23/100", 0, counting(16)),
        ("0-3/100", 50, counting(4)),
        ("20-10/100", 20, Vec::new()),
        (
            "0-18446744073709551615/18446744073709551615",
            0,
            counting(16),
        ),
        ("*/100", 0, Vec::new()),
        ("0-7/100", 0, counting(8)),
        ("0-7/*", 0, counting(8)),
        ("x-15/100", 0, counting(16)),
    ] {
        let (got, into) = read(&ranged(span, &body), at, 16).await;
        assert!(matches!(got, Err(Error::Request(_))), "{span}: {got:?}");
        assert_eq!(into, vec![0; 16], "{span}: nothing taken");
    }
}

/// A whole answer that says no length gives what came of it, up to the
/// range's end, where its chunks end it; one ended by the connection's close
/// is to come to the range's end.
#[tokio::test]
async fn a_whole_answer_of_unsaid_length_gives_what_came() {
    let chunked = answer(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked",
        b"8\r\n\x00\x01\x02\x03\x04\x05\x06\x07\r\n0\r\n\r\n",
    );
    let (got, into) = read(&chunked, 0, 16).await;
    assert_eq!(got.ok(), Some(8));
    assert_eq!(&into[..8], &counting(8)[..]);
    let longer = answer(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked",
        b"14\r\n\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13\r\n0\r\n\r\n",
    );
    let (got, _) = read(&longer, 0, 16).await;
    assert!(matches!(got, Err(Error::LongBody { .. })), "{got:?}");
    let closed = answer("HTTP/1.1 200 OK", &counting(8));
    let (got, _) = read(&closed, 0, 16).await;
    assert!(
        matches!(
            got,
            Err(Error::ShortBody {
                expected: 16,
                got: 8
            })
        ),
        "ended by the close, which may be a cut: {got:?}"
    );
}

/// A range past the object's end gives nothing at or past its start: the
/// object's size where the answer says one, never past the start.
#[tokio::test]
async fn a_range_past_the_end_gives_nothing_at_or_past_its_start() {
    for (range, given) in [
        ("", 64),
        ("\r\nContent-Range: bytes */40", 40),
        ("\r\nContent-Range: bytes */100", 64),
        ("\r\nContent-Range: bytes 0-9/100", 64),
    ] {
        let unsatisfied = answer(
            &format!("HTTP/1.1 416 Range Not Satisfiable{range}\r\nContent-Length: 0"),
            &[],
        );
        let (got, _) = read(&unsatisfied, 64, 16).await;
        assert_eq!(got.ok(), Some(given), "{range:?}");
    }
}

async fn head(answer: &[u8]) -> Result<Option<virtax_bucket::Head>, Error> {
    let served = answering(answer.to_vec()).await;
    let client = Client::connect(Config {
        endpoint: Endpoint {
            host: served.ip().to_string(),
            port: served.port(),
            address: None,
        },
        bucket: String::from("b"),
        region: String::from("us-east-1"),
        addressing: Addressing::Path,
        service: Service::S3,
        credentials: Provider::fixed(Credentials {
            access_key: String::from("a"),
            secret: Secret::new(String::from("s")),
            token: None,
        }),
        wire: Wire::Plain,
        deadlines: Deadlines {
            connect: Duration::from_secs(2),
            first_byte: Duration::from_secs(2),
            stall: Duration::from_secs(2),
            ..Deadlines::default()
        },
    })
    .await
    .expect("connected");
    client.head(&Key::new("p/a").expect("a key")).await
}

/// A HEAD answered 429 or 503 is a slow-down, with the wait the store asks
/// for: never a refusal.
#[tokio::test]
async fn a_head_answered_429_or_503_is_a_slow_down_with_the_wait_asked() {
    for status in ["429 Too Many Requests", "503 Service Unavailable"] {
        let answered = head(
            format!("HTTP/1.1 {status}\r\nRetry-After: 2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await;
        assert!(
            matches!(
                answered,
                Err(Error::SlowDown {
                    retry_after: Some(after)
                }) if after == Duration::from_secs(2)
            ),
            "{status}: {answered:?}"
        );
    }
}

/// A store that gave up waiting on the request, with a 408 or S3's 400
/// RequestTimeout, timed out: asked again, never a refusal.
#[tokio::test]
async fn a_request_the_store_timed_out_is_a_timeout_asked_again() {
    let problem = "<Error><Code>RequestTimeout</Code><Message>m</Message></Error>";
    for answered in [
        String::from(
            "HTTP/1.1 408 Request Timeout\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ),
        format!(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{problem}",
            problem.len()
        ),
    ] {
        let (got, _) = read(answered.as_bytes(), 0, 16).await;
        assert!(
            matches!(&got, Err(error @ Error::Timeout(_)) if error.retryable()),
            "{answered}: {got:?}"
        );
    }
}

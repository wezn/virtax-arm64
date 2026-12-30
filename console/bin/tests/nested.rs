use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use virtax_program::testing::{Running, loopback};

async fn exchange(running: &mut Running, at: SocketAddr, request: &[u8]) -> String {
    let started = Instant::now();
    let mut stream = loop {
        match TcpStream::connect(at).await {
            Ok(stream) => break stream,
            Err(_) => {
                assert_eq!(
                    running.exited(),
                    None,
                    "the console exited before it listened"
                );
                assert!(
                    started.elapsed() < Duration::from_secs(20),
                    "the console never listened"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    stream
        .write_all(request)
        .await
        .expect("the console takes the request");
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer).await;
    String::from_utf8_lossy(&answer).into_owned()
}

fn nested(layers: usize) -> String {
    let mut nested = "1".to_owned();
    for _ in 0..layers {
        let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
            .replace('\\', "\\u005c")
            .replace('"', "\\u0022");
        nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
    }
    nested
}

fn encoded(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'"' | b'{' | b'}' | b'\\' | b'%' | b' ' | b'#' | b'&' | b'+' => format!("%{byte:02X}"),
            _ => char::from(byte).to_string(),
        })
        .collect()
}

#[tokio::test]
async fn a_request_nested_past_the_limit_is_refused_and_the_console_answers_on() {
    let host = loopback();
    let at = SocketAddr::new(host.into(), 7481);
    let config =
        std::env::temp_dir().join(format!("virtax-console-nested-{}.toml", std::process::id()));
    std::fs::write(
        &config,
        "[common]\ncontrols = []\nranges = []\nkek = \"kek\"\nnode_key = \"node\"\n\n[own]\nname = \"ctl-0\"\nat = \"127.0.0.1\"\n",
    )
    .expect("the configuration is written");
    let mut running = Running::start_alone(
        env!("CARGO_BIN_EXE_virtax-console"),
        &[
            "--listen",
            &at.to_string(),
            "--control",
            &host.to_string(),
            "--config",
            &config.to_string_lossy(),
        ],
    );

    let body = format!(
        r#"{{"area":"machine","operation":"list","request":{}}}"#,
        nested(400)
    );
    let asked = exchange(
        &mut running,
        at,
        format!(
            "POST /console/ask HTTP/1.1\r\nHost: console\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await;
    assert!(
        asked.starts_with("HTTP/1.1 4"),
        "{} (exited: {:?})",
        &asked[..asked.len().min(200)],
        running.exited()
    );
    assert_eq!(running.exited(), None, "the console still runs");

    let request = encoded(&nested(30));
    let followed = exchange(
        &mut running,
        at,
        format!(
            "GET /live/follow?area=cluster&operation=leadership&request={request} HTTP/1.1\r\nHost: console\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        .as_bytes(),
    )
    .await;
    assert!(
        followed.starts_with("HTTP/1.1 "),
        "{}",
        &followed[..followed.len().min(200)]
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(running.exited(), None, "the console still runs");

    let after = exchange(
        &mut running,
        at,
        b"POST /console/ask HTTP/1.1\r\nHost: console\r\nContent-Type: application/json\r\nContent-Length: 1\r\nConnection: close\r\n\r\n{",
    )
    .await;
    assert!(after.starts_with("HTTP/1.1 400"), "{after}");

    assert!(running.stop().await.success());
    std::fs::remove_file(&config).expect("the configuration is removed");
}

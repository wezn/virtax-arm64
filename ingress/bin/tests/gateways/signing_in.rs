use std::time::Instant;

use super::*;

/// The gateway's own time to sign in, from when a connection arrived.
const WITHIN: Duration = Duration::from_secs(120);

/// How much later than [`WITHIN`] an ending is still taken for it: the
/// gateway's second to tell the client why, and the test's own slack.
const SLACK: Duration = Duration::from_secs(6);

/// Asserts that a connection that began at `began` ended at the gateway's
/// time to sign in, neither sooner nor much later.
fn ended_at_the_time(what: &str, began: Instant, at: Instant) {
    let after = at - began;
    assert!(
        after >= WITHIN && after <= WITHIN + SLACK,
        "{what} was ended {after:?} after it arrived"
    );
}

/// Reads `socket` until the gateway ends the connection, and says when.
async fn read_to_its_end(mut socket: TcpStream) -> Instant {
    let mut buffer = [0_u8; 4096];
    loop {
        match tokio::time::timeout(WITHIN + SLACK * 2, socket.read(&mut buffer)).await {
            Ok(Ok(0) | Err(_)) => return Instant::now(),
            Ok(Ok(_)) => {}
            Err(_) => panic!("the gateway never ended the connection"),
        }
    }
}

/// A connection that says nothing.
async fn says_nothing(gateways: &Gateways) {
    let began = Instant::now();
    let socket = TcpStream::connect(SocketAddr::new(gateways.address, gateways.open))
        .await
        .unwrap();
    ended_at_the_time(
        "a connection that says nothing",
        began,
        read_to_its_end(socket).await,
    );
}

/// A connection that says who it is, hears the gateway's opening of the key
/// exchange, and stalls in the middle of its own first packet.
async fn stalls_in_its_key_exchange(gateways: &Gateways) {
    let began = Instant::now();
    let mut socket = TcpStream::connect(SocketAddr::new(gateways.address, gateways.open))
        .await
        .unwrap();
    socket.write_all(b"SSH-2.0-stalls\r\n").await.unwrap();
    let mut heard = Vec::new();
    let mut buffer = [0_u8; 4096];
    // The gateway's own name and then its first packet of the exchange.
    while !heard.windows(2).any(|pair| pair == b"\r\n") || heard.len() < 64 {
        let read = socket.read(&mut buffer).await.unwrap();
        assert!(read > 0, "the gateway ended the connection at once");
        heard.extend_from_slice(&buffer[..read]);
    }
    // A packet of 256 bytes is begun, and nothing more of it is sent.
    socket.write_all(&[0, 0, 1, 0]).await.unwrap();
    ended_at_the_time(
        "a connection stalled in its key exchange",
        began,
        read_to_its_end(socket).await,
    );
}

/// A client that offers a key the gateway does not have, again and again:
/// slowly enough that russh's own count of tries never ends it.
async fn tries_keys_for_ever(gateways: &Gateways) {
    let began = Instant::now();
    let (mut handle, heard) = gateways.connect(gateways.open).await;
    let stranger = key(9);
    let ended = loop {
        let tried = tokio::time::timeout(
            WITHIN,
            handle.authenticate_publickey(
                "anyone",
                PrivateKeyWithHashAlg::new(Arc::new(stranger.clone()), None),
            ),
        )
        .await
        .expect("a try is answered");
        match tried {
            Ok(signed) => assert!(!signed.success(), "a key the gateway does not have"),
            Err(_) => break Instant::now(),
        }
        assert!(
            began.elapsed() < WITHIN + SLACK,
            "the gateway still answers tries after its time to sign in"
        );
        tokio::time::sleep(Duration::from_secs(15)).await;
    };
    // Ended between two tries: at the time, and told why.
    let told = tokio::time::timeout(SLACK, heard.disconnected)
        .await
        .expect("told why")
        .expect("told why");
    assert_eq!(told, "not signed in within two minutes");
    assert!(
        ended - began <= WITHIN + SLACK + Duration::from_secs(15),
        "a client trying keys was ended {:?} after it arrived",
        ended - began
    );
    assert!(handle.is_closed(), "the connection is ended");
}

/// A client that signs in a second before its time is up, and is not cut
/// by it afterwards. Until then it tries a key the gateway does not have
/// every 15 s, as a slow client with several keys does: russh's client takes
/// a keepalive before it has signed in for an error, and the gateway sends
/// none while the client is heard from.
async fn signs_in_at_119_seconds(gateways: &Gateways) {
    let began = Instant::now();
    let (mut handle, mut heard) = gateways.connect(gateways.open).await;
    let stranger = key(9);
    while began.elapsed() < WITHIN - Duration::from_secs(16) {
        let tried = handle
            .authenticate_publickey(
                "anyone",
                PrivateKeyWithHashAlg::new(Arc::new(stranger.clone()), None),
            )
            .await
            .unwrap();
        assert!(!tried.success());
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
    tokio::time::sleep_until((began + WITHIN - Duration::from_secs(1)).into()).await;
    let signed = handle
        .authenticate_publickey(
            "anyone",
            PrivateKeyWithHashAlg::new(Arc::new(gateways.known.clone()), None),
        )
        .await
        .unwrap();
    assert!(signed.success(), "signed in at {:?}", began.elapsed());
    tokio::time::sleep_until((began + WITHIN + SLACK).into()).await;
    let (output, status) = run(&handle, "echo still").await;
    assert_eq!((output.as_slice(), status), (&b"still\n"[..], Some(0)));
    assert!(
        heard.disconnected.try_recv().is_err(),
        "a client signed in is not ended for its time to sign in"
    );
    assert!(!handle.is_closed());
}

/// A connection that has not signed in two minutes after it arrived is
/// ended, whatever it is doing: saying nothing, stalled in its key
/// exchange, or trying keys. One that signed in just before is not. All at
/// once, so the test takes the two minutes once.
#[tokio::test]
async fn ends_a_connection_that_has_not_signed_in_two_minutes_after_it_arrived() {
    let gateways = Gateways::start().await;
    tokio::join!(
        says_nothing(&gateways),
        stalls_in_its_key_exchange(&gateways),
        tries_keys_for_ever(&gateways),
        signs_in_at_119_seconds(&gateways),
    );
    gateways.stop().await;
}

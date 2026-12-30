//! However many calls have been made into a machine, the next is served as
//! the first was (public 3096): a call's input that arrives after the call
//! is over is no charge on the connection the calls after it share.
//!
//! The vmm relays a call's input to init on one connection it keeps, and
//! holds the call's stream while it relays. Once a command is over init no
//! longer reads its call's input; an end of input that arrives then, while
//! the call's answer is still on its way, is a small DATA frame nobody
//! reads. This speaks HTTP/2 to init as the relay does, and holds each
//! answer back (its window full) until the end of input is sent, so that
//! every such frame arrives in that time.

mod common;

use bytes::{BufMut, Bytes, BytesMut};
use common::{assets, start};
use prost::Message;
use virtax_init_proto::init::{ExecRequest, Typed, typed};

/// More calls than a connection's budget for small frames nobody reads would
/// take: h2 0.4.20 ends a connection after about 2,122 of them.
const CALLS: usize = 2400;

/// What each command writes: more than the client's window for a stream's
/// answer (65,535 bytes), so that the answer waits for it to be read, while
/// the command is over and init has stopped reading its input.
const WRITTEN: usize = 100_000;

/// How long a command is given to be over before its end of input is sent.
const OVER: std::time::Duration = std::time::Duration::from_millis(20);

/// A gRPC message: its flag, its length, its bytes.
fn framed(message: &ExecRequest) -> Bytes {
    let bytes = message.encode_to_vec();
    let mut framed = BytesMut::with_capacity(5 + bytes.len());
    framed.put_u8(0);
    framed.put_u32(u32::try_from(bytes.len()).expect("a small message"));
    framed.put_slice(&bytes);
    framed.freeze()
}

async fn sent(
    stream: &mut h2::SendStream<Bytes>,
    bytes: Bytes,
    end: bool,
) -> Result<(), h2::Error> {
    stream.reserve_capacity(bytes.len());
    stream.send_data(bytes, end)
}

/// Quick commands one after another over ONE connection, each with its end
/// of input relayed once its call is over, the call's stream held meanwhile:
/// every one is served, and init never ends the connection.
#[tokio::test]
async fn many_calls_whose_input_ends_after_them_are_all_served_over_one_connection() {
    let assets = assets();
    let (_running, _channel) = start(&assets).await;
    let socket = tokio::net::UnixStream::connect(assets.directory.path().join("channel"))
        .await
        .expect("init takes the connection");
    let (client, connection) = h2::client::handshake(socket)
        .await
        .expect("an HTTP/2 connection");
    let ended = tokio::spawn(connection);
    let user = nix::unistd::getuid().to_string();
    let mut held = Vec::new();
    let mut client = client;
    for call in 0..CALLS {
        let served = async {
            client = client.clone().ready().await?;
            let request = http::Request::builder()
                .method("POST")
                .uri("http://init/virtax.init.Init/Exec")
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .body(())
                .expect("a request");
            let (answer, mut stream) = client.send_request(request, false)?;
            sent(
                &mut stream,
                framed(&ExecRequest {
                    command: vec![
                        String::from("head"),
                        String::from("-c"),
                        WRITTEN.to_string(),
                        String::from("/dev/zero"),
                    ],
                    user: Some(user.clone()),
                    ..ExecRequest::default()
                }),
                false,
            )
            .await?;
            // The answer waits, its window full, while the command is over.
            let mut body = answer.await?.into_body();
            tokio::time::sleep(OVER).await;
            // The end of the input, relayed once the command is over: a frame
            // of nine bytes init no longer reads, its call still open.
            sent(
                &mut stream,
                framed(&ExecRequest {
                    typed: Some(Typed {
                        typed: Some(typed::Typed::End(true)),
                    }),
                    ..ExecRequest::default()
                }),
                false,
            )
            .await?;
            while let Some(data) = body.data().await {
                let data = data?;
                let _ = body.flow_control().release_capacity(data.len());
            }
            let trailers = body.trailers().await?;
            let status = trailers
                .as_ref()
                .and_then(|trailers| trailers.get("grpc-status"))
                .map(|status| status.as_bytes().to_vec());
            held.push(stream);
            Ok::<_, h2::Error>(status)
        }
        .await;
        assert!(
            matches!(&served, Ok(Some(status)) if status.as_slice() == b"0"),
            "call {call} of {CALLS} over one connection: {served:?}"
        );
    }
    for mut stream in held {
        let _ = sent(&mut stream, Bytes::new(), true).await;
    }
    drop(client);
    let _ = ended.await;
}

use super::*;

const HERE: &str =
    "id = \"m1\"\n                on = \"worker-0\"\n                phase = \"running\"";

impl Gateways {
    /// m1 as the cluster's state has it: on `worker`, in `phase`, wanted
    /// running.
    pub(crate) fn m1(&self, worker: &str, phase: &str) {
        let state = std::fs::read_to_string(&self.state).unwrap();
        let start = state.find("id = \"m1\"").unwrap();
        let end = start + state[start..].find("\n\n").unwrap();
        let moved = format!(
            "id = \"m1\"\n                on = \"{worker}\"\n                phase = \"{phase}\"\n                wanted = \"running\""
        );
        let changed = format!("{}{}{}", &state[..start], moved, &state[end..]);
        let fresh = self.state.with_extension("new");
        std::fs::write(&fresh, changed).unwrap();
        std::fs::rename(fresh, &self.state).unwrap();
    }
}

/// What a channel brings: what the command wrote, and its exit status.
async fn heard(
    channel: &mut russh::Channel<client::Msg>,
    until: &str,
    output: &mut Vec<u8>,
) -> Option<u32> {
    let mut status = None;
    while !String::from_utf8_lossy(output).contains(until) {
        match tokio::time::timeout(Duration::from_secs(20), channel.wait())
            .await
            .expect("the channel says something within 20 s")
        {
            Some(ChannelMsg::Data { data }) => output.extend_from_slice(&data),
            Some(ChannelMsg::ExtendedData { data, .. }) => output.extend_from_slice(&data),
            Some(ChannelMsg::ExitStatus { exit_status }) => status = Some(exit_status),
            Some(_) => {}
            None => break,
        }
    }
    status
}

/// A command a client started goes on through a move of its machine: the
/// connection stays, what the command wrote while it moved arrives when the
/// gateway has joined it again where the machine landed, and what is typed
/// then reaches it.
#[tokio::test]
async fn a_command_goes_on_through_a_move_and_the_connection_stays() {
    let gateways = Gateways::start().await;
    assert!(
        std::fs::read_to_string(&gateways.state)
            .unwrap()
            .contains(HERE)
    );
    let (handle, mut told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(
            true,
            "echo one; sleep 2; echo two; read typed; echo typed:$typed; exit 3",
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "one\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        String::from_utf8_lossy(&output),
        "one\n",
        "nothing arrives while the machine is between workers"
    );
    gateways.m1("worker-1", "running");
    heard(&mut channel, "two\n", &mut output).await;
    channel.data(&b"hello\n"[..]).await.unwrap();
    let mut status = heard(&mut channel, "typed:hello\n", &mut output).await;
    if status.is_none() {
        status = heard(&mut channel, "\u{0}never", &mut output).await;
    }
    assert_eq!(String::from_utf8_lossy(&output), "one\ntwo\ntyped:hello\n");
    assert_eq!(status, Some(3));
    assert!(
        told.disconnected.try_recv().is_err(),
        "the connection is not ended by the move"
    );
    drop(handle);
    gateways.stop().await;
}

/// What a client types while its command's machine moves reaches the
/// command once, when the gateway has joined it again: the join says what the
/// command had read, and the gateway types again from there.
#[tokio::test]
async fn what_is_typed_while_a_machine_moves_reaches_its_command_once() {
    let gateways = Gateways::start().await;
    let (handle, _told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(
            true,
            "echo one; read typed; echo typed:$typed; read more; echo more:$more; exit 3",
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "one\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(1)).await;
    channel.data(&b"hello\n"[..]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    gateways.m1("worker-1", "running");
    heard(&mut channel, "typed:hello\n", &mut output).await;
    channel.data(&b"again\n"[..]).await.unwrap();
    let mut status = heard(&mut channel, "more:again\n", &mut output).await;
    if status.is_none() {
        status = heard(&mut channel, "\u{0}never", &mut output).await;
    }
    assert_eq!(
        String::from_utf8_lossy(&output),
        "one\ntyped:hello\nmore:again\n",
        "what was typed reached the command once, nothing lost and nothing twice"
    );
    assert_eq!(status, Some(3));
    drop(handle);
    gateways.stop().await;
}

/// A command that ends while its machine moves tells how it ended once the
/// gateway has joined it again.
#[tokio::test]
async fn a_command_that_ended_during_a_move_says_how_it_ended() {
    let gateways = Gateways::start().await;
    let (handle, _told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(true, "echo one; sleep 1; echo two; exit 7")
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "one\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(3)).await;
    gateways.m1("worker-1", "running");
    let mut status = heard(&mut channel, "two\n", &mut output).await;
    if status.is_none() {
        status = heard(&mut channel, "\u{0}never", &mut output).await;
    }
    assert_eq!(String::from_utf8_lossy(&output), "one\ntwo\n");
    assert_eq!(status, Some(7));
    drop(handle);
    gateways.stop().await;
}

/// The instant between the two workers of a move is not a stop: a client
/// that signs in then is not told the machine is stopped, and goes on once
/// the machine runs where it lands.
#[tokio::test]
async fn a_sign_in_while_the_machine_moves_waits_for_it_to_land() {
    let gateways = Gateways::start().await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let signing = {
        let (port, key) = (gateways.open, gateways.known.clone());
        let address = gateways.address;
        let host = gateways.host.public_key().clone();
        tokio::spawn(async move {
            let (client, told) = Client::new(host);
            let mut handle = client::connect(
                Arc::new(client::Config::default()),
                SocketAddr::new(address, port),
                client,
            )
            .await
            .unwrap();
            let signed = handle
                .authenticate_publickey("anyone", PrivateKeyWithHashAlg::new(Arc::new(key), None))
                .await
                .unwrap();
            assert!(signed.success());
            (handle, told)
        })
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    gateways.m1("worker-1", "running");
    let (handle, mut told) = signing.await.unwrap();
    let (output, status) = run(&handle, "echo landed").await;
    assert_eq!(output, b"landed\n");
    assert_eq!(status, Some(0));
    assert!(told.disconnected.try_recv().is_err(), "not turned away");
    drop(handle);
    gateways.stop().await;
}

/// What a client gives while its command's machine moves, its end of input
/// too, is given to the command once the gateway has joined it again.
#[tokio::test]
async fn the_end_of_what_is_typed_while_a_machine_moves_reaches_its_command() {
    let gateways = Gateways::start().await;
    let (handle, _told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(true, "echo ready; cat; echo ended")
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "ready\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(1)).await;
    channel.data(&b"typed\n"[..]).await.unwrap();
    channel.eof().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    gateways.m1("worker-1", "running");
    let mut status = heard(&mut channel, "ended\n", &mut output).await;
    if status.is_none() {
        status = heard(&mut channel, "\u{0}never", &mut output).await;
    }
    assert_eq!(String::from_utf8_lossy(&output), "ready\ntyped\nended\n");
    assert_eq!(status, Some(0));
    drop(handle);
    gateways.stop().await;
}

/// A command that writes as it reads, a line at a time, is typed again the
/// 4 MiB it had not read when its machine moved, while the gateway reads on
/// what it writes: all of it comes back, once.
#[tokio::test]
async fn a_command_that_writes_as_it_reads_is_typed_again_four_mebibytes() {
    const AGAIN: usize = 4 << 20;
    let gateways = Gateways::start().await;
    let (handle, _told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(
            true,
            "echo ready; while IFS= read -r line; do printf '%s\\n' \"$line\"; done",
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "ready\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let typed: Vec<u8> = (0..AGAIN)
        .map(|at| match at % 64 {
            63 => b'\n',
            at => b'a' + (at % 26) as u8,
        })
        .collect();
    let writer = channel.make_writer();
    let sending = {
        let typed = typed.clone();
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut writer = writer;
            writer.write_all(&typed).await.unwrap();
            writer.flush().await.unwrap();
        })
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    gateways.m1("worker-1", "running");
    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    while output.len() < "ready\n".len() + AGAIN {
        match tokio::time::timeout_at(until, channel.wait())
            .await
            .expect("all that was typed again comes back within a minute")
        {
            Some(ChannelMsg::Data { data }) => output.extend_from_slice(&data),
            Some(ChannelMsg::ExtendedData { data, .. }) => output.extend_from_slice(&data),
            Some(_) => {}
            None => break,
        }
    }
    sending.await.unwrap();
    assert_eq!(output.len(), "ready\n".len() + AGAIN);
    assert!(
        output[..6] == *b"ready\n" && output[6..] == typed[..],
        "what was typed came back whole and once"
    );
    drop(handle);
    gateways.stop().await;
}

/// What a join was told is gone counts in what the client had: a second move
/// after it does not say again that anything is gone.
#[tokio::test]
async fn what_a_join_said_is_gone_is_said_once() {
    let gateways = Gateways::start().await;
    let (handle, _told) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .exec(
            true,
            "echo one; sleep 3; head -c 1200000 /dev/zero | tr '\\0' a; echo; echo mid; sleep 4; echo end",
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    heard(&mut channel, "one\n", &mut output).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(5)).await;
    gateways.m1("worker-1", "running");
    heard(&mut channel, "mid\n", &mut output).await;
    gateways.m1("worker-2", "stopped");
    tokio::time::sleep(Duration::from_secs(6)).await;
    gateways.m1("worker-2", "running");
    heard(&mut channel, "end\n", &mut output).await;
    let said = String::from_utf8_lossy(&output);
    assert_eq!(
        said.matches("are gone").count(),
        1,
        "only the first join lost anything"
    );
    drop(handle);
    gateways.stop().await;
}

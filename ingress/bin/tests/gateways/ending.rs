use super::*;

/// How many files the gateway's process holds open: its sockets, its
/// terminals and its pipes.
fn held(gateways: &Gateways) -> usize {
    let pid = gateways.running.id().unwrap();
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .count()
}

/// Waits for the gateway to hold no more files than `before`.
async fn holds_again(gateways: &Gateways, before: usize) {
    for _ in 0..100 {
        if held(gateways) <= before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "the gateway holds {} files, {before} before the session",
        held(gateways)
    );
}

fn runs(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit(')')
            .next()
            .is_some_and(|rest| !rest.trim_start().starts_with('Z'))
    })
}

async fn gone(pid: u32) {
    for _ in 0..100 {
        if !runs(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{pid} still runs");
}

/// What the command says its process is, from a line `pid=N`.
async fn said_pid(channel: &mut russh::Channel<client::Msg>) -> u32 {
    let mut output = Vec::new();
    loop {
        let text = String::from_utf8_lossy(&output).into_owned();
        let found = text.match_indices("pid=").find_map(|(at, _)| {
            let digits: String = text[at + 4..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            let ended = text[at + 4 + digits.len()..].starts_with(['\r', '\n']);
            (ended && !digits.is_empty()).then(|| digits.parse().unwrap())
        });
        if let Some(pid) = found {
            return pid;
        }
        match tokio::time::timeout(Duration::from_secs(20), channel.wait())
            .await
            .expect("the command says its pid within 20 s")
        {
            Some(ChannelMsg::Data { data }) => output.extend_from_slice(&data),
            Some(_) => {}
            None => panic!("the channel ended before the pid"),
        }
    }
}

/// A shell started on a terminal, idle at its prompt: its pid.
async fn idle_shell(handle: &Handle<Client>) -> (russh::Channel<client::Msg>, u32) {
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .request_pty(true, "xterm", 80, 24, 0, 0, &[])
        .await
        .unwrap();
    channel.request_shell(true).await.unwrap();
    channel.data(&b"echo pid=$$\n"[..]).await.unwrap();
    let pid = said_pid(&mut channel).await;
    assert!(runs(pid));
    (channel, pid)
}

/// A session with an idle shell that ends hangs it up: the shell is gone
/// from the machine, and the gateway holds nothing of the session.
#[tokio::test]
async fn a_session_that_ends_hangs_up_its_shell_and_keeps_nothing_of_it() {
    let gateways = Gateways::start().await;
    let before = held(&gateways);
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (channel, pid) = idle_shell(&handle).await;
    handle
        .disconnect(Disconnect::ByApplication, "", "")
        .await
        .unwrap();
    drop(channel);
    drop(handle);
    gone(pid).await;
    holds_again(&gateways, before).await;
    gateways.stop().await;
}

/// A shell whose client closes its session is hung up as one whose
/// connection ended.
#[tokio::test]
async fn a_session_its_client_closes_hangs_up_its_shell() {
    let gateways = Gateways::start().await;
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (channel, pid) = idle_shell(&handle).await;
    channel.close().await.unwrap();
    gone(pid).await;
    let (output, _) = run(&handle, "echo still here").await;
    assert_eq!(output, b"still here\n", "the connection runs on");
    drop(handle);
    gateways.stop().await;
}

/// A person whose key was taken off the gateway has their shell hung up
/// with their session, and nothing of it kept by the gateway.
#[tokio::test]
async fn a_shell_of_a_key_taken_off_the_gateway_is_hung_up() {
    let gateways = Gateways::start().await;
    let before = held(&gateways);
    let (handle, heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (_channel, pid) = idle_shell(&handle).await;
    let state = std::fs::read_to_string(&gateways.state).unwrap();
    let known = format!(
        "{{ id = \"known\", key = \"{}\" }}, ",
        public(&gateways.known)
    );
    std::fs::write(&gateways.state, state.replacen(&known, "", 1)).unwrap();
    tokio::time::timeout(Duration::from_secs(10), heard.disconnected)
        .await
        .expect("the session is ended at once")
        .unwrap();
    gone(pid).await;
    drop(handle);
    holds_again(&gateways, before).await;
    gateways.stop().await;
}

/// A command without a terminal whose session ends has its input ended,
/// and goes on as it would then: one that reads it to its end ends.
#[tokio::test]
async fn a_command_whose_session_ends_has_its_input_ended() {
    let gateways = Gateways::start().await;
    let before = held(&gateways);
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let mut channel = handle.channel_open_session().await.unwrap();
    channel.exec(true, "echo pid=$$; exec cat").await.unwrap();
    let pid = said_pid(&mut channel).await;
    assert!(runs(pid));
    handle
        .disconnect(Disconnect::ByApplication, "", "")
        .await
        .unwrap();
    drop(channel);
    drop(handle);
    gone(pid).await;
    holds_again(&gateways, before).await;
    gateways.stop().await;
}

/// A connection forwarded into the machine ends with the session it was
/// forwarded for, though what it reaches inside holds it open.
#[tokio::test]
async fn a_connection_forwarded_in_ends_with_its_session() {
    let gateways = Gateways::start().await;
    let inside = TcpListener::bind(SocketAddr::new(gateways.address, 0))
        .await
        .unwrap();
    let at = inside.local_addr().unwrap();
    let before = held(&gateways);
    let (accepted, mut holding) = mpsc::channel(1);
    tokio::spawn(async move {
        let (socket, _) = inside.accept().await.unwrap();
        let _ = accepted.send(socket).await;
    });
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let channel = handle
        .channel_open_direct_tcpip(at.ip().to_string(), u32::from(at.port()), "127.0.0.1", 1)
        .await
        .unwrap();
    let held_open = tokio::time::timeout(Duration::from_secs(10), holding.recv())
        .await
        .unwrap()
        .unwrap();
    handle
        .disconnect(Disconnect::ByApplication, "", "")
        .await
        .unwrap();
    drop(channel);
    drop(handle);
    holds_again(&gateways, before).await;
    drop(held_open);
    gateways.stop().await;
}

/// A session that ends while its machine moves hangs up its shell where the
/// machine lands.
#[tokio::test]
async fn a_session_that_ends_while_its_machine_moves_hangs_up_its_shell_where_it_lands() {
    let gateways = Gateways::start().await;
    let before = held(&gateways);
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (channel, pid) = idle_shell(&handle).await;
    gateways.m1("worker-1", "stopped");
    tokio::time::sleep(Duration::from_secs(1)).await;
    handle
        .disconnect(Disconnect::ByApplication, "", "")
        .await
        .unwrap();
    drop(channel);
    drop(handle);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(runs(pid), "nothing is hung up before the machine lands");
    gateways.m1("worker-1", "running");
    gone(pid).await;
    holds_again(&gateways, before).await;
    gateways.stop().await;
}

/// A session whose client goes silent without a word, as a laptop put to
/// sleep does, while its command writes more than the client's window
/// holds: the gateway's writes wait at a window that never opens again, and
/// the session still ends once its connection's keepalive goes unanswered.
/// The command is hung up then, and nothing of it is held.
#[tokio::test]
async fn a_busy_command_whose_client_goes_silent_is_hung_up_once_its_connection_ends() {
    let gateways = Gateways::start().await;
    let relay =
        virtax_program::testing::Relay::to(SocketAddr::new(gateways.address, gateways.open)).await;
    let (client, _heard) = Client::new(gateways.host.public_key().clone());
    let mut handle = client::connect(Arc::new(client::Config::default()), relay.at, client)
        .await
        .unwrap();
    assert!(
        handle
            .authenticate_publickey(
                "anyone",
                PrivateKeyWithHashAlg::new(Arc::new(gateways.known.clone()), None),
            )
            .await
            .unwrap()
            .success()
    );
    let mut channel = handle.channel_open_session().await.unwrap();
    channel
        .request_pty(true, "xterm", 80, 24, 0, 0, &[])
        .await
        .unwrap();
    channel.exec(true, "echo pid=$$; exec yes").await.unwrap();
    let pid = said_pid(&mut channel).await;
    // The client takes nothing more, and its window is soon used up: the
    // gateway's writes wait on it, while the connection still answers.
    tokio::time::sleep(Duration::from_secs(3)).await;
    relay.silence();
    // Then past three keepalives unanswered.
    let started = std::time::Instant::now();
    while runs(pid) && started.elapsed() < Duration::from_secs(200) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        !runs(pid),
        "the command {pid} is hung up once the silent client's connection ends: still runs after {:?}",
        started.elapsed()
    );
    drop(channel);
    drop(handle);
    gateways.stop().await;
}

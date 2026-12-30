#![allow(clippy::unwrap_used)]

mod worker;

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use russh::ChannelMsg;
use russh::client::{self, Handle};
use russh::keys::ssh_key::LineEnding;
use russh::keys::ssh_key::private::{Ed25519Keypair, KeypairData};
use russh::keys::{PrivateKey, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use virtax_program::testing::{Running, loopback};

fn key(seed: u8) -> PrivateKey {
    PrivateKey::new(
        KeypairData::Ed25519(Ed25519Keypair::from_seed(&[seed; 32])),
        "",
    )
    .unwrap()
}

struct Client(russh::keys::PublicKey);

impl client::Handler for Client {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(match key {
            PublicKeyOrCertificate::PublicKey { key, .. } => key.key_data() == self.0.key_data(),
            PublicKeyOrCertificate::Certificate(_) => false,
        })
    }
}

async fn run(handle: &Handle<Client>, command: &str) -> (Vec<u8>, Option<u32>) {
    let mut channel = handle.channel_open_session().await.unwrap();
    channel.exec(true, command).await.unwrap();
    let mut output = Vec::new();
    let mut status = None;
    while let Some(message) = channel.wait().await {
        match message {
            ChannelMsg::Data { data } => output.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    (output, status)
}

async fn signed_in(at: SocketAddr, host: &PrivateKey, known: &PrivateKey) -> Handle<Client> {
    let mut handle = client::connect(
        Arc::new(client::Config::default()),
        at,
        Client(host.public_key().clone()),
    )
    .await
    .unwrap();
    assert!(
        handle
            .authenticate_publickey(
                "anyone",
                PrivateKeyWithHashAlg::new(Arc::new(known.clone()), None),
            )
            .await
            .unwrap()
            .success()
    );
    handle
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

/// The names the fake init was asked to forget, once there are `at_least`
/// of them, or after five seconds.
async fn forget_asked(root: &std::path::Path, at_least: usize) -> Vec<String> {
    let read = || {
        std::fs::read_to_string(root.join(worker::FORGET_ASKED))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    for _ in 0..50 {
        if read().len() >= at_least {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    read()
}

/// The signals of a hang-up and an interrupt, at their defaults in this
/// process before it starts anything: a run under nohup, or as a background
/// job, has them ignored, and what is started inherits that, so that a
/// command could be hung up or interrupted by nothing.
fn signals_at_their_defaults() {
    for signal in [libc::SIGHUP, libc::SIGINT, libc::SIGQUIT] {
        // SAFETY: SIG_DFL is a disposition every one of these signals may
        // have, and nothing in this process handles them.
        unsafe { libc::signal(signal, libc::SIG_DFL) };
    }
}

/// `N` ports free on `address`, each another: every one is held until all
/// are picked, so the kernel cannot give one just let go again.
fn free<const N: usize>(address: IpAddr) -> [u16; N] {
    let held = [(); N].map(|()| std::net::TcpListener::bind(SocketAddr::new(address, 0)).unwrap());
    held.map(|listener| listener.local_addr().unwrap().port())
}

async fn refused(at: SocketAddr, host: &PrivateKey, known: &PrivateKey) -> (String, Option<u32>) {
    let mut handle = client::connect(
        Arc::new(client::Config::default()),
        at,
        Client(host.public_key().clone()),
    )
    .await
    .unwrap();
    let signed = handle
        .authenticate_publickey(
            "anyone",
            PrivateKeyWithHashAlg::new(Arc::new(known.clone()), None),
        )
        .await
        .unwrap();
    assert!(signed.success());
    let mut channel = handle.channel_open_session().await.unwrap();
    channel.exec(true, "true").await.unwrap();
    let mut errors = Vec::new();
    let mut status = None;
    while let Some(message) = channel.wait().await {
        match message {
            ChannelMsg::ExtendedData { data, .. } => errors.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    (String::from_utf8(errors).unwrap(), status)
}

#[tokio::test]
async fn reaches_init_through_the_worker_the_machine_is_on() {
    signals_at_their_defaults();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("inside");
    std::fs::create_dir(&root).unwrap();
    let address = IpAddr::V4(loopback());
    let on_worker = IpAddr::V4(loopback());
    worker::start(on_worker, root.clone()).await;

    let [port, paused, silent, gone] = free(address);
    let host = key(1);
    let known = key(2);
    let config = directory.path().join("ingress.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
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
    let state = directory.path().join("state.toml");
    std::fs::write(
        &state,
        format!(
            r#"
            [[ranges]]
            name = "ports"
            use = "ports"
            blocks = ["{address}/32"]
            held = [{{ address = "{address}", by = "ingress-0" }}]

            [[workers]]
            name = "worker-0"
            at = "{on_worker}"

            [[machines]]
            id = "m1"
            on = "worker-0"
            phase = "running"

            [[machines]]
            id = "paused"
            on = "worker-0"
            phase = "running"

            [[machines]]
            id = "silent"
            on = "worker-0"
            phase = "running"

            [[machines]]
            id = "gone"
            on = "worker-0"
            phase = "running"

            [[gateways]]
            id = "to-paused"
            address = "{address}"
            port = {paused}
            to = "paused"
            host-key = """{host}"""
            keys = [{{ id = "known", key = "{known}" }}]

            [[gateways]]
            id = "to-silent"
            address = "{address}"
            port = {silent}
            to = "silent"
            host-key = """{host}"""
            keys = [{{ id = "known", key = "{known}" }}]

            [[gateways]]
            id = "to-gone"
            address = "{address}"
            port = {gone}
            to = "gone"
            host-key = """{host}"""
            keys = [{{ id = "known", key = "{known}" }}]

            [[gateways]]
            id = "through-reach"
            address = "{address}"
            port = {port}
            to = "m1"
            host-key = """{host}"""
            keys = [{{ id = "known", key = "{known}" }}]
            "#,
            host = host.to_openssh(LineEnding::LF).unwrap().as_str(),
            known = known.public_key().to_openssh().unwrap(),
        ),
    )
    .unwrap();
    let running = Running::start(
        env!("CARGO_BIN_EXE_virtax-ingress"),
        &[
            "--config",
            config.to_str().unwrap(),
            "--state",
            state.to_str().unwrap(),
        ],
    );
    let at = SocketAddr::new(address, port);
    for _ in 0..100 {
        if TcpStream::connect(at).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let mut handle = client::connect(
        Arc::new(client::Config::default()),
        at,
        Client(host.public_key().clone()),
    )
    .await
    .unwrap();
    let signed = handle
        .authenticate_publickey(
            "anyone",
            PrivateKeyWithHashAlg::new(Arc::new(known.clone()), None),
        )
        .await
        .unwrap();
    assert!(signed.success());

    let (output, status) = run(&handle, "echo hi; printf %s \"$USER\" >&2; exit 3").await;
    assert_eq!(output, b"hi\n");
    assert_eq!(status, Some(3));
    let (output, _) = run(&handle, "printf %s \"$VIRTAX_TRY_KEPT\"").await;
    assert_eq!(
        output, b"kept",
        "init is told to keep a command a person runs over SSH"
    );
    let mut channel = handle.channel_open_session().await.unwrap();
    channel.exec(true, "tr a-z A-Z").await.unwrap();
    channel.data(&b"typed in"[..]).await.unwrap();
    channel.eof().await.unwrap();
    let mut output = Vec::new();
    let mut status = None;
    while let Some(message) = channel.wait().await {
        match message {
            ChannelMsg::Data { data } => output.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
            ChannelMsg::Close => break,
            _ => {}
        }
    }
    assert_eq!(output, b"TYPED IN");
    assert_eq!(status, Some(0));
    let asked = forget_asked(&root, 3).await;
    assert_eq!(asked.len(), 3, "init is told each end was had: {asked:?}");
    assert!(
        asked
            .iter()
            .all(|name| name.starts_with("gw-") && name.len() == 35),
        "{asked:?}"
    );
    assert_eq!(
        asked.iter().collect::<std::collections::HashSet<_>>().len(),
        3,
        "each command's own name"
    );

    // An init from before forget is asked once, and then no more.
    std::fs::write(root.join(worker::BEFORE_FORGET), b"").unwrap();
    let older = client::connect(
        Arc::new(client::Config::default()),
        at,
        Client(host.public_key().clone()),
    )
    .await
    .unwrap();
    let mut older = older;
    assert!(
        older
            .authenticate_publickey(
                "anyone",
                PrivateKeyWithHashAlg::new(Arc::new(known.clone()), None),
            )
            .await
            .unwrap()
            .success()
    );
    for _ in 0..3 {
        let (output, status) = run(&older, "echo older").await;
        assert_eq!(output, b"older\n");
        assert_eq!(status, Some(0));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = forget_asked(&root, 4).await;
    assert_eq!(
        asked.get(3..).unwrap_or_default(),
        ["unknown"],
        "asked once of an init that does not know it: {asked:?}"
    );
    std::fs::remove_file(root.join(worker::BEFORE_FORGET)).unwrap();
    drop(older);

    // A busy command on a terminal whose session ends is hung up through the
    // worker's call: the call is held until the hang-up is on its way.
    for _ in 0..5 {
        let busy = signed_in(at, &host, &known).await;
        let mut channel = busy.channel_open_session().await.unwrap();
        channel
            .request_pty(true, "xterm", 80, 24, 0, 0, &[])
            .await
            .unwrap();
        channel
            .exec(
                true,
                "echo pid=$$; while :; do echo busy; sleep 0.005; done",
            )
            .await
            .unwrap();
        let pid = said_pid(&mut channel).await;
        busy.disconnect(russh::Disconnect::ByApplication, "", "")
            .await
            .unwrap();
        drop(channel);
        drop(busy);
        let mut runs = true;
        for _ in 0..100 {
            runs = std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                stat.rsplit(')')
                    .next()
                    .is_some_and(|rest| !rest.trim_start().starts_with('Z'))
            });
            if !runs {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(!runs, "the busy command {pid} was hung up");
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        forget_asked(&root, 5).await.len(),
        4,
        "a command hung up is not forgotten for a person who never had its end"
    );

    let socket = directory.path().join("inside.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        let (mut inside, _) = listener.accept().await.unwrap();
        inside.write_all(b"from inside").await.unwrap();
    });
    let channel = handle
        .channel_open_direct_streamlocal(socket.to_str().unwrap())
        .await
        .expect("init through the worker says it makes forwards as the session's user");
    let mut forwarded = channel.into_stream();
    let mut heard = [0; 11];
    forwarded.read_exact(&mut heard).await.unwrap();
    assert_eq!(&heard, b"from inside");

    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let mut file = sftp.create("/notes/hello.txt").await.unwrap();
    file.write_all(b"hello through reach").await.unwrap();
    file.shutdown().await.unwrap();
    drop(file);
    assert_eq!(
        std::fs::read(root.join("notes/hello.txt")).unwrap(),
        b"hello through reach"
    );
    let mut asked = russh_sftp::protocol::FileAttributes::empty();
    asked.permissions = Some(0o600);
    sftp.set_metadata("/notes/hello.txt", asked)
        .await
        .expect("init's set through the worker changes the file");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(root.join("notes/hello.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o600
    );
    std::fs::write(root.join("inside.txt"), b"made inside").unwrap();
    let mut file = sftp.open("/inside.txt").await.unwrap();
    let mut read = Vec::new();
    file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, b"made inside");
    drop(file);
    let listed: Vec<String> = sftp
        .read_dir("/notes")
        .await
        .unwrap()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(listed, ["hello.txt"]);
    assert!(sftp.metadata("/nothing-here").await.is_err());
    // A file fetched is the one opened, through the worker as well: a file
    // renamed over its path between two pieces changes nothing of it.
    std::fs::write(root.join("state"), vec![b'A'; 3 << 20]).unwrap();
    let mut file = sftp.open("/state").await.unwrap();
    let mut piece = vec![0u8; 1 << 15];
    file.read_exact(&mut piece).await.unwrap();
    std::fs::write(root.join("state.new"), vec![b'B'; 1 << 20]).unwrap();
    std::fs::rename(root.join("state.new"), root.join("state")).unwrap();
    file.seek(std::io::SeekFrom::Start(2 << 20)).await.unwrap();
    file.read_exact(&mut piece).await.unwrap();
    assert!(
        piece.iter().all(|byte| *byte == b'A'),
        "the piece after the rename is of the file opened"
    );
    drop(file);
    drop(sftp);

    // An init that holds as many files as it may refuses one more, and the
    // client is told so: the file is never read at its path instead, and the
    // session opens files again once init can hold them.
    std::fs::write(root.join(worker::ALL_HELD), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let all_held = sftp.open("/inside.txt").await.err().expect("refused");
    assert!(
        all_held.to_string().contains("Too many open files"),
        "{all_held}"
    );
    std::fs::remove_file(root.join(worker::ALL_HELD)).unwrap();
    std::fs::write(root.join("state"), vec![b'A'; 3 << 20]).unwrap();
    let mut file = sftp.open("/state").await.unwrap();
    file.read_exact(&mut piece).await.unwrap();
    std::fs::write(root.join("state.new"), vec![b'B'; 1 << 20]).unwrap();
    std::fs::rename(root.join("state.new"), root.join("state")).unwrap();
    file.seek(std::io::SeekFrom::Start(2 << 20)).await.unwrap();
    file.read_exact(&mut piece).await.unwrap();
    assert!(
        piece.iter().all(|byte| *byte == b'A'),
        "held, not read at its path"
    );
    drop(file);
    drop(sftp);

    // A piece answered for another offset than the one asked fails the read:
    // it is never handed to the client as the piece it asked for.
    std::fs::write(root.join(worker::OTHER_OFFSET), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let mut file = sftp.open("/inside.txt").await.unwrap();
    let mut read = Vec::new();
    assert!(
        file.read_to_end(&mut read).await.is_err(),
        "a piece of another offset is a failure: {read:?}"
    );
    drop(file);
    drop(sftp);
    std::fs::remove_file(root.join(worker::OTHER_OFFSET)).unwrap();

    // A listing cut short is a failure, at the READDIR it is found at and at
    // every one after: never an end, and no name told twice.
    let listed = root.join("listed");
    std::fs::create_dir(&listed).unwrap();
    for n in 0..300 {
        std::fs::write(listed.join(format!("f{n}")), b"").unwrap();
    }
    std::fs::write(root.join(worker::CUT_LISTING), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let raw = russh_sftp::client::RawSftpSession::new(channel.into_stream());
    raw.init().await.unwrap();
    let listing = raw.opendir("/listed").await.unwrap().handle;
    let mut names = std::collections::BTreeSet::new();
    let failed = loop {
        match raw.readdir(listing.clone()).await {
            Ok(answer) => {
                for file in answer.files {
                    assert!(
                        names.insert(file.filename.as_bytes().to_vec()),
                        "told twice"
                    );
                }
            }
            Err(error) => break error,
        }
    };
    let not_an_end = |error: &russh_sftp::client::error::Error| {
        !matches!(
            error,
            russh_sftp::client::error::Error::Status(status)
                if status.status_code == russh_sftp::protocol::StatusCode::Eof
        )
    };
    assert!(not_an_end(&failed), "a cut is a failure: {failed}");
    assert!(
        names.len() <= worker::LISTED_BEFORE_THE_CUT,
        "{}",
        names.len()
    );
    let again = raw
        .readdir(listing.clone())
        .await
        .expect_err("still failed");
    assert!(not_an_end(&again), "and still one after: {again}");
    drop(raw);
    std::fs::remove_file(root.join(worker::CUT_LISTING)).unwrap();

    // An entry larger than any a directory can have is refused before it is
    // kept: the listing fails there, and is never taken for its end.
    std::fs::write(root.join(worker::HUGE_ENTRY), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let raw = russh_sftp::client::RawSftpSession::new(channel.into_stream());
    raw.init().await.unwrap();
    let listing = raw.opendir("/listed").await.unwrap().handle;
    let mut listed = 0;
    let failed = loop {
        match raw.readdir(listing.clone()).await {
            Ok(answer) => {
                assert!(
                    answer
                        .files
                        .iter()
                        .all(|file| file.filename.len() < 1 << 10),
                    "the huge entry is never handed on"
                );
                listed += answer.files.len();
            }
            Err(error) => break error,
        }
    };
    assert!(not_an_end(&failed), "a huge entry is a failure: {failed}");
    assert!(listed <= 300, "{listed}");
    drop(raw);
    std::fs::remove_file(root.join(worker::HUGE_ENTRY)).unwrap();

    // A READDIR's whole listing, by RawSftpSession, names counted and none
    // twice; how it ended.
    async fn listed_names(
        handle: &russh::client::Handle<Client>,
        path: &str,
    ) -> (usize, russh_sftp::client::error::Error) {
        let channel = handle.channel_open_session().await.unwrap();
        channel.request_subsystem(true, "sftp").await.unwrap();
        let raw = russh_sftp::client::RawSftpSession::new(channel.into_stream());
        raw.init().await.unwrap();
        let listing = raw.opendir(path).await.unwrap().handle;
        let mut names = std::collections::BTreeSet::new();
        loop {
            match raw.readdir(listing.clone()).await {
                Ok(answer) => {
                    for file in answer.files {
                        assert!(
                            names.insert(file.filename.as_bytes().to_vec()),
                            "told twice"
                        );
                    }
                }
                Err(error) => return (names.len(), error),
            }
        }
    }

    // A page with more entries than were asked is refused before it is kept.
    std::fs::write(root.join(worker::MORE_THAN_ASKED), b"").unwrap();
    let (_, failed) = listed_names(&handle, "/listed").await;
    assert!(
        not_an_end(&failed),
        "a page past what was asked is a failure: {failed}"
    );
    std::fs::remove_file(root.join(worker::MORE_THAN_ASKED)).unwrap();

    // Under an init from before Browse, a directory is listed whole with
    // List, as before: every name once, then its end.
    std::fs::write(root.join(worker::BEFORE_BROWSE), b"").unwrap();
    let (names, ended) = listed_names(&handle, "/listed").await;
    assert!(!not_an_end(&ended), "{ended}");
    assert_eq!(names, 300);
    std::fs::remove_file(root.join(worker::BEFORE_BROWSE)).unwrap();
    let (names, ended) = listed_names(&handle, "/listed").await;
    assert!(!not_an_end(&ended), "and browsed whole: {ended}");
    assert_eq!(names, 300);

    // Listings held open, each read once and then left, keep nothing of
    // their directories in the ingress but the page each was given: init
    // sends nothing that was not asked.
    const HELD: usize = 32;
    let large = root.join("large");
    std::fs::create_dir(&large).unwrap();
    for n in 0..20_000 {
        std::fs::write(large.join(format!("{n:0>8}")), b"").unwrap();
    }
    let ingress = running.id().unwrap();
    let resident = || {
        let status = std::fs::read_to_string(format!("/proc/{ingress}/status")).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|rest| {
                rest.trim()
                    .trim_end_matches("kB")
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .unwrap()
            * 1024
    };
    let before = resident();
    let mut held = Vec::new();
    for _ in 0..HELD {
        let channel = handle.channel_open_session().await.unwrap();
        channel.request_subsystem(true, "sftp").await.unwrap();
        let raw = russh_sftp::client::RawSftpSession::new(channel.into_stream());
        raw.init().await.unwrap();
        let listing = raw.opendir("/large").await.unwrap().handle;
        let page = raw.readdir(listing.clone()).await.unwrap();
        assert_eq!(page.files.len(), 100);
        held.push((raw, listing));
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let rose = resident().saturating_sub(before);
    assert!(
        rose < (HELD as u64) * (256 << 10),
        "{HELD} listings held rose the ingress by {} KiB",
        rose >> 10
    );
    drop(held);

    // A read answered with more than was asked fails: what comes past the
    // length asked is never kept, nor handed to the client.
    std::fs::write(root.join(worker::BEFORE_OPEN), b"").unwrap();
    std::fs::write(root.join(worker::MORE_THAN_ASKED), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let mut file = sftp.open("/inside.txt").await.unwrap();
    let mut read = Vec::new();
    let fetched = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        file.read_to_end(&mut read),
    )
    .await
    .expect("the read ends: more than was asked is never handed on, and asked past again");
    assert!(
        fetched.is_err(),
        "more than was asked is a failure: {} bytes",
        read.len()
    );
    drop(file);
    assert!(
        sftp.open_with_flags("/inside.txt", russh_sftp::protocol::OpenFlags::WRITE)
            .await
            .is_err(),
        "a file opened for writing whole is refused as well"
    );
    drop(sftp);
    std::fs::remove_file(root.join(worker::MORE_THAN_ASKED)).unwrap();
    std::fs::remove_file(root.join(worker::BEFORE_OPEN)).unwrap();

    // Under an init from before `Open`, a session reads its files at their
    // path, as before: they are read all the same.
    std::fs::write(root.join(worker::BEFORE_OPEN), b"").unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let mut file = sftp.open("/inside.txt").await.unwrap();
    let mut read = Vec::new();
    file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, b"made inside");
    drop(file);
    drop(sftp);
    std::fs::remove_file(root.join(worker::BEFORE_OPEN)).unwrap();

    let inside = TcpListener::bind(SocketAddr::new(on_worker, 0))
        .await
        .unwrap();
    let served = inside.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = inside.accept().await.unwrap();
        let mut asked = [0; 4];
        socket.read_exact(&mut asked).await.unwrap();
        socket.write_all(b"pong").await.unwrap();
    });
    let channel = handle
        .channel_open_direct_tcpip(
            served.ip().to_string(),
            u32::from(served.port()),
            "127.0.0.1",
            1,
        )
        .await
        .unwrap();
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await.unwrap();
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"pong");

    // A connection inside that breaks while it is forwarded is cut on the SSH
    // side too: what came arrives, then the channel closes with no EOF,
    // never the end that a whole one has.
    let breaking = TcpListener::bind(SocketAddr::new(on_worker, 0))
        .await
        .unwrap();
    let breaks = breaking.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = breaking.accept().await.unwrap();
        socket.write_all(b"part").await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        socket.set_zero_linger().unwrap();
        drop(socket);
    });
    let mut broken = handle
        .channel_open_direct_tcpip(
            breaks.ip().to_string(),
            u32::from(breaks.port()),
            "127.0.0.1",
            1,
        )
        .await
        .unwrap();
    let mut came = Vec::new();
    let mut eof = false;
    let closed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match broken.wait().await {
                Some(russh::ChannelMsg::Data { data }) => came.extend_from_slice(&data),
                Some(russh::ChannelMsg::Eof) => eof = true,
                Some(russh::ChannelMsg::Close) | None => return,
                Some(_) => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the broken connection's channel is closed");
    assert_eq!(came, b"part");
    assert!(
        !eof,
        "a connection that broke inside is closed without an EOF"
    );

    let closed = std::net::TcpListener::bind(SocketAddr::new(on_worker, 0))
        .unwrap()
        .local_addr()
        .unwrap();
    assert!(
        handle
            .channel_open_direct_tcpip(
                closed.ip().to_string(),
                u32::from(closed.port()),
                "127.0.0.1",
                1
            )
            .await
            .is_err()
    );

    drop(stream);
    drop(handle);

    let (said, status) = refused(SocketAddr::new(address, paused), &host, &known).await;
    assert_eq!(said, "the machine cannot do this in the phase it is in\r\n");
    assert_eq!(status, Some(1));
    let (said, _) = refused(SocketAddr::new(address, silent), &host, &known).await;
    assert_eq!(said, "nothing inside the machine answers\r\n");
    let (said, _) = refused(SocketAddr::new(address, gone), &host, &known).await;
    assert_eq!(
        said,
        "the machine is not on the worker it should be on; try again\r\n"
    );
    assert!(running.stop().await.success());
}

/// A directory of so many names listed through sftp on the Reach path (the
/// gateway's init behind a fake worker): the time to its last name and the
/// rise of the ingress's peak memory, for each size.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure, run by hand"]
async fn bench_a_listing_through_reach() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("inside");
    std::fs::create_dir(&root).unwrap();
    let address = IpAddr::V4(loopback());
    let on_worker = IpAddr::V4(loopback());
    worker::start(on_worker, root.clone()).await;
    let [port] = free(address);
    let host = key(1);
    let known = key(2);
    let config = directory.path().join("ingress.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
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
    let state = directory.path().join("state.toml");
    std::fs::write(
        &state,
        format!(
            r#"
            [[ranges]]
            name = "ports"
            use = "ports"
            blocks = ["{address}/32"]
            held = [{{ address = "{address}", by = "ingress-0" }}]

            [[workers]]
            name = "worker-0"
            at = "{on_worker}"

            [[machines]]
            id = "m1"
            on = "worker-0"
            phase = "running"

            [[gateways]]
            id = "through-reach"
            address = "{address}"
            port = {port}
            to = "m1"
            host-key = """{host}"""
            keys = [{{ id = "known", key = "{known}" }}]
            "#,
            host = host.to_openssh(LineEnding::LF).unwrap().as_str(),
            known = known.public_key().to_openssh().unwrap(),
        ),
    )
    .unwrap();
    let running = Running::start(
        env!("CARGO_BIN_EXE_virtax-ingress"),
        &[
            "--config",
            config.to_str().unwrap(),
            "--state",
            state.to_str().unwrap(),
        ],
    );
    let at = SocketAddr::new(address, port);
    for _ in 0..100 {
        if TcpStream::connect(at).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut handle = client::connect(
        Arc::new(client::Config::default()),
        at,
        Client(host.public_key().clone()),
    )
    .await
    .unwrap();
    let signed = handle
        .authenticate_publickey(
            "anyone",
            PrivateKeyWithHashAlg::new(Arc::new(known.clone()), None),
        )
        .await
        .unwrap();
    assert!(signed.success());
    let ingress = running.id().unwrap();
    let peak = || {
        let status = std::fs::read_to_string(format!("/proc/{ingress}/status")).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .and_then(|rest| {
                rest.trim()
                    .trim_end_matches("kB")
                    .trim()
                    .parse::<f64>()
                    .ok()
            })
            .unwrap()
            / 1024.0
    };
    for names in [1_000u32, 100_000, 1_000_000] {
        let listed = root.join(format!("d{names}"));
        std::fs::create_dir(&listed).unwrap();
        for n in 0..names {
            std::fs::File::create(listed.join(format!("file-{n:07}"))).unwrap();
        }
        let channel = handle.channel_open_session().await.unwrap();
        channel.request_subsystem(true, "sftp").await.unwrap();
        let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
            .await
            .unwrap();
        sftp.set_timeout(3600);
        tokio::time::sleep(Duration::from_millis(500)).await;
        std::fs::write(format!("/proc/{ingress}/clear_refs"), "5").unwrap();
        let before = peak();
        let started = std::time::Instant::now();
        let count = sftp.read_dir(format!("/d{names}")).await.unwrap().count();
        let took = started.elapsed();
        assert_eq!(count, names as usize);
        println!(
            "BENCH reach sftp-listing names={names} took={took:?} peak-rise={:.0}MiB",
            peak() - before
        );
        drop(sftp);
        std::fs::remove_dir_all(&listed).unwrap();
    }
    drop(handle);
    assert!(running.stop().await.success());
}

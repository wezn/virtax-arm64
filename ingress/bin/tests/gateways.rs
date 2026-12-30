#![allow(clippy::unwrap_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use russh::client::{self, Handle};
use russh::keys::ssh_key::LineEnding;
use russh::keys::ssh_key::private::{Ed25519Keypair, KeypairData};
use russh::keys::{PrivateKey, PrivateKeyWithHashAlg};
use russh::{ChannelMsg, Disconnect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use virtax_program::testing::{Running, loopback};

#[path = "gateways/moving.rs"]
mod moving;

#[path = "gateways/bench.rs"]
mod bench;

#[path = "gateways/ending.rs"]
mod ending;

#[path = "gateways/signing_in.rs"]
mod signing_in;

fn key(seed: u8) -> PrivateKey {
    PrivateKey::new(
        KeypairData::Ed25519(Ed25519Keypair::from_seed(&[seed; 32])),
        "",
    )
    .unwrap()
}

fn public(key: &PrivateKey) -> String {
    key.public_key().to_openssh().unwrap()
}

/// Held while a port is picked and while the ingress is started: a process
/// being started holds a copy of every socket the tests have open until it
/// runs the ingress, and a picked port's copy would keep it from the ingress.
static PICKING: Mutex<()> = Mutex::new(());

fn picking() -> MutexGuard<'static, ()> {
    PICKING.lock().unwrap_or_else(PoisonError::into_inner)
}

fn free_port(address: IpAddr) -> u16 {
    free_ports::<1>(address)[0]
}

/// `N` ports free on `address`, each another: every one is held until all
/// are picked, so the kernel cannot give one just let go again.
fn free_ports<const N: usize>(address: IpAddr) -> [u16; N] {
    let _picking = picking();
    let held = [(); N].map(|()| std::net::TcpListener::bind(SocketAddr::new(address, 0)).unwrap());
    held.map(|listener| listener.local_addr().unwrap().port())
}

/// A loopback address of each test's own: the ports one test picks and lets
/// go before its ingress takes them are never another test's on the same
/// address, so no test's client reaches another test's gateway.
fn own_address() -> IpAddr {
    static STARTED: AtomicU32 = AtomicU32::new(1);
    let [_, b, c, _] = loopback().octets();
    let [d, ..] = STARTED.fetch_add(1, Ordering::Relaxed).to_le_bytes();
    IpAddr::V4(Ipv4Addr::new(127, b, c, d.max(1)))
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

struct Gateways {
    running: Running,
    _directory: tempfile::TempDir,
    root: PathBuf,
    state: PathBuf,
    address: IpAddr,
    open: u16,
    elsewhere: u16,
    asleep: u16,
    nowhere: u16,
    host: PrivateKey,
    known: PrivateKey,
    only_ops: PrivateKey,
}

impl Gateways {
    async fn start() -> Self {
        signals_at_their_defaults();
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("inside");
        std::fs::create_dir(&root).unwrap();
        let address = own_address();
        let [open, elsewhere, asleep, nowhere] = free_ports(address);
        let host = key(1);
        let known = key(2);
        let only_ops = key(3);
        let host_key = host.to_openssh(LineEnding::LF).unwrap().to_string();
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
        let keys = format!(
            r#"[{{ id = "known", key = "{}" }}, {{ id = "ops", key = "{}", users = ["ops"] }}]"#,
            public(&known),
            public(&only_ops)
        );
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

                [[machines]]
                id = "m1"
                on = "worker-0"
                phase = "running"

                [[machines]]
                id = "m2"
                on = "worker-0"
                phase = "hibernated"

                [[gateways]]
                id = "open"
                address = "{address}"
                port = {open}
                to = "m1"
                host-key = """{host_key}"""
                keys = {keys}

                [[gateways]]
                id = "elsewhere"
                address = "{address}"
                port = {elsewhere}
                to = "m1"
                from = ["192.0.2.0/24"]
                host-key = """{host_key}"""
                keys = {keys}

                [[gateways]]
                id = "asleep"
                address = "{address}"
                port = {asleep}
                to = "m2"
                host-key = """{host_key}"""
                keys = {keys}

                [[gateways]]
                id = "nowhere"
                address = "{address}"
                port = {nowhere}
                host-key = """{host_key}"""
                keys = {keys}
                "#
            ),
        )
        .unwrap();
        let running = {
            let _picking = picking();
            Running::start(
                env!("CARGO_BIN_EXE_virtax-ingress"),
                &[
                    "--config",
                    config.to_str().unwrap(),
                    "--state",
                    state.to_str().unwrap(),
                    "--fake-init",
                    root.to_str().unwrap(),
                ],
            )
        };
        let gateways = Self {
            running,
            _directory: directory,
            root,
            state,
            address,
            open,
            elsewhere,
            asleep,
            nowhere,
            host,
            known,
            only_ops,
        };
        for port in [open, elsewhere, asleep, nowhere] {
            gateways.answering(port).await;
        }
        gateways
    }

    async fn answering(&self, port: u16) {
        for _ in 0..100 {
            if TcpStream::connect(SocketAddr::new(self.address, port))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("nothing answers on port {port}");
    }

    async fn connect(&self, port: u16) -> (Handle<Client>, Heard) {
        let (client, heard) = Client::new(self.host.public_key().clone());
        let handle = client::connect(
            Arc::new(client::Config::default()),
            SocketAddr::new(self.address, port),
            client,
        )
        .await
        .unwrap();
        (handle, heard)
    }

    async fn sign_in(
        &self,
        port: u16,
        user: &str,
        key: &PrivateKey,
    ) -> Option<(Handle<Client>, Heard)> {
        let (mut handle, heard) = self.connect(port).await;
        let signed = handle
            .authenticate_publickey(
                user,
                PrivateKeyWithHashAlg::new(Arc::new(key.clone()), None),
            )
            .await
            .unwrap();
        signed.success().then_some((handle, heard))
    }

    async fn stop(self) {
        assert!(self.running.stop().await.success());
    }
}

struct Heard {
    disconnected: oneshot::Receiver<String>,
    forwarded: mpsc::Receiver<russh::Channel<client::Msg>>,
    /// The window the gateway granted each channel the client opened.
    granted: mpsc::UnboundedReceiver<u32>,
    /// Each agent connection the gateway opened to the client.
    agents: mpsc::UnboundedReceiver<()>,
}

struct Client {
    host: russh::keys::PublicKey,
    disconnected: Option<oneshot::Sender<String>>,
    forwarded: mpsc::Sender<russh::Channel<client::Msg>>,
    granted: mpsc::UnboundedSender<u32>,
    agents: mpsc::UnboundedSender<()>,
}

impl Client {
    fn new(host: russh::keys::PublicKey) -> (Self, Heard) {
        let (told, disconnected) = oneshot::channel();
        let (forward, forwarded) = mpsc::channel(4);
        let (grant, granted) = mpsc::unbounded_channel();
        let (agent, agents) = mpsc::unbounded_channel();
        (
            Self {
                host,
                disconnected: Some(told),
                forwarded: forward,
                granted: grant,
                agents: agent,
            },
            Heard {
                disconnected,
                forwarded,
                granted,
                agents,
            },
        )
    }
}

impl client::Handler for Client {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(match key {
            russh::keys::PublicKeyOrCertificate::PublicKey { key, .. } => {
                key.key_data() == self.host.key_data()
            }
            russh::keys::PublicKeyOrCertificate::Certificate(_) => false,
        })
    }

    async fn channel_open_confirmation(
        &mut self,
        _id: russh::ChannelId,
        _max_packet_size: u32,
        window_size: u32,
        _session: &mut client::Session,
    ) -> Result<(), Self::Error> {
        let _ = self.granted.send(window_size);
        Ok(())
    }

    async fn disconnected(
        &mut self,
        reason: client::DisconnectReason<Self::Error>,
    ) -> Result<(), Self::Error> {
        if let client::DisconnectReason::ReceivedDisconnect(info) = reason
            && let Some(told) = self.disconnected.take()
        {
            let _ = told.send(info.message);
        }
        Ok(())
    }

    async fn server_channel_open_agent_forward(
        &mut self,
        _channel: russh::Channel<client::Msg>,
        reply: client::ChannelOpenHandle,
        _session: &mut client::Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        let _ = self.agents.send(());
        Ok(())
    }

    async fn server_channel_open_forwarded_streamlocal(
        &mut self,
        channel: russh::Channel<client::Msg>,
        _socket_path: &str,
        reply: client::ChannelOpenHandle,
        _session: &mut client::Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        let _ = self.forwarded.send(channel).await;
        Ok(())
    }

    async fn server_channel_open_forwarded_tcpip(
        &mut self,
        channel: russh::Channel<client::Msg>,
        _connected_address: &str,
        _connected_port: u32,
        _originator_address: &str,
        _originator_port: u32,
        reply: client::ChannelOpenHandle,
        _session: &mut client::Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        let _ = self.forwarded.send(channel).await;
        Ok(())
    }
}

async fn run(handle: &Handle<Client>, command: &str) -> (Vec<u8>, Option<u32>) {
    run_with(handle, command, false).await
}

async fn run_with(handle: &Handle<Client>, command: &str, agent: bool) -> (Vec<u8>, Option<u32>) {
    let mut channel = handle.channel_open_session().await.unwrap();
    if agent {
        channel.agent_forward(true).await.unwrap();
    }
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

#[tokio::test]
async fn signs_in_with_a_key_and_runs_a_command_with_its_exit_status() {
    let gateways = Gateways::start().await;
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (output, status) = run(&handle, "echo hi; exit 3").await;
    assert_eq!(output, b"hi\n");
    assert_eq!(status, Some(3));
    let (output, status) = run(&handle, "printf %s \"$USER\"").await;
    assert_eq!(output, b"anyone");
    assert_eq!(status, Some(0));
    drop(handle);
    gateways.stop().await;
}

/// A channel a client opens may carry 16 MiB before the gateway grants more:
/// at russh's own 2 MiB an upload over the internet carried a third of what a
/// download did. Sessions and forwarded ports take the same window.
#[tokio::test]
async fn grants_each_channel_a_window_of_16_mib() {
    let gateways = Gateways::start().await;
    let (handle, mut heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (output, status) = run(&handle, "echo hi").await;
    assert_eq!((output.as_slice(), status), (&b"hi\n"[..], Some(0)));
    assert_eq!(
        heard.granted.try_recv(),
        Ok(16 << 20),
        "the window granted to a session"
    );
    drop(handle);
    gateways.stop().await;
}

#[tokio::test]
async fn refuses_unknown_keys_users_a_key_may_not_be_and_a_gateway_with_no_machine() {
    let gateways = Gateways::start().await;
    assert!(
        gateways
            .sign_in(gateways.open, "anyone", &key(9))
            .await
            .is_none()
    );
    assert!(
        gateways
            .sign_in(gateways.open, "root", &gateways.only_ops)
            .await
            .is_none()
    );
    assert!(
        gateways
            .sign_in(gateways.open, "ops", &gateways.only_ops)
            .await
            .is_some()
    );
    assert!(
        gateways
            .sign_in(gateways.nowhere, "anyone", &gateways.known)
            .await
            .is_none()
    );
    gateways.stop().await;
}

#[tokio::test]
async fn does_not_answer_a_client_from_elsewhere() {
    let gateways = Gateways::start().await;
    let mut socket = TcpStream::connect(SocketAddr::new(gateways.address, gateways.elsewhere))
        .await
        .unwrap();
    let mut said = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut said)).await;
    assert!(matches!(read, Ok(Ok(0)) | Ok(Err(_))), "{read:?}");
    assert!(said.is_empty());
    gateways.stop().await;
}

#[tokio::test]
async fn tells_the_client_its_machine_is_not_running() {
    let gateways = Gateways::start().await;
    let (mut handle, heard) = gateways.connect(gateways.asleep).await;
    let _ = handle
        .authenticate_publickey(
            "anyone",
            PrivateKeyWithHashAlg::new(Arc::new(gateways.known.clone()), None),
        )
        .await;
    let told = tokio::time::timeout(Duration::from_secs(5), heard.disconnected)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(told, "the machine m2 is hibernated");
    let _ = handle.disconnect(Disconnect::ByApplication, "", "").await;
    gateways.stop().await;
}

#[tokio::test]
async fn puts_and_gets_a_file_with_sftp() {
    let gateways = Gateways::start().await;
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let channel = handle.channel_open_session().await.unwrap();
    channel.request_subsystem(true, "sftp").await.unwrap();
    let sftp = russh_sftp::client::SftpSession::new(channel.into_stream())
        .await
        .unwrap();
    let mut file = sftp.create("/notes/hello.txt").await.unwrap();
    file.write_all(b"hello from outside").await.unwrap();
    file.shutdown().await.unwrap();
    drop(file);
    assert_eq!(
        std::fs::read(gateways.root.join("notes/hello.txt")).unwrap(),
        b"hello from outside"
    );
    std::fs::write(gateways.root.join("inside.txt"), b"made inside").unwrap();
    let mut file = sftp.open("/inside.txt").await.unwrap();
    let mut read = Vec::new();
    file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, b"made inside");
    drop(file);
    drop(sftp);
    drop(handle);
    gateways.stop().await;
}

#[tokio::test]
async fn forwards_a_port_into_the_machine_and_one_back_out() {
    let gateways = Gateways::start().await;
    let (handle, mut heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();

    let inside = TcpListener::bind(SocketAddr::new(gateways.address, 0))
        .await
        .unwrap();
    let at = inside.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = inside.accept().await.unwrap();
        let mut asked = [0; 4];
        socket.read_exact(&mut asked).await.unwrap();
        socket.write_all(b"pong").await.unwrap();
    });
    let channel = handle
        .channel_open_direct_tcpip(at.ip().to_string(), u32::from(at.port()), "127.0.0.1", 1)
        .await
        .unwrap();
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await.unwrap();
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"pong");

    let back = free_port(gateways.address);
    handle
        .tcpip_forward(gateways.address.to_string(), u32::from(back))
        .await
        .unwrap();
    let mut made = TcpStream::connect(SocketAddr::new(gateways.address, back))
        .await
        .unwrap();
    made.write_all(b"from inside").await.unwrap();
    let forwarded = tokio::time::timeout(Duration::from_secs(5), heard.forwarded.recv())
        .await
        .unwrap()
        .unwrap();
    let mut forwarded = forwarded.into_stream();
    let mut heard_back = [0; 11];
    forwarded.read_exact(&mut heard_back).await.unwrap();
    assert_eq!(&heard_back, b"from inside");

    drop(handle);
    gateways.stop().await;
}

#[tokio::test]
async fn ends_the_connection_when_the_machine_stops() {
    let gateways = Gateways::start().await;
    let (handle, heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (output, _) = run(&handle, "echo still here").await;
    assert_eq!(output, b"still here\n");
    let state = std::fs::read_to_string(&gateways.state).unwrap();
    std::fs::write(
        &gateways.state,
        state.replacen("phase = \"running\"", "phase = \"stopped\"", 1),
    )
    .unwrap();
    let told = tokio::time::timeout(Duration::from_secs(10), heard.disconnected)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(told, "the machine m1 is stopped");
    drop(handle);
    gateways.stop().await;
}

/// Who may reach a gateway is asked of every session for as long as it
/// lasts: a session whose client's address the gateway no longer allows is
/// ended at once, and told why; one whose address it still allows runs on.
#[tokio::test]
async fn ends_a_session_whose_address_the_gateway_no_longer_allows() {
    let gateways = Gateways::start().await;
    let (handle, heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let state = std::fs::read_to_string(&gateways.state).unwrap();
    let own = format!("{}/32", gateways.address);
    std::fs::write(
        &gateways.state,
        state.replacen(
            "to = \"m1\"",
            &format!("to = \"m1\"\nfrom = [\"{own}\"]"),
            1,
        ),
    )
    .unwrap();
    let (output, _) = run(&handle, "echo still here").await;
    assert_eq!(output, b"still here\n", "an address still allowed runs on");
    std::fs::write(
        &gateways.state,
        state.replacen("to = \"m1\"", "to = \"m1\"\nfrom = [\"192.0.2.0/24\"]", 1),
    )
    .unwrap();
    let told = tokio::time::timeout(Duration::from_secs(10), heard.disconnected)
        .await
        .expect("the session is ended at once")
        .unwrap();
    assert_eq!(told, "the gateway no longer allows the client's address");
    drop(handle);
    gateways.stop().await;
}

/// A key taken from the gateway ends the sessions that came in with it.
#[tokio::test]
async fn ends_a_session_whose_key_was_taken_from_the_gateway() {
    let gateways = Gateways::start().await;
    let (handle, heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let state = std::fs::read_to_string(&gateways.state).unwrap();
    let known = format!(
        "{{ id = \"known\", key = \"{}\" }}, ",
        public(&gateways.known)
    );
    assert!(state.contains(&known));
    std::fs::write(&gateways.state, state.replacen(&known, "", 1)).unwrap();
    let told = tokio::time::timeout(Duration::from_secs(10), heard.disconnected)
        .await
        .expect("the session is ended at once")
        .unwrap();
    assert_eq!(told, "the key is no longer one of the gateway's keys");
    drop(handle);
    gateways.stop().await;
}

/// A key whose users are changed to leave out a session's user ends that
/// session, and told why; one whose user it still names runs on.
#[tokio::test]
async fn ends_a_session_whose_user_its_key_may_no_longer_sign_in_as() {
    let gateways = Gateways::start().await;
    let (handle, heard) = gateways
        .sign_in(gateways.open, "ops", &gateways.only_ops)
        .await
        .unwrap();
    let state = std::fs::read_to_string(&gateways.state).unwrap();
    assert!(state.contains("users = [\"ops\"]"));
    std::fs::write(
        &gateways.state,
        state.replacen("users = [\"ops\"]", "users = [\"ops\", \"more\"]", 1),
    )
    .unwrap();
    let (output, _) = run(&handle, "echo still here").await;
    assert_eq!(
        output, b"still here\n",
        "a user the key still names runs on"
    );
    std::fs::write(
        &gateways.state,
        state.replacen("users = [\"ops\"]", "users = [\"deploy\"]", 1),
    )
    .unwrap();
    let told = tokio::time::timeout(Duration::from_secs(10), heard.disconnected)
        .await
        .expect("the session is ended at once")
        .unwrap();
    assert_eq!(told, "the key may no longer sign in as ops");
    drop(handle);
    gateways.stop().await;
}

#[tokio::test]
async fn forwards_the_agent_to_a_socket_only_the_session_user_reaches_at_a_path_nobody_can_guess() {
    let gateways = Gateways::start().await;
    let (handle, mut heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .expect("the known key signs in");
    let script = concat!(
        "echo \"$SSH_AUTH_SOCK\"; ",
        "stat -c %a \"$(dirname \"$SSH_AUTH_SOCK\")\"; ",
        "python3 -c 'import socket, os; socket.socket(socket.AF_UNIX).connect(os.environ[\"SSH_AUTH_SOCK\"])'"
    );
    let (output, status) = run_with(&handle, script, true).await;
    let output = String::from_utf8(output).unwrap();
    assert_eq!(status, Some(0), "{output}");
    let mut lines = output.lines();
    let path = lines.next().unwrap_or_default().to_owned();
    let random = path
        .strip_prefix("/tmp/ssh-")
        .and_then(|rest| rest.strip_suffix("/agent.sock"))
        .unwrap_or_default();
    assert!(
        random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "the socket's directory is named from random bytes: {path}"
    );
    assert_eq!(
        lines.next(),
        Some("700"),
        "its directory is the user's alone"
    );
    tokio::time::timeout(Duration::from_secs(10), heard.agents.recv())
        .await
        .expect("a connection to the socket reaches the client's agent in time")
        .expect("the gateway opens an agent channel");
    let directory = std::path::Path::new(&path)
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_default();
    let mut left = true;
    for _ in 0..100 {
        left = std::fs::symlink_metadata(&directory).is_ok();
        if !left {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!left, "the socket and its directory go with the session");
    gateways.stop().await;
}

async fn pong(inside: tokio::net::UnixListener) {
    let (mut socket, _) = inside.accept().await.unwrap();
    let mut asked = [0; 4];
    socket.read_exact(&mut asked).await.unwrap();
    socket.write_all(b"pong").await.unwrap();
}

#[tokio::test]
async fn forwards_a_socket_into_the_machine_and_one_back_out_as_the_sessions_user() {
    let gateways = Gateways::start().await;
    let (handle, mut heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let sockets = tempfile::tempdir().unwrap();
    let inside = sockets.path().join("inside.sock");
    tokio::spawn(pong(tokio::net::UnixListener::bind(&inside).unwrap()));
    let channel = handle
        .channel_open_direct_streamlocal(inside.to_str().unwrap())
        .await
        .expect("the socket is forwarded into the machine");
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await.unwrap();
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"pong");

    let back = sockets.path().join("back.sock");
    handle
        .streamlocal_forward(back.to_str().unwrap())
        .await
        .expect("a socket is forwarded back");
    let mut made = tokio::net::UnixStream::connect(&back).await.unwrap();
    made.write_all(b"from inside").await.unwrap();
    let forwarded = tokio::time::timeout(Duration::from_secs(5), heard.forwarded.recv())
        .await
        .unwrap()
        .unwrap();
    let mut forwarded = forwarded.into_stream();
    let mut heard_back = [0; 11];
    forwarded.read_exact(&mut heard_back).await.unwrap();
    assert_eq!(&heard_back, b"from inside");
    drop(handle);
    gateways.stop().await;
}

#[tokio::test]
async fn refuses_a_socket_forward_into_a_machine_whose_init_makes_it_as_root_to_a_user_other_than_root()
 {
    let gateways = Gateways::start().await;
    std::fs::write(gateways.root.join(".before-users"), b"").unwrap();
    let sockets = tempfile::tempdir().unwrap();
    let inside = sockets.path().join("inside.sock");
    tokio::spawn(pong(tokio::net::UnixListener::bind(&inside).unwrap()));

    let (anyone, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    assert!(
        anyone
            .channel_open_direct_streamlocal(inside.to_str().unwrap())
            .await
            .is_err(),
        "a socket is not forwarded into the machine"
    );
    assert!(
        anyone
            .streamlocal_forward(sockets.path().join("back.sock").to_str().unwrap())
            .await
            .is_err(),
        "nor one back out"
    );
    let port = TcpListener::bind(SocketAddr::new(gateways.address, 0))
        .await
        .unwrap();
    let at = port.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = port.accept().await.unwrap();
        let mut asked = [0; 4];
        socket.read_exact(&mut asked).await.unwrap();
        socket.write_all(b"pong").await.unwrap();
    });
    let channel = anyone
        .channel_open_direct_tcpip(at.ip().to_string(), u32::from(at.port()), "127.0.0.1", 1)
        .await
        .expect("its ports are forwarded as before");
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await.unwrap();
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"pong");

    let (root, _heard) = gateways
        .sign_in(gateways.open, "root", &gateways.known)
        .await
        .unwrap();
    let channel = root
        .channel_open_direct_streamlocal(inside.to_str().unwrap())
        .await
        .expect("a root session is not affected");
    let mut stream = channel.into_stream();
    stream.write_all(b"ping").await.unwrap();
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"pong");
    drop((anyone, root));
    gateways.stop().await;
}

#[tokio::test]
async fn a_session_into_a_machine_whose_init_makes_no_socket_for_a_user_starts_without_the_agent() {
    let gateways = Gateways::start().await;
    std::fs::write(gateways.root.join(".before-users"), b"").unwrap();
    let (handle, _heard) = gateways
        .sign_in(gateways.open, "anyone", &gateways.known)
        .await
        .unwrap();
    let (output, status) = run_with(&handle, "printf '[%s]' \"$SSH_AUTH_SOCK\"", true).await;
    assert_eq!(status, Some(0), "the session starts");
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "[]",
        "with no agent's socket named"
    );
    drop(handle);
    gateways.stop().await;
}

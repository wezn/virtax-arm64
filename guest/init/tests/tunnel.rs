mod common;

use common::{assets, start};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;
use tonic::transport::Channel;
use virtax_init_proto::init::init_client::InitClient;
use virtax_init_proto::init::{
    AcceptRequest, Chunk, InUse, ListenRequest, NoSuchConnection, NothingListens, Place, Port,
    TunnelRequest, place,
};

fn to_port(port: u16) -> Place {
    Place {
        at: Some(place::At::Port(Port {
            port: u32::from(port),
            address: None,
        })),
    }
}

fn to_socket(path: &std::path::Path) -> Place {
    Place {
        at: Some(place::At::Socket(
            path.to_str().expect("a path in UTF-8").to_owned(),
        )),
    }
}

fn sent(bytes: &[u8]) -> TunnelRequest {
    TunnelRequest {
        to: None,
        sent: Some(Chunk {
            bytes: bytes.to_vec(),
            ended: false,
            cut: false,
        }),
        r#as: None,
        halves: None,
    }
}

/// What a caller that said halves sends to end what it sends.
fn ended() -> TunnelRequest {
    TunnelRequest {
        to: None,
        sent: Some(Chunk {
            bytes: Vec::new(),
            ended: true,
            cut: false,
        }),
        r#as: None,
        halves: None,
    }
}

/// Whether `chunk` says that what the far end sends has ended.
fn is_ended(chunk: &Chunk) -> bool {
    chunk.ended && chunk.bytes.is_empty()
}

async fn tunnel(channel: Channel, to: Place, then: &[&[u8]]) -> Result<Vec<u8>, tonic::Status> {
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to),
        sent: None,
        r#as: None,
        halves: None,
    })
    .await
    .expect("the tunnel takes its request");
    for bytes in then {
        send.send(sent(bytes))
            .await
            .expect("the tunnel takes bytes");
    }
    drop(send);
    let mut answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await?
        .into_inner();
    let mut came = Vec::new();
    while let Some(chunk) = answers.message().await? {
        came.extend_from_slice(&chunk.bytes);
    }
    Ok(came)
}

async fn shout<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(mut stream: S) {
    let mut heard = Vec::new();
    stream
        .read_to_end(&mut heard)
        .await
        .expect("the peer reads until the tunnel's end");
    stream
        .write_all(&heard.to_ascii_uppercase())
        .await
        .expect("the peer answers");
}

#[tokio::test]
async fn a_tunnel_to_a_port_carries_bytes_both_ways_and_ends_when_the_peer_closes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        shout(stream).await;
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let came = tunnel(channel, to_port(port), &[b"hello ", b"there"])
        .await
        .expect("the tunnel works");
    assert_eq!(came, b"HELLO THERE");
    peer.await.expect("the peer ends");
    drop(running);
}

/// Issue 2082: each direction of a tunnel lives until it is closed itself. A
/// service that answers, closes its sending side and reads on still gets all
/// the caller sends after, until the caller ends it.
#[tokio::test]
async fn what_the_caller_sends_after_the_service_closed_its_sending_side_reaches_it() {
    const AFTER: usize = 1 << 20;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        stream.write_all(b"hi").await.expect("the service answers");
        stream
            .shutdown()
            .await
            .expect("the service closes its sending side");
        let mut heard = Vec::new();
        stream
            .read_to_end(&mut heard)
            .await
            .expect("the service reads to the end");
        heard.len()
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to_port(port)),
        sent: None,
        r#as: None,
        halves: Some(true),
    })
    .await
    .expect("the tunnel takes its request");
    let mut answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await
        .expect("the tunnel is made")
        .into_inner();
    let first = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert_eq!(first.bytes, b"hi");
    let told = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert!(is_ended(&told), "told that the service ended: {told:?}");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    for piece in vec![0u8; AFTER].chunks(64 * 1024) {
        if send.send(sent(piece)).await.is_err() {
            break;
        }
    }
    send.send(ended())
        .await
        .expect("the caller ends what it sends");
    let mut rest = Vec::new();
    while let Ok(Some(chunk)) = answers.message().await {
        rest.extend_from_slice(&chunk.bytes);
    }
    assert!(rest.is_empty(), "the service said nothing more: {rest:?}");
    let heard = tokio::time::timeout(std::time::Duration::from_secs(10), service)
        .await
        .expect("the service hears the caller's end")
        .expect("the service ends");
    assert_eq!(
        heard, AFTER,
        "all the caller sent after reached the service"
    );
    drop(running);
}

#[tokio::test]
async fn a_tunnel_to_a_socket_at_a_path_carries_bytes_both_ways() {
    let directory = tempfile::tempdir().expect("a directory for the socket");
    let path = directory.path().join("peer.sock");
    let listener = tokio::net::UnixListener::bind(&path).expect("a socket to listen on");
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        shout(stream).await;
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let came = tunnel(channel, to_socket(&path), &[b"quiet"])
        .await
        .expect("the tunnel works");
    assert_eq!(came, b"QUIET");
    peer.await.expect("the peer ends");
    drop(running);
}

fn nothing_listens(status: &tonic::Status) {
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    let detail: NothingListens =
        virtax_program::failure_detail(status, "virtax.init.NothingListens")
            .expect("the failure names NothingListens");
    assert_eq!(detail, NothingListens {});
}

#[tokio::test]
async fn a_tunnel_to_where_nothing_listens_is_nothing_listens() {
    let free = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    let directory = tempfile::tempdir().expect("a directory without a socket");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let refused = tunnel(channel.clone(), to_port(free), &[])
        .await
        .expect_err("nothing listens on a free port");
    nothing_listens(&refused);
    let missing = tunnel(
        channel.clone(),
        to_socket(&directory.path().join("none.sock")),
        &[],
    )
    .await
    .expect_err("nothing listens at a missing path");
    nothing_listens(&missing);
    let file = directory.path().join("plain");
    std::fs::write(&file, b"not a socket").expect("a plain file");
    let plain = tunnel(channel, to_socket(&file), &[])
        .await
        .expect_err("nothing listens at a plain file");
    nothing_listens(&plain);
    drop(running);
}

async fn accept(
    channel: Channel,
    connection: String,
    then: &[&[u8]],
) -> Result<Vec<u8>, tonic::Status> {
    let (send, receive) = mpsc::channel(16);
    send.send(AcceptRequest {
        connection,
        sent: None,
        halves: None,
    })
    .await
    .expect("the accept takes its request");
    for bytes in then {
        send.send(AcceptRequest {
            connection: String::new(),
            sent: Some(Chunk {
                bytes: bytes.to_vec(),
                ended: false,
                cut: false,
            }),
            halves: None,
        })
        .await
        .expect("the accept takes bytes");
    }
    drop(send);
    let mut answers = InitClient::new(channel)
        .accept(ReceiverStream::new(receive))
        .await?
        .into_inner();
    let mut came = Vec::new();
    while let Some(chunk) = answers.message().await? {
        came.extend_from_slice(&chunk.bytes);
    }
    Ok(came)
}

async fn answer<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(mut stream: S) -> Vec<u8> {
    stream
        .write_all(b"from inside")
        .await
        .expect("the client writes");
    stream.shutdown().await.expect("the client ends its half");
    let mut heard = Vec::new();
    stream
        .read_to_end(&mut heard)
        .await
        .expect("the client reads");
    heard
}

#[tokio::test]
async fn a_listen_on_a_port_says_each_connection_and_accept_carries_it_both_ways() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect("the listen works")
        .into_inner();
    let client = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("the listen takes connections");
    let from = client.local_addr().expect("a local address").to_string();
    let client = tokio::spawn(answer(client));
    let arrived = said
        .message()
        .await
        .expect("the listen says connections")
        .expect("a connection");
    assert_eq!(arrived.from.as_deref(), Some(from.as_str()));
    let came = accept(
        channel.clone(),
        arrived.connection.clone(),
        &[b"from ", b"outside"],
    )
    .await
    .expect("the accept works");
    assert_eq!(came, b"from inside");
    assert_eq!(client.await.expect("the client ends"), b"from outside");
    let again = accept(channel, arrived.connection.clone(), &[])
        .await
        .expect_err("a connection is accepted once");
    assert_eq!(again.code(), Code::NotFound);
    let detail: NoSuchConnection =
        virtax_program::failure_detail(&again, "virtax.init.NoSuchConnection")
            .expect("the failure names NoSuchConnection");
    assert_eq!(detail.connection, arrived.connection);
    drop(running);
}

#[tokio::test]
async fn a_listen_on_a_socket_takes_connections_and_removes_the_socket_when_it_ends() {
    let directory = tempfile::tempdir().expect("a directory for the socket");
    let path = directory.path().join("inside.sock");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(ListenRequest {
            at: Some(to_socket(&path)),
            r#as: Some(me().0.to_string()),
            ..Default::default()
        })
        .await
        .expect("the listen works")
        .into_inner();
    let client = tokio::net::UnixStream::connect(&path)
        .await
        .expect("the socket takes connections");
    let client = tokio::spawn(answer(client));
    let arrived = said
        .message()
        .await
        .expect("the listen says connections")
        .expect("a connection");
    assert_eq!(arrived.from, None);
    let came = accept(channel.clone(), arrived.connection, &[b"hi"])
        .await
        .expect("the accept works");
    assert_eq!(came, b"from inside");
    assert_eq!(client.await.expect("the client ends"), b"hi");
    drop(said);
    for _ in 0..100 {
        if !path.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(!path.exists(), "the socket is gone once the listen ends");
    drop(running);
}

#[tokio::test]
async fn a_listen_where_something_listens_is_in_use() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let port = taken.local_addr().expect("a bound port").port();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let refused = InitClient::new(channel)
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect_err("the port is taken");
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
    let detail: InUse = virtax_program::failure_detail(&refused, "virtax.init.InUse")
        .expect("the failure names InUse");
    assert_eq!(detail, InUse {});
    drop(running);
}

fn listen_for(path: &std::path::Path, user: &str) -> ListenRequest {
    ListenRequest {
        at: Some(to_socket(path)),
        r#for: Some(user.to_owned()),
        r#as: None,
    }
}

fn in_use(status: &tonic::Status) {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    let detail: InUse = virtax_program::failure_detail(status, "virtax.init.InUse")
        .expect("the failure names InUse");
    assert_eq!(detail, InUse {});
}

async fn gone(path: &std::path::Path) -> bool {
    for _ in 0..100 {
        if std::fs::symlink_metadata(path).is_err() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

fn me() -> (u32, u32) {
    let this = std::fs::metadata("/proc/self").expect("this process");
    (
        std::os::unix::fs::MetadataExt::uid(&this),
        std::os::unix::fs::MetadataExt::gid(&this),
    )
}

#[tokio::test]
async fn a_socket_for_a_user_is_in_a_directory_made_for_it_that_is_theirs_alone_and_goes_with_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    let own = tmp.path().join("ssh-a1b2c3");
    let path = own.join("agent.sock");
    let (uid, gid) = me();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(listen_for(&path, &uid.to_string()))
        .await
        .expect("the listen works")
        .into_inner();
    let directory = std::fs::symlink_metadata(&own).expect("the directory is made");
    assert!(directory.is_dir());
    assert_eq!(directory.permissions().mode() & 0o7777, 0o700);
    assert_eq!((directory.uid(), directory.gid()), (uid, gid));
    let socket = std::fs::symlink_metadata(&path).expect("the socket is made");
    assert_eq!(socket.permissions().mode() & 0o7777, 0o600);
    assert_eq!((socket.uid(), socket.gid()), (uid, gid));
    let client = tokio::net::UnixStream::connect(&path)
        .await
        .expect("the user reaches the socket");
    let client = tokio::spawn(answer(client));
    let arrived = said
        .message()
        .await
        .expect("the listen says connections")
        .expect("a connection");
    let came = accept(channel.clone(), arrived.connection, &[b"hi"])
        .await
        .expect("the accept works");
    assert_eq!(came, b"from inside");
    assert_eq!(client.await.expect("the client ends"), b"hi");
    let again = InitClient::new(channel.clone())
        .listen(listen_for(&path, &uid.to_string()))
        .await
        .expect_err("the directory is there already");
    in_use(&again);
    drop(said);
    assert!(gone(&path).await, "the socket is gone once the listen ends");
    assert!(gone(&own).await, "its directory is gone too");
    drop(running);
}

#[tokio::test]
async fn a_socket_for_a_user_where_anything_is_already_is_refused_and_that_thing_is_left_as_it_is()
{
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    let made_first = tmp.path().join("ssh-made-first");
    std::fs::create_dir(&made_first).expect("someone makes the directory first");
    let pointing = tmp.path().join("ssh-pointing");
    let elsewhere = tempfile::tempdir().expect("a directory elsewhere");
    std::os::unix::fs::symlink(elsewhere.path(), &pointing).expect("someone points it elsewhere");
    let (uid, _) = me();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    for taken in [&made_first, &pointing] {
        let refused = InitClient::new(channel.clone())
            .listen(listen_for(&taken.join("agent.sock"), &uid.to_string()))
            .await
            .expect_err("something is there already");
        in_use(&refused);
    }
    assert!(made_first.is_dir());
    assert_eq!(std::fs::read_dir(&made_first).expect("readable").count(), 0);
    assert!(std::fs::symlink_metadata(&pointing).is_ok_and(|it| it.file_type().is_symlink()));
    assert_eq!(
        std::fs::read_dir(elsewhere.path())
            .expect("readable")
            .count(),
        0
    );
    drop(running);
}

#[tokio::test]
async fn a_socket_for_a_user_the_machine_does_not_have_is_no_such_user() {
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    let own = tmp.path().join("ssh-nobody-has");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let refused = InitClient::new(channel)
        .listen(listen_for(&own.join("agent.sock"), "no-such-user-here"))
        .await
        .expect_err("no such user");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(
        virtax_program::failure_detail::<virtax_init_proto::init::NoSuchUser>(
            &refused,
            "virtax.init.NoSuchUser"
        )
        .is_some(),
        "{refused:?}"
    );
    assert!(std::fs::symlink_metadata(&own).is_err(), "nothing is made");
    drop(running);
}

/// The user the session runs as and a second user of the same machine.
const SESSION: (u32, u32, &str) = (65534, 65534, "nobody");
const OTHER: (u32, u32) = (1, 1);

fn as_user((uid, gid): (u32, u32), program: &str, args: &[&std::ffi::OsStr]) -> bool {
    std::os::unix::process::CommandExt::gid(
        std::os::unix::process::CommandExt::uid(&mut std::process::Command::new(program), uid),
        gid,
    )
    .args(args)
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::null())
    .status()
    .is_ok_and(|status| status.success())
}

fn reaches(user: (u32, u32), path: &std::path::Path) -> bool {
    as_user(
        user,
        "python3",
        &[
            "-c".as_ref(),
            "import socket, sys; socket.socket(socket.AF_UNIX).connect(sys.argv[1])".as_ref(),
            path.as_os_str(),
        ],
    )
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_another_user_can_neither_make_a_users_socket_first_nor_reach_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    assert_eq!(me().0, 0, "the test acts as two users, so it runs as root");
    let (uid, gid, name) = SESSION;
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o1777))
        .expect("anyone may make things in it, as in /tmp");
    let assets = assets();
    let (running, channel) = start(&assets).await;

    let taken = tmp.path().join("ssh-taken");
    assert!(
        as_user(OTHER, "mkdir", &[taken.as_os_str()]),
        "the other user makes it first"
    );
    let refused = InitClient::new(channel.clone())
        .listen(listen_for(&taken.join("agent.sock"), name))
        .await
        .expect_err("a directory made first is never used");
    in_use(&refused);
    let left = std::fs::symlink_metadata(&taken).expect("left as it was");
    assert_eq!((left.uid(), left.gid()), OTHER);
    assert_eq!(std::fs::read_dir(&taken).expect("readable").count(), 0);

    let own = tmp.path().join("ssh-own");
    let path = own.join("agent.sock");
    let mut said = InitClient::new(channel.clone())
        .listen(listen_for(&path, name))
        .await
        .expect("the listen works")
        .into_inner();
    let made = std::fs::symlink_metadata(&own).expect("the directory is made");
    assert_eq!((made.uid(), made.gid()), (uid, gid));
    assert_eq!(made.permissions().mode() & 0o7777, 0o700);
    assert!(
        !reaches(OTHER, &path),
        "the other user cannot reach the socket"
    );
    assert!(
        !as_user(OTHER, "touch", &[own.join("planted").as_os_str()]),
        "nor put anything beside it"
    );
    assert!(reaches((uid, gid), &path), "the session's user reaches it");
    let arrived = tokio::time::timeout(std::time::Duration::from_secs(10), said.message())
        .await
        .expect("the connection is said in time")
        .expect("the listen says connections");
    assert!(arrived.is_some());
    drop(said);
    assert!(gone(&own).await, "the directory goes when the listen ends");
    drop(running);
}

/// How many sockets the race below asks init for.
const RACE_ROUNDS: usize = 3000;

/// Swaps every agent socket it can reach under the directory for a link to the
/// victim, until told to stop, and writes how many it swapped.
const ATTACKER: &str = r#"
import os, sys
tmp, victim, stop, counted = sys.argv[1:5]
swapped = 0
while not os.path.exists(stop):
    try:
        names = os.listdir(tmp)
    except OSError:
        continue
    for name in names:
        if not name.startswith("ssh-race-"):
            continue
        socket = os.path.join(tmp, name, "agent.sock")
        try:
            os.unlink(socket)
            os.symlink(victim, socket)
            swapped += 1
        except OSError:
            pass
with open(counted, "w") as out:
    out.write(str(swapped))
"#;

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_user_racing_the_socket_made_for_them_never_changes_a_file_outside_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    assert_eq!(me().0, 0, "the test acts as two users, so it runs as root");
    let (uid, gid, name) = SESSION;
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o1777))
        .expect("anyone may make things in it, as in /tmp");
    let victim = tmp.path().join("victim");
    std::fs::write(&victim, b"root's").expect("a file of root's");
    std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o644))
        .expect("readable by all");
    let stop = tmp.path().join("stop");
    let counted = tmp.path().join("counted");
    std::fs::write(&counted, b"").expect("a place for the count");
    std::os::unix::fs::chown(&counted, Some(uid), Some(gid)).expect("the attacker's to write");
    let mut attacker = std::os::unix::process::CommandExt::gid(
        std::os::unix::process::CommandExt::uid(&mut std::process::Command::new("python3"), uid),
        gid,
    )
    .args([
        "-c".as_ref(),
        ATTACKER.as_ref(),
        tmp.path().as_os_str(),
        victim.as_os_str(),
        stop.as_os_str(),
        counted.as_os_str(),
    ])
    .spawn()
    .expect("the attacker starts");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut refused = 0;
    for round in 0..RACE_ROUNDS {
        let path = tmp
            .path()
            .join(format!("ssh-race-{round}"))
            .join("agent.sock");
        match InitClient::new(channel.clone())
            .listen(listen_for(&path, name))
            .await
        {
            Ok(said) => drop(said),
            Err(_) => refused += 1,
        }
    }
    std::fs::write(&stop, b"").expect("the attacker is told to stop");
    let ended = attacker.wait().expect("the attacker ends");
    assert!(ended.success(), "the attacker ran to its end");
    let swapped = std::fs::read_to_string(&counted).expect("the count");
    eprintln!("{RACE_ROUNDS} rounds, {refused} refused, the attacker swapped {swapped} sockets");
    let seen = std::fs::symlink_metadata(&victim).expect("the victim is there");
    assert_eq!(
        (seen.uid(), seen.gid(), seen.permissions().mode() & 0o7777),
        (0, 0, 0o644),
        "init never changes a file outside the directory it made"
    );
    assert_eq!(std::fs::read(&victim).expect("readable"), b"root's");
    drop(running);
}

async fn tunnel_as(
    channel: Channel,
    to: Place,
    user: &str,
) -> Result<(tonic::Streaming<Chunk>, mpsc::Sender<TunnelRequest>), tonic::Status> {
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to),
        sent: None,
        r#as: Some(user.to_owned()),
        halves: None,
    })
    .await
    .expect("the tunnel takes its request");
    let answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await?
        .into_inner();
    Ok((answers, send))
}

fn listen_as(at: Place, user: &str) -> ListenRequest {
    ListenRequest {
        at: Some(at),
        r#for: None,
        r#as: Some(user.to_owned()),
    }
}

fn not_allowed(status: &tonic::Status, user: &str) {
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    let detail: virtax_init_proto::init::NotAllowed =
        virtax_program::failure_detail(status, "virtax.init.NotAllowed")
            .expect("the failure names NotAllowed");
    assert_eq!(detail.user, user);
}

#[tokio::test]
async fn an_init_that_makes_forwards_as_a_user_says_it_has_no_user_no_machine_could_have() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let refused = tunnel_as(
        channel,
        Place {
            at: Some(place::At::Socket(
                "/proc/self/virtax-probe-nothing-listens".to_owned(),
            )),
        },
        "\u{1}virtax-probe",
    )
    .await
    .map(|_| ())
    .expect_err("no machine has that user");
    assert!(
        virtax_program::failure_detail::<virtax_init_proto::init::NoSuchUser>(
            &refused,
            "virtax.init.NoSuchUser"
        )
        .is_some(),
        "{refused:?}"
    );
    drop(running);
}

#[tokio::test]
async fn a_user_other_than_root_takes_no_port_below_1024_whatever_the_kernel_allows() {
    let (uid, _) = me();
    if uid == 0 {
        return;
    }
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let refused = InitClient::new(channel)
        .listen(listen_as(
            Place {
                at: Some(place::At::Port(Port {
                    port: 80,
                    address: None,
                })),
            },
            &uid.to_string(),
        ))
        .await
        .expect_err("port 80 is root's");
    not_allowed(&refused, &uid.to_string());
    drop(running);
}

#[tokio::test]
async fn a_socket_listened_on_as_a_user_is_theirs_and_reached_as_them() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let (uid, gid) = me();
    let tmp = tempfile::tempdir().expect("a directory");
    let path = tmp.path().join("forwarded.sock");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(listen_as(to_socket(&path), &uid.to_string()))
        .await
        .expect("the listen works")
        .into_inner();
    let socket = std::fs::symlink_metadata(&path).expect("the socket is made");
    assert_eq!((socket.uid(), socket.gid()), (uid, gid));
    assert_eq!(socket.permissions().mode() & 0o7777, 0o600);
    let (_answers, _open) = tunnel_as(channel, to_socket(&path), &uid.to_string())
        .await
        .expect("the user reaches their own socket");
    let arrived = said.message().await.expect("the listen says connections");
    assert!(arrived.is_some());
    drop(running);
}

fn peer_uid(stream: &std::os::unix::net::UnixStream) -> u32 {
    use std::os::fd::AsRawFd;
    let mut seen = libc::ucred {
        pid: 0,
        uid: u32::MAX,
        gid: u32::MAX,
    };
    let mut size = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: the pointer and size describe `seen`, which outlives the call.
    let done = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            std::ptr::addr_of_mut!(seen).cast(),
            &mut size,
        )
    };
    assert_eq!(done, 0, "the peer's credentials are read");
    seen.uid
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_connection_made_as_a_user_reaches_only_what_they_may_and_names_them_its_peer() {
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(me().0, 0, "the test acts as two users, so it runs as root");
    let (uid, gid, name) = SESSION;
    let tmp = tempfile::tempdir().expect("a directory");
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o755))
        .expect("anyone may pass");
    let roots = tmp.path().join("roots.sock");
    let _roots = std::os::unix::net::UnixListener::bind(&roots).expect("root's socket");
    std::fs::set_permissions(&roots, std::fs::Permissions::from_mode(0o600)).expect("root's alone");
    let private = tmp.path().join("private");
    std::fs::create_dir(&private).expect("a directory of root's");
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700))
        .expect("closed to others");
    let behind = private.join("open.sock");
    let _behind = std::os::unix::net::UnixListener::bind(&behind).expect("a socket behind it");
    std::fs::set_permissions(&behind, std::fs::Permissions::from_mode(0o666))
        .expect("open to all, but behind a closed directory");
    let theirs = tmp.path().join("theirs.sock");
    let listener = std::os::unix::net::UnixListener::bind(&theirs).expect("the user's socket");
    std::os::unix::fs::chown(&theirs, Some(uid), Some(gid)).expect("the user's");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    for (unreachable, why) in [
        (&roots, "root's alone"),
        (&behind, "in a directory closed to them"),
    ] {
        let refused = tunnel_as(channel.clone(), to_socket(unreachable), name)
            .await
            .map(|_| ())
            .expect_err(why);
        nothing_listens(&refused);
    }
    let (_answers, _open) = tunnel_as(channel.clone(), to_socket(&theirs), name)
        .await
        .expect("the user reaches their own socket");
    let (accepted, _) = listener.accept().expect("the connection arrives");
    assert_eq!(
        peer_uid(&accepted),
        uid,
        "the peer is the session's user, not root"
    );
    drop(running);
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_socket_listened_on_as_a_user_is_made_only_where_they_may() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    assert_eq!(me().0, 0, "the test acts as two users, so it runs as root");
    let (uid, gid, name) = SESSION;
    let tmp = tempfile::tempdir().expect("a directory");
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o1777))
        .expect("anyone may make things in it, as in /tmp");
    let closed = tmp.path().join("roots");
    std::fs::create_dir(&closed).expect("a directory of root's");
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755))
        .expect("nobody else writes in it");
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let path = tmp.path().join("forwarded.sock");
    let said = InitClient::new(channel.clone())
        .listen(listen_as(to_socket(&path), name))
        .await
        .expect("the user may make a socket here");
    let made = std::fs::symlink_metadata(&path).expect("the socket is made");
    assert_eq!(
        (made.uid(), made.gid()),
        (uid, gid),
        "the socket is the user's"
    );
    assert_eq!(made.permissions().mode() & 0o7777, 0o600);
    let refused = InitClient::new(channel.clone())
        .listen(listen_as(to_socket(&closed.join("forwarded.sock")), name))
        .await
        .expect_err("the user may not make a socket in root's directory");
    not_allowed(&refused, name);
    assert!(std::fs::symlink_metadata(closed.join("forwarded.sock")).is_err());
    let low = InitClient::new(channel)
        .listen(listen_as(to_port(80), name))
        .await
        .expect_err("port 80 is root's");
    not_allowed(&low, name);
    drop(said);
    drop(running);
}

async fn gone_or_kept(path: &std::path::Path) -> bool {
    for _ in 0..50 {
        if std::fs::symlink_metadata(path).is_err() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_what_another_user_put_at_a_name_a_session_let_go_is_never_removed_for_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    assert_eq!(me().0, 0, "the test acts as two users, so it runs as root");
    let (uid, gid, name) = SESSION;
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o1777))
        .expect("anyone may make things in it, as in /tmp");
    let assets = assets();
    let (running, channel) = start(&assets).await;

    let plain = tmp.path().join("plain.sock");
    let said = InitClient::new(channel.clone())
        .listen(listen_as(to_socket(&plain), name))
        .await
        .expect("the listen works");
    drop(said);
    assert!(gone_or_kept(&plain).await, "a socket let go is removed");

    let named = tmp.path().join("f.sock");
    let said = InitClient::new(channel.clone())
        .listen(listen_as(to_socket(&named), name))
        .await
        .expect("the listen works");
    assert!(
        as_user(
            (uid, gid),
            "mv",
            &[named.as_os_str(), tmp.path().join("away.sock").as_os_str()]
        ),
        "the session's user renames its socket away"
    );
    assert!(
        as_user(
            OTHER,
            "sh",
            &[
                "-c".as_ref(),
                "echo theirs > \"$0\"".as_ref(),
                named.as_os_str()
            ]
        ),
        "another user puts a file of its own at the name"
    );
    drop(said);
    assert!(
        !gone_or_kept(&named).await,
        "the other user's file is never removed"
    );
    let kept = std::fs::symlink_metadata(&named).expect("still there");
    assert_eq!((kept.uid(), kept.gid()), OTHER);
    assert_eq!(std::fs::read(&named).expect("readable"), b"theirs\n");

    let own = tmp.path().join("ssh-let-go");
    let said = InitClient::new(channel.clone())
        .listen(listen_for(&own.join("agent.sock"), name))
        .await
        .expect("the agent's listen works");
    assert!(
        as_user(
            (uid, gid),
            "mv",
            &[own.as_os_str(), tmp.path().join("ssh-away").as_os_str()]
        ),
        "the session's user renames its own directory away"
    );
    assert!(
        as_user(OTHER, "mkdir", &[own.as_os_str()]),
        "another user makes one of its own there"
    );
    drop(said);
    assert!(
        !gone_or_kept(&own).await,
        "the other user's directory is never removed"
    );
    assert_eq!(
        std::fs::symlink_metadata(&own).expect("still there").uid(),
        OTHER.0
    );
    drop(running);
}

#[tokio::test]
async fn a_socket_that_names_no_user_or_both_is_refused_and_nothing_is_made() {
    let tmp = tempfile::tempdir().expect("a directory like /tmp");
    let (uid, _) = me();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let olders = tmp.path().join("virtax-agent-18f0d1e2c3b4a596-0.sock");
    let both = tmp.path().join("both.sock");
    for (path, request, what) in [
        (
            &olders,
            ListenRequest {
                at: Some(to_socket(&olders)),
                ..Default::default()
            },
            "an older gateway's agent socket, which names no user",
        ),
        (
            &both,
            ListenRequest {
                at: Some(to_socket(&both)),
                r#for: Some(uid.to_string()),
                r#as: Some(uid.to_string()),
            },
            "a socket that names both",
        ),
    ] {
        let refused = InitClient::new(channel.clone())
            .listen(request)
            .await
            .map(|_| ())
            .expect_err(what);
        assert_eq!(refused.code(), Code::InvalidArgument, "{what}: {refused:?}");
        assert!(
            virtax_program::failure_detail::<virtax_init_proto::init::NoUserSaid>(
                &refused,
                "virtax.init.NoUserSaid"
            )
            .is_some(),
            "{what}: {refused:?}"
        );
        assert!(
            std::fs::symlink_metadata(path).is_err(),
            "{what}: nothing is made"
        );
    }
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    InitClient::new(channel)
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect("a port that names no user is listened on as before");
    drop(running);
}

/// A channel to the init of `assets` over a connection of its own, and a
/// handle to cut that connection with, as a caller gone or a node that
/// failed cuts its stream.
async fn cuttable(assets: &common::Assets) -> (Channel, std::os::unix::net::UnixStream) {
    let at = assets.directory.path().join("channel");
    let connection = std::os::unix::net::UnixStream::connect(&at).expect("init's channel");
    let cut = connection.try_clone().expect("a second handle");
    connection.set_nonblocking(true).expect("non-blocking");
    let connection = std::sync::Mutex::new(Some(connection));
    let channel = tonic::transport::Endpoint::from_static("http://localhost")
        .connect_with_connector(tower::service_fn(move |_: tonic::transport::Uri| {
            let taken = connection
                .lock()
                .expect("the connection is not poisoned")
                .take();
            async move {
                let taken = taken.ok_or_else(|| std::io::Error::other("one connection only"))?;
                tokio::net::UnixStream::from_std(taken).map(hyper_util::rt::TokioIo::new)
            }
        }))
        .await
        .expect("a channel over it");
    (channel, cut)
}

/// What the caller sends after the peer of an accepted connection closed its
/// sending side reaches that peer, as for a tunnel.
#[tokio::test]
async fn what_the_caller_sends_after_an_accepted_peer_closed_its_sending_side_reaches_it() {
    const AFTER: usize = 1 << 20;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect("the listen works")
        .into_inner();
    let mut peer = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("the listen takes connections");
    let arrived = said
        .message()
        .await
        .expect("the listen says connections")
        .expect("a connection");
    let peer = tokio::spawn(async move {
        peer.write_all(b"hi").await.expect("the peer writes");
        peer.shutdown()
            .await
            .expect("the peer closes its sending side");
        let mut heard = Vec::new();
        peer.read_to_end(&mut heard)
            .await
            .expect("the peer reads to the end");
        heard.len()
    });
    let (send, receive) = mpsc::channel(16);
    send.send(AcceptRequest {
        connection: arrived.connection,
        sent: None,
        halves: Some(true),
    })
    .await
    .expect("the accept takes its request");
    let mut answers = InitClient::new(channel)
        .accept(ReceiverStream::new(receive))
        .await
        .expect("the accept works")
        .into_inner();
    let first = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert_eq!(first.bytes, b"hi");
    let told = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert!(is_ended(&told), "told that the peer ended: {told:?}");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    for piece in vec![0u8; AFTER].chunks(64 * 1024) {
        if send
            .send(AcceptRequest {
                connection: String::new(),
                sent: Some(Chunk {
                    bytes: piece.to_vec(),
                    ended: false,
                    cut: false,
                }),
                halves: None,
            })
            .await
            .is_err()
        {
            break;
        }
    }
    drop(send);
    while let Ok(Some(_)) = answers.message().await {}
    let heard = tokio::time::timeout(std::time::Duration::from_secs(10), peer)
        .await
        .expect("the peer hears the caller's end")
        .expect("the peer ends");
    assert_eq!(heard, AFTER);
    drop(running);
}

/// A caller that did not say halves has the tunnel as it always was: it is
/// over, its answers ended whole and nothing said of halves, as soon as the
/// service has ended what it sends.
#[tokio::test]
async fn without_halves_a_tunnel_is_over_once_the_service_ends_what_it_sends() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        stream.write_all(b"hi").await.expect("the service answers");
        stream
            .shutdown()
            .await
            .expect("the service closes its sending side");
        let mut heard = Vec::new();
        let _ = stream.read_to_end(&mut heard).await;
        heard.len()
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to_port(port)),
        sent: None,
        r#as: None,
        halves: None,
    })
    .await
    .expect("the tunnel takes its request");
    let mut answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await
        .expect("the tunnel is made")
        .into_inner();
    let first = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert_eq!(first.bytes, b"hi");
    assert!(!first.ended);
    let after = tokio::time::timeout(std::time::Duration::from_secs(5), answers.message())
        .await
        .expect("the tunnel ends at once");
    assert!(
        matches!(after, Ok(None)),
        "over, whole, saying nothing of halves: {after:?}"
    );
    for piece in [b"late".as_slice(); 4] {
        let _ = send.send(sent(piece)).await;
    }
    drop(send);
    let heard = tokio::time::timeout(std::time::Duration::from_secs(10), service)
        .await
        .expect("the service ends")
        .expect("the service ends");
    assert_eq!(heard, 0, "nothing sent after the service's end reached it");
    drop(running);
}

/// A caller's side cut short is a failure, never an end: the service sees its
/// connection reset, not closed cleanly.
#[tokio::test]
async fn a_tunnel_whose_caller_is_cut_resets_the_service_s_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        let mut heard = Vec::new();
        stream.read_to_end(&mut heard).await
    });
    let assets = assets();
    let (running, _) = start(&assets).await;
    let (channel, cut) = cuttable(&assets).await;
    let start_tunnel = TunnelRequest {
        to: Some(to_port(port)),
        sent: Some(Chunk {
            bytes: b"some".to_vec(),
            ended: false,
            cut: false,
        }),
        r#as: None,
        halves: Some(true),
    };
    let _answers = InitClient::new(channel)
        .tunnel(tokio_stream::iter([start_tunnel]).chain(tokio_stream::pending()))
        .await
        .expect("the tunnel is made")
        .into_inner();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    cut.shutdown(std::net::Shutdown::Both)
        .expect("the caller's connection is cut");
    let heard = tokio::time::timeout(std::time::Duration::from_secs(10), service)
        .await
        .expect("the service hears of it")
        .expect("the service ends");
    let error = heard.expect_err("a reset, not a clean end");
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset, "{error}");
    drop(running);
}

/// A caller that says its side was cut, its stream still open, is a failure
/// as well: the service sees its connection reset, never an end.
#[tokio::test]
async fn a_tunnel_whose_caller_says_a_cut_resets_the_service_s_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        let mut heard = Vec::new();
        let read = stream.read_to_end(&mut heard).await;
        (heard, read)
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let start_tunnel = TunnelRequest {
        to: Some(to_port(port)),
        sent: Some(Chunk {
            bytes: b"some".to_vec(),
            ended: false,
            cut: false,
        }),
        r#as: None,
        halves: Some(true),
    };
    let cut = TunnelRequest {
        sent: Some(Chunk {
            bytes: Vec::new(),
            ended: false,
            cut: true,
        }),
        ..Default::default()
    };
    let _answers = InitClient::new(channel)
        .tunnel(tokio_stream::iter([start_tunnel, cut]).chain(tokio_stream::pending()))
        .await
        .expect("the tunnel is made")
        .into_inner();
    let (heard, read) = tokio::time::timeout(std::time::Duration::from_secs(10), service)
        .await
        .expect("the service hears of it")
        .expect("the service ends");
    assert_eq!(heard, b"some");
    let error = read.expect_err("a reset, not a clean end");
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset, "{error}");
    drop(running);
}

/// A service that closed its connection whole, to a caller that says nothing
/// more: init cannot tell it from one that only closed its sending side until
/// it writes to it, so the tunnel stays open until the caller sends (the write
/// fails, and the tunnel ends, whole) or ends its side.
#[tokio::test]
async fn a_tunnel_to_a_service_that_closed_whole_ends_once_the_caller_sends_again() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        stream.write_all(b"bye").await.expect("the service answers");
        drop(stream);
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to_port(port)),
        sent: None,
        r#as: None,
        halves: Some(true),
    })
    .await
    .expect("the tunnel takes its request");
    let mut answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await
        .expect("the tunnel is made")
        .into_inner();
    assert_eq!(
        answers
            .message()
            .await
            .expect("an answer")
            .expect("not the end")
            .bytes,
        b"bye"
    );
    let told = answers
        .message()
        .await
        .expect("an answer")
        .expect("not the end");
    assert!(is_ended(&told), "told that the service ended: {told:?}");
    service.await.expect("the service closed");
    let waited =
        tokio::time::timeout(std::time::Duration::from_millis(500), answers.message()).await;
    assert!(
        waited.is_err(),
        "open while the caller says nothing: {waited:?}"
    );
    for _ in 0..3 {
        let _ = send.send(sent(b"more")).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), answers.message())
        .await
        .expect("it ends once the caller sends again");
    assert!(matches!(ended, Ok(None)), "ended whole: {ended:?}");
    drop(running);
}

/// A caller that said halves may send its last bytes with its end: they reach
/// the service before the service reads the end.
#[tokio::test]
async fn the_last_bytes_sent_with_a_callers_end_reach_the_service() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        let mut heard = Vec::new();
        stream
            .read_to_end(&mut heard)
            .await
            .expect("the service reads to the end");
        heard
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let (send, receive) = mpsc::channel(16);
    send.send(TunnelRequest {
        to: Some(to_port(port)),
        sent: None,
        r#as: None,
        halves: Some(true),
    })
    .await
    .expect("the tunnel takes its request");
    send.send(sent(b"first, "))
        .await
        .expect("the tunnel takes bytes");
    send.send(TunnelRequest {
        to: None,
        sent: Some(Chunk {
            bytes: b"and the last".to_vec(),
            ended: true,
            cut: false,
        }),
        r#as: None,
        halves: None,
    })
    .await
    .expect("the tunnel takes its end");
    let _answers = InitClient::new(channel)
        .tunnel(ReceiverStream::new(receive))
        .await
        .expect("the tunnel is made")
        .into_inner();
    let heard = tokio::time::timeout(std::time::Duration::from_secs(10), service)
        .await
        .expect("the service hears the caller's end")
        .expect("the service ends");
    assert_eq!(heard, b"first, and the last");
    drop(send);
    drop(running);
}

/// How many connections of one listen wait at once to be taken, as the
/// spec says it.
const WAITING_MOST: usize = 64;

/// A listen holds no more connections waiting to be taken than its most:
/// one more arriving waits outside init until one of them is taken.
#[tokio::test]
async fn a_listen_holds_its_most_connections_waiting_and_takes_one_more_once_one_is_taken() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut said = InitClient::new(channel.clone())
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect("the listen works")
        .into_inner();
    let mut clients = Vec::new();
    for _ in 0..=WAITING_MOST {
        clients.push(
            tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .expect("the connection is queued"),
        );
    }
    let mut arrived = Vec::new();
    for _ in 0..WAITING_MOST {
        arrived.push(
            said.message()
                .await
                .expect("the listen says connections")
                .expect("a connection"),
        );
    }
    let more = tokio::time::timeout(std::time::Duration::from_millis(500), said.message()).await;
    assert!(more.is_err(), "one more than the most is said: {more:?}");
    let taken = arrived.remove(0);
    let client = tokio::spawn(answer(clients.remove(0)));
    let came = accept(channel.clone(), taken.connection, &[b"x"])
        .await
        .expect("the accept works");
    assert_eq!(came, b"from inside");
    assert_eq!(client.await.expect("the client ends"), b"x");
    said.message()
        .await
        .expect("the listen says connections")
        .expect("the one that waited outside is said once one is taken");
    drop(running);
}

/// How many connections of all of a machine's listens wait at once to be
/// taken, as the spec says it.
const WAITING_IN_A_MACHINE: usize = 256;

async fn listening_on(
    channel: &Channel,
) -> (u16, tonic::Streaming<virtax_init_proto::init::ListenAnswer>) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    let said = InitClient::new(channel.clone())
        .listen(ListenRequest {
            at: Some(to_port(port)),
            ..Default::default()
        })
        .await
        .expect("the listen works")
        .into_inner();
    (port, said)
}

/// All of a machine's listens hold no more connections waiting than the
/// machine's most: one more, to any listen, waits outside init until one of
/// them is taken.
#[tokio::test]
async fn a_machine_s_listens_hold_its_most_connections_waiting_together() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let listens = WAITING_IN_A_MACHINE / WAITING_MOST;
    let mut clients = Vec::new();
    let mut arrived = Vec::new();
    for _ in 0..listens {
        let (port, mut said) = listening_on(&channel).await;
        for _ in 0..WAITING_MOST {
            clients.push(
                tokio::net::TcpStream::connect(("127.0.0.1", port))
                    .await
                    .expect("the connection is queued"),
            );
        }
        for _ in 0..WAITING_MOST {
            arrived.push(
                said.message()
                    .await
                    .expect("the listen says connections")
                    .expect("a connection"),
            );
        }
    }
    let (port, mut said) = listening_on(&channel).await;
    let outside = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("the connection is queued");
    let more = tokio::time::timeout(std::time::Duration::from_millis(500), said.message()).await;
    assert!(
        more.is_err(),
        "one more than the machine's most is said: {more:?}"
    );
    let taken = arrived.remove(0);
    let client = tokio::spawn(answer(clients.remove(0)));
    let came = accept(channel.clone(), taken.connection, &[b"x"])
        .await
        .expect("the accept works");
    assert_eq!(came, b"from inside");
    assert_eq!(client.await.expect("the client ends"), b"x");
    said.message()
        .await
        .expect("the listen says connections")
        .expect("the one that waited outside is said once one is taken");
    drop((outside, clients, running));
}

/// With no address, the machine's own loopback is 127.0.0.1 and then ::1: a
/// server that listens on ::1 alone, as one that listens on localhost may, is
/// reached as one on 127.0.0.1 is.
#[tokio::test]
async fn a_tunnel_with_no_address_reaches_what_listens_on_the_ipv6_loopback_alone() {
    let listener = tokio::net::TcpListener::bind("[::1]:0")
        .await
        .expect("a port on ::1 to listen on");
    let port = listener.local_addr().expect("a bound port").port();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        shout(stream).await;
    });
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let came = tunnel(channel.clone(), to_port(port), &[b"hello"])
        .await
        .expect("the tunnel reaches ::1");
    assert_eq!(came, b"HELLO");
    peer.await.expect("the peer ends");
    let free = std::net::TcpListener::bind("[::1]:0")
        .expect("a port")
        .local_addr()
        .expect("a bound port")
        .port();
    nothing_listens(
        &tunnel(channel, to_port(free), &[])
            .await
            .expect_err("nothing listens on either"),
    );
    drop(running);
}

//! A node that stops answering while the leader waits for it, as one whose
//! host loses power does, is noticed and brought up to date once it is
//! back, with no change of leader.
//!
//! Every node is reached through a relay of the test's own, at the address
//! the cluster's configuration gives it. A relay told that its node's host
//! lost power keeps every connection it holds open and answers nothing on
//! it: it takes what the leader sends and lets nothing through either way,
//! as a host whose program is held still does. Once the host is back, a
//! connection it held is reset as soon as the leader sends on it, as a host
//! that started again resets what it does not know; one on which nothing
//! is sent stays silent for good. New connections pass, to the node's
//! program started again behind the relay.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::state::Networks;
use virtax_cluster::{Cluster, Common, Control, Node, Position, ports};

const PATIENCE: Duration = Duration::from_secs(20);

/// What the nodes of a test log at WARN and above, kept to be read.
#[derive(Clone, Default)]
struct Said(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Said {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Said {
    /// What every node of this test program logs, from the first call on.
    fn listen() -> Self {
        static SAID: std::sync::OnceLock<Said> = std::sync::OnceLock::new();
        SAID.get_or_init(|| {
            let said = Self::default();
            let writer = said.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .init();
            said
        })
        .clone()
    }

    fn lines(&self, with: &str, node: Ipv4Addr) -> usize {
        let node = format!("node={node}");
        String::from_utf8_lossy(
            &self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .lines()
        .filter(|line| line.contains(with) && line.contains(&node))
        .count()
    }
}
/// How soon a node that is back has a change made after it.
const SOON: Duration = Duration::from_secs(10);

fn addresses(first: u8, count: u8) -> Vec<Ipv4Addr> {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    (first..first + count)
        .map(|d| Ipv4Addr::new(127, b, c, d))
        .collect()
}

fn common(fronts: &[Ipv4Addr]) -> Common {
    let controls = fronts
        .iter()
        .enumerate()
        .map(|(n, address)| format!("{{ name = \"ctl-{n}\", at = \"{address}\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    toml::from_str(&format!(
        "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads")
}

/// What a relay's node's host is to the connections the relay held when
/// the host was last lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Host {
    Up,
    /// Its program is held still and then its power goes: nothing is
    /// answered, and what is sent is taken and dropped.
    Silent,
    /// It is back: what it held is reset when anything is sent on it.
    Back,
}

/// How a relay's link to its node behaves while its host is up: what the
/// node answers comes `late_ms` late, and once every `stall_every` pieces
/// `stall_ms` later still, as a node whose log is slow to write answers; what
/// is sent to the node goes at `rate` bytes a second at most; `carried`
/// counts what was sent to it.
#[derive(Default)]
struct Shaping {
    late_ms: AtomicU64,
    stall_every: AtomicU64,
    stall_ms: AtomicU64,
    rate: AtomicU64,
    carried: AtomicU64,
    answers: AtomicU64,
    /// A connection on which the leader sends a piece larger than this is
    /// answered on no more: its appends are never answered, while the
    /// heartbeats' own connection, of small pieces, is.
    mute_over: AtomicU64,
}

#[derive(Clone)]
struct Relay {
    /// The host, and the number of the first connection made after it was
    /// last lost: older ones were the lost host's.
    host: watch::Sender<(Host, u64)>,
    made: Arc<AtomicU64>,
    shaping: Arc<Shaping>,
}

fn reset(stream: &impl AsRawFd) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: the descriptor is the stream's own open socket, and the value lives through the call.
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&linger).cast(),
            libc::socklen_t::try_from(std::mem::size_of::<libc::linger>()).unwrap_or(8),
        );
    }
}

impl Relay {
    fn new() -> Self {
        Self {
            host: watch::Sender::new((Host::Up, 0)),
            made: Arc::new(AtomicU64::new(0)),
            shaping: Arc::default(),
        }
    }

    /// When the piece of an answer read now goes on to the leader, after
    /// the one before it.
    fn due(&self, before: tokio::time::Instant) -> tokio::time::Instant {
        let shaping = &self.shaping;
        let late = Duration::from_millis(shaping.late_ms.load(Ordering::Relaxed));
        let every = shaping.stall_every.load(Ordering::Relaxed);
        let count = shaping.answers.fetch_add(1, Ordering::Relaxed) + 1;
        let stall = match every > 0 && count.is_multiple_of(every) {
            true => Duration::from_millis(shaping.stall_ms.load(Ordering::Relaxed)),
            false => Duration::ZERO,
        };
        (tokio::time::Instant::now() + late).max(before) + stall
    }

    async fn held_to_rate(&self, bytes: usize) {
        self.shaping
            .carried
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
        let rate = self.shaping.rate.load(Ordering::Relaxed);
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        if let Some(micros) = bytes.saturating_mul(1_000_000).checked_div(rate) {
            tokio::time::sleep(Duration::from_micros(micros)).await;
        }
    }

    /// The host is lost for every connection the relay holds now.
    fn lose(&self) {
        let next = self.made.load(Ordering::SeqCst);
        self.host.send_replace((Host::Silent, next));
    }

    fn back(&self) {
        self.host.send_modify(|(host, _)| *host = Host::Back);
    }

    fn host_of(&self, number: u64) -> Host {
        let (host, from) = *self.host.borrow();
        match number < from {
            true => host,
            false => Host::Up,
        }
    }

    async fn serve(self, front: SocketAddr, back: SocketAddr, stop: CancellationToken) {
        let listener = TcpListener::bind(front).await.expect("the relay listens");
        loop {
            let taken = tokio::select! {
                () = stop.cancelled() => return,
                taken = listener.accept() => taken,
            };
            let Ok((leader, _)) = taken else {
                continue;
            };
            let number = self.made.fetch_add(1, Ordering::SeqCst);
            let relay = self.clone();
            tokio::spawn(async move {
                let Ok(node) = TcpStream::connect(back).await else {
                    return;
                };
                relay.carry(number, leader, node).await;
            });
        }
    }

    async fn carry(self, number: u64, leader: TcpStream, node: TcpStream) {
        let gone = CancellationToken::new();
        let muted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (mut from_leader, mut to_leader) = leader.into_split();
        let (mut from_node, mut to_node) = node.into_split();
        let toward_node = {
            let (relay, gone, muted) = (self.clone(), gone.clone(), Arc::clone(&muted));
            async move {
                let mut buffer = vec![0u8; 64 * 1024];
                loop {
                    let read = tokio::select! {
                        () = gone.cancelled() => return,
                        read = from_leader.read(&mut buffer) => read,
                    };
                    let Ok(read) = read.map(|read| (read > 0).then_some(read)) else {
                        gone.cancel();
                        return;
                    };
                    match (read, relay.host_of(number)) {
                        (Some(read), Host::Up) => {
                            let over = relay.shaping.mute_over.load(Ordering::Relaxed);
                            if over > 0 && u64::try_from(read).unwrap_or(u64::MAX) > over {
                                muted.store(true, Ordering::Relaxed);
                            }
                            if to_node.write_all(&buffer[..read]).await.is_err() {
                                gone.cancel();
                                return;
                            }
                            relay.held_to_rate(read).await;
                        }
                        (Some(_), Host::Silent) => {}
                        (Some(_), Host::Back) => {
                            reset(from_leader.as_ref());
                            gone.cancel();
                            return;
                        }
                        (None, Host::Up) => {
                            let _ = to_node.shutdown().await;
                            gone.cancel();
                            return;
                        }
                        (None, Host::Silent | Host::Back) => {
                            gone.cancel();
                            return;
                        }
                    }
                }
            }
        };
        let (answer, mut answers) =
            tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, Option<Vec<u8>>)>();
        let read_answers = {
            let gone = gone.clone();
            let relay = self.clone();
            async move {
                let mut buffer = vec![0u8; 64 * 1024];
                let mut before = tokio::time::Instant::now();
                loop {
                    let read = tokio::select! {
                        () = gone.cancelled() => return,
                        read = from_node.read(&mut buffer) => read,
                    };
                    if relay.host_of(number) != Host::Up {
                        gone.cancelled().await;
                        return;
                    }
                    if muted.load(Ordering::Relaxed) {
                        continue;
                    }
                    before = relay.due(before);
                    let piece = match read {
                        Ok(read) if read > 0 => Some(buffer[..read].to_vec()),
                        _ => None,
                    };
                    let last = piece.is_none();
                    if answer.send((before, piece)).is_err() || last {
                        return;
                    }
                }
            }
        };
        let toward_leader = {
            let gone = gone.clone();
            async move {
                while let Some((due, piece)) = tokio::select! {
                    () = gone.cancelled() => None,
                    next = answers.recv() => next,
                } {
                    tokio::time::sleep_until(due).await;
                    let Some(piece) = piece else {
                        let _ = to_leader.shutdown().await;
                        gone.cancel();
                        return;
                    };
                    if to_leader.write_all(&piece).await.is_err() {
                        gone.cancel();
                        return;
                    }
                }
            }
        };
        tokio::join!(toward_node, read_answers, toward_leader);
    }
}

struct Up {
    cluster: Arc<Cluster>,
    stop: CancellationToken,
}

async fn listening(at: SocketAddr) {
    tokio::time::timeout(PATIENCE, async {
        while TcpStream::connect(at).await.is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the node listens");
}

/// Control node `n` of `common`, its programs serving at `back`.
async fn up(common: &Common, n: usize, back: Ipv4Addr, keep: &Path) -> Up {
    let control: Control = common.controls[n].clone();
    let cluster = Arc::new(
        Cluster::start(
            Node::Control(control),
            common.clone(),
            &keep.join(format!("ctl-{n}")),
        )
        .await
        .expect("the node starts"),
    );
    let stop = CancellationToken::new();
    let at = IpAddr::V4(back);
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(at, ports::REPLICA),
        stop.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.nodes()),
        SocketAddr::new(at, ports::NODES),
        stop.clone(),
    ));
    listening(SocketAddr::new(at, ports::REPLICA)).await;
    listening(SocketAddr::new(at, ports::NODES)).await;
    Up { cluster, stop }
}

fn network(id: &str) -> Change {
    Change {
        change: Some(change::Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: id.to_owned(),
            made: None,
            described: None,
            range: None,
        })),
    }
}

async fn propose(cluster: &Cluster, change: Change) -> Position {
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster.proposer().propose(change.clone()).await {
                Ok((at, outcome)) => {
                    assert!(outcome.is_some());
                    return at;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

fn has(cluster: &Cluster, id: &str) -> bool {
    cluster
        .repository()
        .agreed()
        .1
        .table::<Networks>()
        .get(&String::from(id))
        .is_some()
}

fn lag_of(cluster: &Cluster, id: u64) -> u64 {
    cluster
        .lag()
        .into_iter()
        .find_map(|(peer, lag)| (peer == id).then_some(lag))
        .unwrap_or(0)
}

fn leader_of(nodes: &[Up]) -> Option<usize> {
    let name = nodes[0].cluster.leader()?.name.clone();
    nodes
        .iter()
        .position(|node| node.cluster.node().name() == &name)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_stops_answering_while_the_leader_waits_is_brought_up_to_date_once_back() {
    let said = Said::listen();
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let backs = addresses(1, 3);
        let fronts = addresses(11, 3);
        let common = common(&fronts);
        let stop = CancellationToken::new();
        let relays: Vec<Relay> = (0..3).map(|_| Relay::new()).collect();
        for (n, relay) in relays.iter().enumerate() {
            for port in [ports::REPLICA, ports::NODES] {
                tokio::spawn(relay.clone().serve(
                    SocketAddr::new(IpAddr::V4(fronts[n]), port),
                    SocketAddr::new(IpAddr::V4(backs[n]), port),
                    stop.clone(),
                ));
            }
        }
        let mut nodes = Vec::new();
        for (n, back) in backs.iter().enumerate() {
            nodes.push(up(&common, n, *back, keep.path()).await);
        }
        propose(&nodes[0].cluster, network("net-first")).await;
        let leader = tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(leader) = leader_of(&nodes) {
                    return leader;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a leader is known");
        let lost = (leader + 1) % 3;
        let mut leading = nodes[leader].cluster.leading();
        leading.borrow_and_update();

        let loading = CancellationToken::new();
        let load = {
            let (cluster, loading) = (Arc::clone(&nodes[leader].cluster), loading.clone());
            tokio::spawn(async move {
                let mut n = 0u64;
                while !loading.is_cancelled() {
                    let _ = cluster
                        .proposer()
                        .propose(network(&format!("net-load-{n}")))
                        .await;
                    n += 1;
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(500)).await;

        relays[lost].lose();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let gone = nodes.remove(lost);
        gone.stop.cancel();
        gone.cluster.stop().await;
        drop(gone);
        relays[lost].back();
        let again = up(&common, lost, backs[lost], keep.path()).await;
        nodes.insert(lost, again);
        let lost_id = virtax_cluster::raft::id(nodes[lost].cluster.node().name());
        let mut most_behind = 0u64;
        let watching = tokio::time::Instant::now();
        let noticed = || {
            said.lines("the leader cannot bring a node up to date", fronts[lost]) > 0
        };
        // The lag is read at least once: a leader that says so before the
        // first read still counts how far behind the node is.
        loop {
            most_behind = most_behind.max(lag_of(&nodes[leader].cluster, lost_id));
            if noticed() || watching.elapsed() >= SOON {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let shown = noticed();
        loading.cancel();
        load.await.expect("the load ends");
        println!("while it was lost: shown as not following {shown}, at most {most_behind} entries behind");

        propose(&nodes[leader].cluster, network("net-after")).await;
        let reached = tokio::time::timeout(SOON, async {
            while !has(&nodes[lost].cluster, "net-after") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the node that was back had not the change made after it within {SOON:?}"
        );
        assert_eq!(leader_of(&nodes), Some(leader), "the leader is the same");
        assert!(shown, "the leader said the node was not following while it was lost");
        assert!(most_behind > 0, "the leader counted how far behind the node was");
        assert!(
            nodes[leader].cluster.not_following().is_empty(),
            "the node follows again"
        );
        assert_eq!(
            said.lines("the leader cannot bring a node up to date", fronts[lost]),
            1,
            "the leader says once that the node is not following"
        );
        assert_eq!(
            said.lines("answers again: it follows", fronts[lost]),
            1,
            "and once that it follows again"
        );
        assert!(
            !leading.has_changed().unwrap_or(true),
            "the leadership never moved meanwhile"
        );
        for node in &nodes {
            node.stop.cancel();
        }
        stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

/// A worker of `common`, named `worker-0` at `front`, its program serving at
/// `back`.
async fn learner(common: &Common, front: Ipv4Addr, back: Ipv4Addr, keep: &Path) -> Up {
    let worker = virtax_cluster::Worker {
        name: virtax_cluster::NodeName::from("worker-0".to_owned()),
        at: virtax_cluster::NodeAddress::from(front.to_string()),
    };
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(virtax_cluster::Learner::Worker(worker)),
            common.clone(),
            &keep.join("worker-0"),
        )
        .await
        .expect("the learner starts"),
    );
    let stop = CancellationToken::new();
    let at = SocketAddr::new(IpAddr::V4(back), ports::REPLICA);
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        at,
        stop.clone(),
    ));
    listening(at).await;
    Up { cluster, stop }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_stops_answering_while_its_one_control_node_waits_is_brought_up_to_date_once_back()
 {
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let [control_at, back, front] = [
            addresses(21, 1)[0],
            addresses(22, 1)[0],
            addresses(32, 1)[0],
        ];
        let common = common(&[control_at]);
        let stop = CancellationToken::new();
        let relay = Relay::new();
        tokio::spawn(relay.clone().serve(
            SocketAddr::new(IpAddr::V4(front), ports::REPLICA),
            SocketAddr::new(IpAddr::V4(back), ports::REPLICA),
            stop.clone(),
        ));
        let control = up(&common, 0, control_at, keep.path()).await;
        let worker = learner(&common, front, back, keep.path()).await;
        propose(&control.cluster, network("net-first")).await;
        agreed_on(&control.cluster, worker_joined_at(front)).await;
        control
            .cluster
            .learns(&virtax_cluster::Learner::Worker(virtax_cluster::Worker {
                name: virtax_cluster::NodeName::from("worker-0".to_owned()),
                at: virtax_cluster::NodeAddress::from(front.to_string()),
            }))
            .await
            .expect("the leader takes the learner");
        propose(&control.cluster, network("net-learned")).await;
        tokio::time::timeout(PATIENCE, async {
            while !has(&worker.cluster, "net-learned") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the worker learns");

        let loading = CancellationToken::new();
        let load = {
            let (cluster, loading) = (Arc::clone(&control.cluster), loading.clone());
            tokio::spawn(async move {
                let mut n = 0u64;
                while !loading.is_cancelled() {
                    let _ = cluster
                        .proposer()
                        .propose(network(&format!("net-load-{n}")))
                        .await;
                    n += 1;
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        relay.lose();
        tokio::time::sleep(Duration::from_millis(500)).await;
        worker.stop.cancel();
        worker.cluster.stop().await;
        drop(worker);
        relay.back();
        let again = learner(&common, front, back, keep.path()).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        loading.cancel();
        load.await.expect("the load ends");

        propose(&control.cluster, network("net-after")).await;
        let reached = tokio::time::timeout(SOON, async {
            while !has(&again.cluster, "net-after") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the worker that was back had not the change made after it within {SOON:?}"
        );
        again.stop.cancel();
        control.stop.cancel();
        stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_whose_way_to_the_leader_is_cut_while_it_waits_ends_within_seconds_and_the_next_is_agreed()
 {
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let backs = addresses(81, 3);
        let fronts = addresses(91, 3);
        let common = common(&fronts);
        let stop = CancellationToken::new();
        let mut proposals = Vec::new();
        for n in 0..3 {
            let (replica, nodes) = (Relay::new(), Relay::new());
            for (relay, port) in [(&replica, ports::REPLICA), (&nodes, ports::NODES)] {
                tokio::spawn(relay.clone().serve(
                    SocketAddr::new(IpAddr::V4(fronts[n]), port),
                    SocketAddr::new(IpAddr::V4(backs[n]), port),
                    stop.clone(),
                ));
            }
            proposals.push(nodes);
        }
        let mut nodes = Vec::new();
        for (n, back) in backs.iter().enumerate() {
            nodes.push(up(&common, n, *back, keep.path()).await);
        }
        propose(&nodes[0].cluster, network("net-first")).await;
        let leader = tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(leader) = leader_of(&nodes) {
                    return leader;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a leader is known");
        let follower = (leader + 1) % 3;
        propose(&nodes[follower].cluster, network("net-from-the-follower")).await;

        let returned = Arc::new(std::sync::Mutex::new(tokio::time::Instant::now()));
        let loading = CancellationToken::new();
        let load = {
            let (cluster, loading, returned) = (
                Arc::clone(&nodes[follower].cluster),
                loading.clone(),
                Arc::clone(&returned),
            );
            tokio::spawn(async move {
                let mut n = 0u64;
                while !loading.is_cancelled() {
                    let _ = cluster
                        .proposer()
                        .propose(network(&format!("net-load-{n}")))
                        .await;
                    *returned.lock().expect("unpoisoned") = tokio::time::Instant::now();
                    n += 1;
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        proposals[leader].lose();
        let cut = tokio::time::Instant::now();
        let ended = tokio::time::timeout(SOON, async {
            loop {
                let last = *returned.lock().expect("unpoisoned");
                if last > cut + Duration::from_millis(100) {
                    return last - cut;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        loading.cancel();
        println!("the change in flight when its way was cut ended after {ended:?}");
        assert!(
            ended.is_ok(),
            "the change in flight when its way to the leader was cut had not ended within {SOON:?}"
        );
        load.await.expect("the load ends");
        propose(&nodes[follower].cluster, network("net-after")).await;
        assert_eq!(leader_of(&nodes), Some(leader), "the leader is the same");
        for node in &nodes {
            node.stop.cancel();
        }
        stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

/// Three control nodes, each behind a relay of its own at its configured
/// address; the leader, and the relays by node.
struct Three {
    nodes: Vec<Up>,
    relays: Vec<Relay>,
    fronts: Vec<Ipv4Addr>,
    backs: Vec<Ipv4Addr>,
    common: Common,
    leader: usize,
    stop: CancellationToken,
}

async fn three(first: u8, keep: &Path) -> Three {
    let backs = addresses(first, 3);
    let fronts = addresses(first + 3, 3);
    let common = common(&fronts);
    let stop = CancellationToken::new();
    let relays: Vec<Relay> = (0..3).map(|_| Relay::new()).collect();
    for (n, relay) in relays.iter().enumerate() {
        for port in [ports::REPLICA, ports::NODES] {
            tokio::spawn(relay.clone().serve(
                SocketAddr::new(IpAddr::V4(fronts[n]), port),
                SocketAddr::new(IpAddr::V4(backs[n]), port),
                stop.clone(),
            ));
        }
    }
    let mut nodes = Vec::new();
    for (n, back) in backs.iter().enumerate() {
        nodes.push(up(&common, n, *back, keep).await);
    }
    propose(&nodes[0].cluster, network("net-first")).await;
    let leader = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(leader) = leader_of(&nodes) {
                return leader;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a leader is known");
    Three {
        nodes,
        relays,
        fronts,
        backs,
        common,
        leader,
        stop,
    }
}

impl Three {
    fn followers(&self) -> (usize, usize) {
        ((self.leader + 1) % 3, (self.leader + 2) % 3)
    }

    fn end(self) {
        for node in &self.nodes {
            node.stop.cancel();
        }
        self.stop.cancel();
    }
}

async fn reached(cluster: &Cluster, at: Position, within: Duration) -> bool {
    tokio::time::timeout(within, cluster.repository().reached(at))
        .await
        .is_ok_and(|reached| reached.is_ok())
}

fn store(n: usize, bytes: usize) -> Change {
    Change {
        change: Some(change::Change::CreateStore(
            virtax_cluster::proto::CreateStore {
                id: format!("store-{n}"),
                made: None,
                sealed: [(String::from("held"), vec![7u8; bytes])].into(),
                described: None,
            },
        )),
    }
}

/// What a slow node met: whether it was brought up to date, how many times
/// the leader said it was not following, and the bytes sent to it against
/// those sent to the other follower.
fn judged(said: &Said, cluster: &Three, slow: usize, other: usize) -> (usize, f64) {
    let lines = said.lines(
        "the leader cannot bring a node up to date",
        cluster.fronts[slow],
    );
    let carried = |n: usize| cluster.relays[n].shaping.carried.load(Ordering::Relaxed) as f64;
    (lines, carried(slow) / carried(other).max(1.0))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_whose_every_answer_comes_half_a_second_late_follows_and_is_sent_each_change_once()
 {
    let said = Said::listen();
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let cluster = three(101, keep.path()).await;
        let (slow, other) = cluster.followers();
        cluster.relays[slow].shaping.late_ms.store(500, Ordering::Relaxed);
        let leader = &cluster.nodes[cluster.leader].cluster;
        let mut last = Position::default();
        for n in 0..300 {
            last = propose(leader, network(&format!("net-late-{n}"))).await;
        }
        let up_to_date = reached(&cluster.nodes[slow].cluster, last, PATIENCE).await;
        let (lines, ratio) = judged(&said, &cluster, slow, other);
        println!("late: up to date {up_to_date}, said not following {lines} times, sent {ratio:.2} times what the other follower was");
        assert!(up_to_date, "the slow follower is brought up to date");
        assert_eq!(lines, 0, "the slow follower is never said not to follow");
        assert!(ratio < 1.5, "the slow follower is sent each change once: {ratio:.2}");
        cluster.end();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_a_slow_link_and_twenty_mebibytes_behind_follows_and_is_sent_each_change_once()
 {
    let said = Said::listen();
    tokio::time::timeout(Duration::from_secs(240), async {
        let keep = tempfile::tempdir().expect("a directory");
        let mut cluster = three(111, keep.path()).await;
        let (slow, other) = cluster.followers();
        let gone = cluster.nodes.remove(slow);
        gone.stop.cancel();
        gone.cluster.stop().await;
        drop(gone);
        let leader = Arc::clone(&cluster.nodes[if cluster.leader > slow { cluster.leader - 1 } else { cluster.leader }].cluster);
        let mut last = Position::default();
        for n in 0..80 {
            last = propose(&leader, store(n, 256 << 10)).await;
        }
        let before = said.lines("the leader cannot bring a node up to date", cluster.fronts[slow]);
        for relay in &cluster.relays {
            relay.shaping.carried.store(0, Ordering::Relaxed);
        }
        cluster.relays[slow].shaping.rate.store(1_000_000, Ordering::Relaxed);
        let again = up(&cluster.common, slow, cluster.backs[slow], keep.path()).await;
        cluster.nodes.insert(slow, again);
        let started = tokio::time::Instant::now();
        let up_to_date = reached(&cluster.nodes[slow].cluster, last, Duration::from_secs(150)).await;
        let lines = said.lines("the leader cannot bring a node up to date", cluster.fronts[slow]) - before;
        let carried = cluster.relays[slow].shaping.carried.load(Ordering::Relaxed);
        println!(
            "slow link: up to date {up_to_date} after {:?}, said not following {lines} more times, sent {:.1} MiB",
            started.elapsed(),
            carried as f64 / f64::from(1 << 20)
        );
        assert!(up_to_date, "the follower behind the slow link is brought up to date");
        assert_eq!(lines, 0, "and is not said not to follow once it is back");
        assert!(
            carried < 30 << 20,
            "and is sent its 20 MiB once, not again and again: {carried} bytes"
        );
        let _ = other;
        cluster.end();
    })
    .await
    .expect("the test finishes within four minutes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_whose_answer_now_and_then_waits_a_second_follows_and_is_sent_each_change_once()
{
    let said = Said::listen();
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let cluster = three(121, keep.path()).await;
        let (slow, other) = cluster.followers();
        cluster.relays[slow].shaping.stall_ms.store(1000, Ordering::Relaxed);
        cluster.relays[slow].shaping.stall_every.store(5, Ordering::Relaxed);
        let leader = &cluster.nodes[cluster.leader].cluster;
        let mut last = Position::default();
        for n in 0..300 {
            last = propose(leader, network(&format!("net-stalled-{n}"))).await;
        }
        let up_to_date = reached(&cluster.nodes[slow].cluster, last, PATIENCE).await;
        let (lines, ratio) = judged(&said, &cluster, slow, other);
        println!("stalls: up to date {up_to_date}, said not following {lines} times, sent {ratio:.2} times what the other follower was");
        assert!(up_to_date, "the stalling follower is brought up to date");
        assert_eq!(lines, 0, "the stalling follower is never said not to follow");
        assert!(ratio < 1.5, "the stalling follower is sent each change once: {ratio:.2}");
        cluster.end();
    })
    .await
    .expect("the test finishes within two minutes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_answers_heartbeats_and_no_change_is_said_once_not_to_follow_and_never_to_follow()
 {
    let said = Said::listen();
    tokio::time::timeout(Duration::from_secs(120), async {
        let keep = tempfile::tempdir().expect("a directory");
        let cluster = three(131, keep.path()).await;
        let (deaf, _) = cluster.followers();
        cluster.relays[deaf].shaping.mute_over.store(16 << 10, Ordering::Relaxed);
        let leader = &cluster.nodes[cluster.leader].cluster;
        for n in 0..20 {
            propose(leader, store(n, 64 << 10)).await;
        }
        tokio::time::sleep(Duration::from_secs(25)).await;
        let not = said.lines("the leader cannot bring a node up to date", cluster.fronts[deaf]);
        let again = said.lines("answers again: it follows", cluster.fronts[deaf]);
        let id = virtax_cluster::raft::id(cluster.nodes[deaf].cluster.node().name());
        let behind = lag_of(leader, id);
        println!("heartbeats only: said not following {not} times, following again {again} times, {behind} entries behind");
        assert_eq!(not, 1, "the leader says once that the node does not follow");
        assert_eq!(again, 0, "and never that it follows, as its heartbeats answer");
        assert!(behind > 0, "and the lag counts it behind");
        cluster.end();
    })
    .await
    .expect("the test finishes within two minutes");
}

/// worker-0's join at `at`, as control's join puts it in the record before
/// it makes it a learner of the raft: the leader keeps its raft's learners
/// to the record's members, so a learner no member names is taken out.
fn worker_joined_at(at: std::net::Ipv4Addr) -> virtax_cluster::proto::Change {
    virtax_cluster::proto::Change {
        change: Some(virtax_cluster::proto::change::Change::Join(
            virtax_cluster::proto::JoinNode {
                name: String::from("worker-0"),
                at: at.to_string(),
                kind: virtax_cluster::proto::NodeKind::Worker as i32,
                applies: Some(virtax_cluster::APPLIES),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            },
        )),
    }
}

/// Proposes `change` on `cluster` until it is agreed.
async fn agreed_on(cluster: &virtax_cluster::Cluster, change: virtax_cluster::proto::Change) {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while cluster.proposer().propose(change.clone()).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the join is agreed in time");
}

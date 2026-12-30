use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{Change, CreateNetwork, change};
use virtax_cluster::{Cluster, Common, Learner, Node, NodeAddress, NodeName, ports};

const PATIENCE: Duration = Duration::from_secs(20);

/// This test process's own addresses on loopback, one prefix for all of them.
static PREFIX: std::sync::LazyLock<Ipv4Addr> =
    std::sync::LazyLock::new(virtax_program::testing::loopback);

fn at(d: u8) -> Ipv4Addr {
    let [_, b, c, _] = PREFIX.octets();
    Ipv4Addr::new(127, b, c, d)
}

/// Three control nodes known at `first` and the two addresses after it.
fn common(first: u8) -> Common {
    let controls = (0..3)
        .map(|n| format!("{{ name = \"ctl-{n}\", at = \"{}\" }}", at(first + n)))
        .collect::<Vec<_>>()
        .join(", ");
    toml::from_str(&format!(
        "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node key\""
    ))
    .expect("the configuration reads")
}

/// Control node `n`, its replica served where the cluster knows it and its
/// nodes service at `nodes`.
async fn up(
    common: &Common,
    n: usize,
    nodes: IpAddr,
    keep: &Path,
    stop: &CancellationToken,
) -> Arc<Cluster> {
    let control = common.controls[n].clone();
    let address: IpAddr = control.at.as_str().parse().expect("an IP address");
    let cluster = Arc::new(
        Cluster::start(
            Node::Control(control.clone()),
            common.clone(),
            &keep.join(control.name.as_str()),
        )
        .await
        .expect("the control node starts"),
    );
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.nodes()),
        SocketAddr::new(nodes, ports::NODES),
        stop.clone(),
    ));
    cluster
}

async fn learner(
    common: &Common,
    address: Ipv4Addr,
    keep: &Path,
    stop: &CancellationToken,
) -> Arc<Cluster> {
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(worker_at(address)),
            common.clone(),
            &keep.join("worker-0"),
        )
        .await
        .expect("the learner starts"),
    );
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address.into(), ports::REPLICA),
        stop.clone(),
    ));
    cluster
}

fn worker_at(address: Ipv4Addr) -> Learner {
    Learner::Worker(virtax_cluster::Worker {
        name: NodeName::from("worker-0".to_owned()),
        at: NodeAddress::from(address.to_string()),
    })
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

async fn leading(controls: &[&Arc<Cluster>]) -> Arc<Cluster> {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(leader) = controls.iter().find(|cluster| cluster.is_leader()) {
                return Arc::clone(leader);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a control node leads")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_that_takes_no_connection_holds_no_proposal_up() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(10);
    let stop = CancellationToken::new();
    let full = tokio::net::TcpSocket::new_v4().expect("a socket");
    full.bind(SocketAddr::new(at(10).into(), ports::NODES))
        .expect("the full control node binds");
    let full = full.listen(0).expect("the full control node listens");
    let mut filling = Vec::new();
    for _ in 0..4 {
        let connecting = TcpStream::connect(SocketAddr::new(at(10).into(), ports::NODES));
        if let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_millis(200), connecting).await {
            filling.push(stream);
        }
    }
    let second = up(&common, 1, at(11).into(), keep.path(), &stop).await;
    let third = up(&common, 2, at(12).into(), keep.path(), &stop).await;
    leading(&[&second, &third]).await;
    let worker = learner(&common, at(13), keep.path(), &stop).await;
    assert!(
        worker.leader().is_none(),
        "the learner knows no leader: the full control node comes first"
    );

    let proposing = Instant::now();
    let proposed = tokio::time::timeout(PATIENCE, worker.proposer().propose(network("net-0")))
        .await
        .expect("the proposal is answered");
    assert!(
        proposed.is_ok(),
        "the leader takes the change: {proposed:?}"
    );
    assert!(
        proposing.elapsed() < Duration::from_secs(5),
        "a control node whose connection is never taken held the proposal up for {:?}",
        proposing.elapsed()
    );

    stop.cancel();
    drop((full, filling));
    for cluster in [&second, &third, &worker] {
        cluster.stop().await;
    }
}

/// Passes connections from `from` to `to`, holding back each answer for as
/// long as `slow` says.
async fn slowed(from: SocketAddr, to: SocketAddr, slow: watch::Receiver<Duration>) {
    let listener = TcpListener::bind(from)
        .await
        .expect("the slowing forwarder listens");
    while let Ok((inbound, _)) = listener.accept().await {
        let slow = slow.clone();
        tokio::spawn(async move {
            let Ok(outbound) = TcpStream::connect(to).await else {
                return;
            };
            let (mut inbound_read, mut inbound_write) = inbound.into_split();
            let (mut outbound_read, mut outbound_write) = outbound.into_split();
            let asked = tokio::io::copy(&mut inbound_read, &mut outbound_write);
            let answered = async {
                let mut buffer = vec![0; 64 << 10];
                while let Ok(read) = outbound_read.read(&mut buffer).await
                    && read > 0
                {
                    let held = *slow.borrow();
                    tokio::time::sleep(held).await;
                    if inbound_write.write_all(&buffer[..read]).await.is_err() {
                        return;
                    }
                }
            };
            let _ = tokio::join!(asked, answered);
        });
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leader_that_answers_slowly_but_is_heard_is_waited_for() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(20);
    let stop = CancellationToken::new();
    let mut controls = Vec::new();
    let mut slows = Vec::new();
    for n in 0..3u8 {
        let (slow, slowing) = watch::channel(Duration::ZERO);
        tokio::spawn(slowed(
            SocketAddr::new(at(20 + n).into(), ports::NODES),
            SocketAddr::new(at(24 + n).into(), ports::NODES),
            slowing,
        ));
        slows.push(slow);
        controls.push(
            up(
                &common,
                usize::from(n),
                at(24 + n).into(),
                keep.path(),
                &stop,
            )
            .await,
        );
    }
    let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
    let worker = learner(&common, at(28), keep.path(), &stop).await;
    tokio::time::timeout(PATIENCE, async {
        agreed_on(&leader, worker_joined_at(at(28))).await;
        while leader.learns(&worker_at(at(28))).await.is_err() || worker.leader().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the learner learns from the leader");
    let mut heard = leader
        .repository()
        .subscribe()
        .expect("a copy of the state");

    let led = controls
        .iter()
        .position(|cluster| Arc::ptr_eq(cluster, &leader))
        .expect("the leader is one of them");
    slows[led]
        .send(Duration::from_secs(3))
        .expect("the forwarder listens");
    let proposing = Instant::now();
    let proposed = tokio::time::timeout(PATIENCE, worker.proposer().propose(network("net-slow")))
        .await
        .expect("the proposal is answered");
    assert!(
        proposed.is_ok(),
        "a leader that is heard is waited for, however slowly it answers: {proposed:?}"
    );
    assert!(proposing.elapsed() >= Duration::from_secs(3));

    let mut taken = 0;
    while let Ok(Ok(agreed)) = tokio::time::timeout(Duration::from_secs(1), heard.recv()).await {
        if agreed.change == network("net-slow") {
            taken += 1;
        }
    }
    assert_eq!(taken, 1, "the change is agreed once");

    stop.cancel();
    for cluster in controls.iter().chain([&worker]) {
        cluster.stop().await;
    }
}

/// A report of `worker-0`, stamped `sequence`, of a machine the cluster does
/// not have: the cluster refuses it.
fn unknown_machine_waits(sequence: u64) -> Change {
    Change {
        change: Some(change::Change::Reported(virtax_cluster::proto::Reported {
            reported: Some(virtax_cluster::proto::reported::Reported::Waiting(
                virtax_cluster::proto::reported::Waiting {
                    machine: String::from("mch_nowhere"),
                    why: Some(String::from("waits")),
                },
            )),
            by: String::from("worker-0"),
            incarnation: 1,
            sequence,
            made_of: None,
        })),
    }
}

fn one_control(d: u8) -> Common {
    toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{}\" }}]\nkek = \"kek\"\nnode_key = \"node key\"",
        at(d)
    ))
    .expect("the configuration reads")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_report_sent_again_is_answered_with_what_it_came_to_and_never_written_twice() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(30);
    let stop = CancellationToken::new();
    let control = up(&common, 0, at(30).into(), keep.path(), &stop).await;
    leading(&[&control]).await;
    let worker = learner(&common, at(31), keep.path(), &stop).await;
    let mut heard = control
        .repository()
        .subscribe()
        .expect("a copy of the state");

    let report = unknown_machine_waits(1);
    let (at_first, first) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert!(
        matches!(&first, Some(virtax_cluster::apply::Outcome::Refused(refusal)) if refusal.detail_type == "virtax.machine.NoSuchMachine"),
        "{first:?}"
    );
    let (at_again, again) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert_eq!(
        again, first,
        "the repeat says it was refused, not a bare note"
    );
    assert!(
        at_again >= at_first,
        "answered at a position that has the report"
    );

    let mut written = 0;
    while let Ok(Ok(agreed)) = tokio::time::timeout(Duration::from_millis(500), heard.recv()).await
    {
        if agreed.change == report {
            written += 1;
        }
    }
    assert_eq!(
        written, 1,
        "the repeat is answered without writing it again"
    );

    stop.cancel();
    worker.stop().await;
    control.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_started_again_answers_a_repeat_as_repeated_which_an_older_worker_takes_as_done()
 {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(34);
    let stop = CancellationToken::new();
    let control = up(&common, 0, at(34).into(), keep.path(), &stop).await;
    leading(&[&control]).await;
    let worker = learner(&common, at(35), keep.path(), &stop).await;
    let report = unknown_machine_waits(1);
    let (at_first, first) = worker
        .proposer()
        .propose(report.clone())
        .await
        .expect("answered");
    assert!(matches!(
        first,
        Some(virtax_cluster::apply::Outcome::Refused(_))
    ));

    stop.cancel();
    control.stop().await;
    drop(control);
    let again_stop = CancellationToken::new();
    let control = up(&common, 0, at(34).into(), keep.path(), &again_stop).await;
    leading(&[&control]).await;

    let (at_again, again) = tokio::time::timeout(PATIENCE, async {
        loop {
            match worker.proposer().propose(report.clone()).await {
                Ok(answered) => return answered,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("answered");
    let again = again.expect("an outcome");
    assert!(
        virtax_cluster::told::is_repeated(&again),
        "a control node that no longer knows what the report came to says so: {again:?}"
    );
    assert!(
        matches!(again, virtax_cluster::apply::Outcome::Done(_)),
        "an older worker, which knows no such answer, takes it as done, as it took a note before"
    );
    assert!(at_again >= at_first, "the position has the report applied");

    again_stop.cancel();
    worker.stop().await;
    control.stop().await;
}

/// The first change agreed on `leader`, asked again while a leader just
/// chosen, among the clusters of the tests beside it, does not take it yet.
async fn first_agreed(leader: &Arc<Cluster>) {
    tokio::time::timeout(PATIENCE, async {
        while leader
            .proposer()
            .propose(network("net-first"))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the first change is agreed");
}

/// Proposes changes on `leader` one after another until `stop` is
/// cancelled, so that some are always on their way. A change refused is
/// followed by a short wait: once the leader refuses at once, a loop that
/// never waits would hold its thread of the runtime for ever, and with it
/// the timers every other task of the test waits on.
fn writing(leader: Arc<Cluster>, writer: usize, stop: CancellationToken) {
    tokio::spawn(async move {
        for n in 0.. {
            if stop.is_cancelled() {
                return;
            }
            let proposed = tokio::select! {
                proposed = leader.proposer().propose(network(&format!("net-{writer}-{n}"))) => proposed,
                () = stop.cancelled() => return,
            };
            if proposed.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });
}

/// Two of three control nodes stop while changes come in to the third,
/// which leads: the changes put to the others before then wait, as nobody
/// can know yet whether they will be made, but a change asked afterwards is
/// refused, as no leader, once the others would have chosen another leader;
/// it never waits behind them.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_left_alone_under_load_refuses_a_change_it_has_not_put_to_the_others() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(40);
    let stops: Vec<CancellationToken> = (0..3).map(|_| CancellationToken::new()).collect();
    let mut controls = Vec::new();
    for (n, stop) in stops.iter().enumerate() {
        let address = at(40 + u8::try_from(n).expect("three"));
        controls.push(up(&common, n, address.into(), keep.path(), stop).await);
    }
    let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
    first_agreed(&leader).await;
    let writers = CancellationToken::new();
    for writer in 0..8 {
        writing(Arc::clone(&leader), writer, writers.clone());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (n, control) in controls.iter().enumerate() {
        if !Arc::ptr_eq(control, &leader) {
            stops[n].cancel();
            control.stop().await;
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        leader.is_leader(),
        "the node left still takes itself to lead"
    );
    let asked = Instant::now();
    let late = tokio::time::timeout(PATIENCE, leader.proposer().propose(network("net-late")))
        .await
        .expect("a change asked after the majority is lost is answered");
    assert!(
        matches!(late, Err(virtax_cluster::NotProposed::NoLeader)),
        "and refused as no leader: {late:?}"
    );
    assert!(
        asked.elapsed() < Duration::from_secs(8),
        "within about as long as the others wait before choosing another leader, not {:?}",
        asked.elapsed()
    );
    writers.cancel();
    stops.iter().for_each(CancellationToken::cancel);
    leader.stop().await;
}

/// A single control node never refuses a change for want of others' answers,
/// however long it has led.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_control_node_never_refuses_a_change_for_want_of_others() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(50);
    let stop = CancellationToken::new();
    let alone = up(&common, 0, at(50).into(), keep.path(), &stop).await;
    let alone = leading(&[&alone]).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    for n in 0..6 {
        let proposed = tokio::time::timeout(
            PATIENCE,
            alone.proposer().propose(network(&format!("net-alone-{n}"))),
        )
        .await
        .expect("answered");
        assert!(proposed.is_ok(), "change {n}: {proposed:?}");
    }
    stop.cancel();
    alone.stop().await;
}

/// Two of three control nodes stop while `writers` propose to the third,
/// which leads, fewer than it lets be on their way at once; a change is
/// asked `after` that: what it came to, and how long it took.
async fn asked_when_left_alone(
    first: u8,
    writers: usize,
    after: Duration,
) -> (Result<(), virtax_cluster::NotProposed>, Duration) {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(first);
    let stops: Vec<CancellationToken> = (0..3).map(|_| CancellationToken::new()).collect();
    let mut controls = Vec::new();
    for (n, stop) in stops.iter().enumerate() {
        let address = at(first + u8::try_from(n).expect("three"));
        controls.push(up(&common, n, address.into(), keep.path(), stop).await);
    }
    let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
    first_agreed(&leader).await;
    let writing_stop = CancellationToken::new();
    for writer in 0..writers {
        writing(Arc::clone(&leader), writer, writing_stop.clone());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (n, control) in controls.iter().enumerate() {
        if !Arc::ptr_eq(control, &leader) {
            stops[n].cancel();
            control.stop().await;
        }
    }
    tokio::time::sleep(after).await;
    let asked = Instant::now();
    let late = tokio::time::timeout(PATIENCE, leader.proposer().propose(network("net-late")))
        .await
        .expect("a change asked after the majority is lost is answered");
    let took = asked.elapsed();
    writing_stop.cancel();
    stops.iter().for_each(CancellationToken::cancel);
    leader.stop().await;
    (late.map(drop), took)
}

/// A leader left alone with fewer changes on their way than it lets in at
/// once puts a change asked once its lease is over to openraft at once, and
/// openraft refuses it as no leader: the lane holds nothing up, and the
/// refusal is openraft's own, as quick with no writer as with some.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_whose_lease_is_over_has_openraft_refuse_a_change_at_once() {
    for (first, writers) in [(60, 0), (64, 2)] {
        let (late, took) = asked_when_left_alone(first, writers, Duration::from_secs(3)).await;
        assert!(
            matches!(late, Err(virtax_cluster::NotProposed::NoLeader)),
            "{writers} writers: refused as no leader: {late:?}"
        );
        assert!(
            took < Duration::from_secs(1),
            "{writers} writers: refused at once, not after {took:?}"
        );
    }
}

/// Two of three control nodes go while a change is put to them, within the
/// leader's lease: it is answered unknown within about as long as they wait
/// before choosing another leader, not left without an answer. Once they are
/// back the change is made or not, as the next majority decides; asked
/// again it is either made then or refused as there already, and never made
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_put_to_the_others_as_they_go_is_answered_unknown_and_made_at_most_once() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = common(70);
    let stops: Vec<CancellationToken> = (0..3).map(|_| CancellationToken::new()).collect();
    let mut controls = Vec::new();
    for (n, stop) in stops.iter().enumerate() {
        let address = at(70 + u8::try_from(n).expect("three"));
        controls.push(up(&common, n, address.into(), keep.path(), stop).await);
    }
    let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
    first_agreed(&leader).await;
    let others: Vec<usize> = (0..3)
        .filter(|n| !Arc::ptr_eq(&controls[*n], &leader))
        .collect();
    for n in &others {
        stops[*n].cancel();
        controls[*n].stop().await;
    }
    let asked = Instant::now();
    let late = tokio::time::timeout(PATIENCE, leader.proposer().propose(network("net-late")))
        .await
        .expect("a change put to the others as they go is answered");
    let took = asked.elapsed();
    assert!(
        matches!(late, Err(virtax_cluster::NotProposed::Unknown(_))),
        "it is answered unknown: {late:?}"
    );
    assert!(
        took < Duration::from_secs(5),
        "within about as long as the others wait before choosing another leader, not {took:?}"
    );
    let again: Vec<CancellationToken> = (0..3).map(|_| CancellationToken::new()).collect();
    for n in &others {
        let address = at(70 + u8::try_from(*n).expect("three"));
        controls[*n] = up(&common, *n, address.into(), keep.path(), &again[*n]).await;
    }
    let asked_again = tokio::time::timeout(PATIENCE, async {
        loop {
            let leader = leading(&controls.iter().collect::<Vec<_>>()).await;
            if let Ok(answered) = leader.proposer().propose(network("net-late")).await {
                return (leader, answered);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("asked again once the majority is back, the change is answered");
    let (leader, (at_again, outcome)) = asked_again;
    match outcome {
        Some(virtax_cluster::apply::Outcome::Done(_)) => {}
        Some(virtax_cluster::apply::Outcome::Refused(refusal)) => assert!(
            String::from_utf8_lossy(&refusal.detail).contains("a new id that nothing has"),
            "refused only as made already, its id taken: {refusal:?}"
        ),
        None => panic!("asked again, the change is answered with what it came to"),
    }
    leader
        .repository()
        .reached(at_again)
        .await
        .expect("the leader has what it answered");
    let (_, state) = leader.repository().agreed();
    assert!(
        state
            .table::<virtax_cluster::state::Networks>()
            .get(&String::from("net-late"))
            .is_some(),
        "the change is made, once"
    );
    for (n, control) in controls.iter().enumerate() {
        stops[n].cancel();
        again[n].cancel();
        control.stop().await;
    }
}

/// The control node's own Nodes service, holding the first change put to it
/// once `hold` is set, for ever: a handler that never answers, its
/// connection alive and answering pings, as a control node stopped in a
/// process that goes on leaves it.
#[derive(Clone)]
struct Holding<S> {
    inner: S,
    hold: Arc<std::sync::atomic::AtomicBool>,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Holding<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for Holding<S>
where
    S: tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tonic::codegen::BoxFuture<S::Response, S::Error>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), S::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
        let held = request.uri().path().ends_with("/Propose")
            && self.hold.swap(false, std::sync::atomic::Ordering::SeqCst);
        let answered = self.inner.call(request);
        Box::pin(async move {
            if held {
                std::future::pending::<()>().await;
            }
            answered.await
        })
    }
}

/// A worker's report whose call the leader's program never answers, its
/// connection left open, is proposed again once the leader is started anew
/// under the same name: it reaches the record within a second of the new
/// leader leading, where it waited before for as long as the old program
/// lived.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_caught_across_a_restart_of_the_one_control_node_is_proposed_again_at_once() {
    let keep = tempfile::tempdir().expect("a directory");
    let common = one_control(38);
    let address: IpAddr = at(38).into();
    let stop = CancellationToken::new();
    let control = Arc::new(
        Cluster::start(
            Node::Control(common.controls[0].clone()),
            common.clone(),
            &keep.path().join("ctl-0"),
        )
        .await
        .expect("the control node starts"),
    );
    let hold = Arc::new(std::sync::atomic::AtomicBool::new(false));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(control.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(Holding {
            inner: control.nodes(),
            hold: Arc::clone(&hold),
        }),
        SocketAddr::new(address, ports::NODES),
        stop.clone(),
    ));
    leading(&[&control]).await;
    let worker_stop = CancellationToken::new();
    let worker = learner(&common, at(39), keep.path(), &worker_stop).await;
    tokio::time::timeout(PATIENCE, async {
        agreed_on(&control, worker_joined_at(at(39))).await;
        while control.learns(&worker_at(at(39))).await.is_err() || worker.leader().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the learner learns from the leader");
    worker
        .proposer()
        .propose(unknown_machine_waits(1))
        .await
        .expect("answered");

    hold.store(true, std::sync::atomic::Ordering::SeqCst);
    let report = unknown_machine_waits(2);
    let proposing = {
        let worker = Arc::clone(&worker);
        let report = report.clone();
        tokio::spawn(async move {
            loop {
                match worker.proposer().propose(report.clone()).await {
                    Ok(answered) => return answered,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
    };
    tokio::time::timeout(PATIENCE, async {
        while hold.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the report reaches the leader's program, which holds it");

    stop.cancel();
    control.stop().await;
    drop(control);
    let again_stop = CancellationToken::new();
    let control = up(&common, 0, address, keep.path(), &again_stop).await;
    leading(&[&control]).await;
    let led = Instant::now();

    let (at, _) = tokio::time::timeout(PATIENCE, proposing)
        .await
        .expect("the report is answered once the leader is started anew")
        .expect("the proposing ends");
    assert!(
        led.elapsed() < Duration::from_secs(1),
        "answered {:?} after the new leader led",
        led.elapsed()
    );
    let (agreed, state) = control.repository().agreed();
    assert!(agreed >= at);
    assert!(
        state
            .table::<virtax_cluster::state::ReportedUpTo>()
            .in_order()
            .any(|row| row.node == "worker-0" && row.sequence >= 2),
        "the report is in the record"
    );

    again_stop.cancel();
    worker_stop.cancel();
    worker.stop().await;
    control.stop().await;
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

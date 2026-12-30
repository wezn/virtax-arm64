use std::net::{IpAddr, Ipv4Addr};

use tokio::sync::watch;

use super::*;
use crate::state::{HostName, HostTarget, Machine, Mode, View};

/// The cluster as a fake control would have it: what it was asked to wake.
#[derive(Default)]
struct Cluster {
    asked: Mutex<Vec<(MachineId, HostId)>>,
    /// Why it refuses a wake, when it does.
    refuses: Mutex<Option<String>>,
}

struct Asking(Arc<Cluster>);

impl Asker for Asking {
    fn wake(&self, machine: &MachineId, host: &HostId) -> Asked {
        self.0
            .asked
            .lock()
            .unwrap()
            .push((machine.clone(), host.clone()));
        let refused = self.0.refuses.lock().unwrap().clone();
        Box::pin(async move { refused.map_or(Ok(()), |why| Err(NotTaken::Refused(why))) })
    }
}

const AT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 64, 0, 3));

fn view(phase: Phase) -> Arc<View> {
    wanted(phase, None)
}

fn wanted(phase: Phase, wanted: Option<Phase>) -> Arc<View> {
    said(phase, wanted, None)
}

fn said(phase: Phase, wanted: Option<Phase>, waiting: Option<&str>) -> Arc<View> {
    Arc::new(View {
        machines: vec![Machine {
            id: MachineId::from("m"),
            address: Some(AT),
            on: None,
            phase,
            wanted,
            waiting: waiting.map(str::to_owned),
            nets: Vec::new(),
        }],
        ..Default::default()
    })
}

/// The machine as the cluster has it while it wakes it.
fn waking() -> Arc<View> {
    wanted(Phase::Hibernated, Some(Phase::Running))
}

fn not_running(reached: &Result<SocketAddr, Unreachable>) -> bool {
    matches!(
        reached,
        Err(Unreachable::NotRunning {
            phase: Phase::Hibernated,
            ..
        })
    )
}

fn host(wakes: bool) -> Host {
    Host {
        id: HostId::from("hst_one"),
        hostname: HostName::try_from(String::from("app.example.test")).unwrap(),
        mode: Mode::Pass,
        to: Some(HostTarget {
            machine: MachineId::from("m"),
            port: 80,
        }),
        from: None,
        proxy_protocol: false,
        wakes,
    }
}

fn wakes() -> (Wakes, Arc<Cluster>) {
    let cluster = Arc::new(Cluster::default());
    (Wakes::new(Arc::new(Asking(cluster.clone()))), cluster)
}

/// Connections for a hibernated machine's host that wakes are held for as
/// long as the cluster wakes it, the cluster is asked once however many
/// arrive meanwhile, and each goes on to the machine the moment this node's
/// view shows it running.
#[tokio::test(start_paused = true)]
async fn connections_are_held_while_the_machine_wakes_and_carried_on_once_it_runs() {
    let (wakes, cluster) = wakes();
    let (tell, learned) = watch::channel(view(Phase::Hibernated));
    let host = host(true);
    let held: Vec<_> = (0..3)
        .map(|_| {
            let (wakes, learned, host) = (wakes.clone(), learned.clone(), host.clone());
            tokio::spawn(async move { wakes.reach(&learned, &host).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    tell.send_replace(waking());
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(held.iter().all(|one| !one.is_finished()), "they are held");
    assert_eq!(
        *cluster.asked.lock().unwrap(),
        vec![(MachineId::from("m"), HostId::from("hst_one"))],
        "one wake for every connection that arrived while it wakes"
    );
    tell.send_replace(view(Phase::Running));
    for one in held {
        assert_eq!(one.await.unwrap().unwrap(), SocketAddr::new(AT, 80));
    }
}

/// A machine the cluster still wakes after WAKING is answered then as one
/// that does not answer, and a connection after that asks again.
#[tokio::test(start_paused = true)]
async fn a_machine_still_waking_after_the_most_is_answered_as_not_running() {
    let (wakes, cluster) = wakes();
    let (tell, learned) = watch::channel(view(Phase::Hibernated));
    let started = Instant::now();
    let held = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    tell.send_replace(waking());
    tokio::time::sleep(WAKING - Duration::from_secs(2)).await;
    assert!(!held.is_finished(), "held while it wakes");
    assert!(not_running(&held.await.unwrap()));
    assert!(started.elapsed() >= WAKING && started.elapsed() < WAKING + Duration::from_secs(1));
    assert_eq!(cluster.asked.lock().unwrap().len(), 1);
    tell.send_replace(view(Phase::Hibernated));
    let again = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(cluster.asked.lock().unwrap().len(), 2, "asked again later");
    drop(again);
}

/// A wake that is over before the machine runs has its held connections
/// answered at once: given up (no longer wanted running), the machine
/// hibernated or stopped again meanwhile, or the wake refused.
#[tokio::test(start_paused = true)]
async fn a_wake_that_is_over_has_its_held_connections_answered_at_once() {
    for after in [Some(Phase::Hibernated), None, Some(Phase::Stopped)] {
        let (wakes, _cluster) = wakes();
        let (tell, learned) = watch::channel(view(Phase::Hibernated));
        let held = {
            let (wakes, learned) = (wakes.clone(), learned.clone());
            tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
        };
        tokio::time::sleep(Duration::from_secs(1)).await;
        tell.send_replace(waking());
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(!held.is_finished(), "held while it wakes");
        tell.send_replace(wanted(Phase::Hibernated, after));
        let answered = Instant::now();
        let reached = held.await.unwrap();
        assert!(
            matches!(reached, Err(Unreachable::NotRunning { .. })),
            "{after:?}: {reached:?}"
        );
        assert_eq!(answered.elapsed(), Duration::ZERO, "{after:?}: at once");
    }
    let (wakes, cluster) = wakes();
    *cluster.refuses.lock().unwrap() = Some("the host does not wake".to_owned());
    let (_tell, learned) = watch::channel(view(Phase::Hibernated));
    let started = Instant::now();
    assert!(not_running(&wakes.reach(&learned, &host(true)).await));
    assert_eq!(started.elapsed(), Duration::ZERO, "a refused wake: at once");
}

/// A wake the cluster took, which this node's view never shows wanted
/// running, is given up after TAKEN, and its connections answered then.
#[tokio::test(start_paused = true)]
async fn a_wake_taken_but_never_seen_is_given_up_after_a_while() {
    let (wakes, cluster) = wakes();
    let (_tell, learned) = watch::channel(view(Phase::Hibernated));
    let started = Instant::now();
    assert!(not_running(&wakes.reach(&learned, &host(true)).await));
    assert!(started.elapsed() >= TAKEN && started.elapsed() < TAKEN + Duration::from_secs(1));
    let _ = wakes.reach(&learned, &host(true)).await;
    assert_eq!(cluster.asked.lock().unwrap().len(), 2, "asked again after");
}

/// At most MOST_HELD connections are held for one host: one more is answered
/// at once, and once one goes another is held again.
#[tokio::test(start_paused = true)]
async fn at_most_so_many_connections_are_held_for_a_host() {
    let (wakes, _cluster) = wakes();
    let (tell, learned) = watch::channel(view(Phase::Hibernated));
    let held: Vec<_> = (0..MOST_HELD)
        .map(|_| {
            let (wakes, learned) = (wakes.clone(), learned.clone());
            tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    tell.send_replace(waking());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(held.iter().all(|one| !one.is_finished()), "all held");
    let started = Instant::now();
    assert!(not_running(&wakes.reach(&learned, &host(true)).await));
    assert_eq!(started.elapsed(), Duration::ZERO, "one more: at once");
    let mut held = held;
    held.pop().unwrap().abort();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let another = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!another.is_finished(), "held again once one went");
    tell.send_replace(view(Phase::Running));
    assert_eq!(another.await.unwrap().unwrap(), SocketAddr::new(AT, 80));
    for one in held {
        assert_eq!(one.await.unwrap().unwrap(), SocketAddr::new(AT, 80));
    }
}

/// Only a hibernated machine is woken, and only for a host that wakes: a
/// stopped or a paused machine, or a host that does not wake, is answered at
/// once and the cluster is asked nothing.
#[tokio::test(start_paused = true)]
async fn only_a_hibernated_machine_of_a_host_that_wakes_is_woken() {
    let (wakes, cluster) = wakes();
    for (phase, wakes_it) in [
        (Phase::Stopped, true),
        (Phase::Paused, true),
        (Phase::Hibernated, false),
    ] {
        let (_tell, learned) = watch::channel(view(phase));
        let started = Instant::now();
        let reached = wakes.reach(&learned, &host(wakes_it)).await;
        assert!(
            matches!(reached, Err(Unreachable::NotRunning { phase: found, .. }) if found == phase)
        );
        assert_eq!(started.elapsed(), Duration::ZERO, "answered at once");
    }
    assert!(cluster.asked.lock().unwrap().is_empty());
    let (_tell, learned) = watch::channel(view(Phase::Running));
    assert_eq!(
        wakes.reach(&learned, &host(true)).await.unwrap(),
        SocketAddr::new(AT, 80)
    );
    assert!(
        cluster.asked.lock().unwrap().is_empty(),
        "a running one is not woken"
    );
}

/// What happens to a machine woken for a host, once it ran: none, or its
/// one connection left before it ran.
async fn woken_and_asleep_again(
    stays: bool,
) -> (Wakes, Arc<Cluster>, watch::Sender<Arc<View>>, Learned) {
    let (wakes, cluster) = wakes();
    let (tell, learned) = watch::channel(view(Phase::Hibernated));
    let first = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    if !stays {
        first.abort();
    }
    tell.send_replace(view(Phase::Running));
    match first.await {
        Ok(reached) => assert_eq!(reached.unwrap(), SocketAddr::new(AT, 80)),
        Err(left) => assert!(left.is_cancelled()),
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    tell.send_replace(view(Phase::Hibernated));
    (wakes, cluster, tell, learned)
}

/// The next connection for a machine that ran after it was woken and sleeps
/// again: the cluster is asked again, and it goes on to the machine once it
/// runs.
async fn woken_again_for_the_next(stays: bool) {
    let (wakes, cluster, tell, learned) = woken_and_asleep_again(stays).await;
    let next = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(cluster.asked.lock().unwrap().len(), 2, "asked again");
    tell.send_replace(view(Phase::Running));
    assert_eq!(next.await.unwrap().unwrap(), SocketAddr::new(AT, 80));
}

/// A machine that ran for the connection it was woken for, and sleeps again,
/// is woken again for the next connection, however soon.
#[tokio::test(start_paused = true)]
async fn a_machine_that_ran_and_sleeps_again_is_woken_for_the_next_connection() {
    woken_again_for_the_next(true).await;
}

/// So is one whose connection left before it ran.
#[tokio::test(start_paused = true)]
async fn a_machine_woken_for_a_connection_that_left_is_woken_again_once_it_slept() {
    woken_again_for_the_next(false).await;
}

/// What a machine's worker says while it wakes it (its memory being
/// brought, refreshed every second, or a start tried again) never ends the
/// wake: its held connections go on to the machine once it runs.
#[tokio::test(start_paused = true)]
async fn what_the_worker_says_while_it_wakes_a_machine_never_ends_the_wake() {
    let (wakes, _cluster) = wakes();
    let (tell, learned) = watch::channel(said(Phase::Hibernated, None, None));
    let held = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    for second in 0..8 {
        let words = format!("its memory is being brought from the pool: {second}.0 of 8.0 GiB");
        tell.send_replace(said(Phase::Hibernated, Some(Phase::Running), Some(&words)));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    tell.send_replace(said(
        Phase::Hibernated,
        Some(Phase::Running),
        Some("its memory could not be brought from the pool in time"),
    ));
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(!held.is_finished(), "words are no sign either way");
    tell.send_replace(view(Phase::Running));
    assert_eq!(
        held.await.unwrap().unwrap(),
        SocketAddr::new(AT, 80),
        "carried to the machine once it runs"
    );
}

/// From rules 14, a wake its worker gave up after its tries is in the
/// record as the machine wanted hibernated again, its phase never moved,
/// called off as a start, all in one change. The connections held for it
/// are answered then, as one still waking after the most is (not running),
/// and the next connection asks a wake anew.
#[tokio::test(start_paused = true)]
async fn a_wake_its_worker_gave_up_has_its_held_connections_answered_then() {
    use virtax_cluster::proto;
    use virtax_machine::proto::Phase as Recorded;
    let record = |wanted: Recorded, called_off: Option<proto::LastCalledOff>| {
        let placed = proto::Placed {
            id: "m".to_owned(),
            phase: Recorded::Hibernated.into(),
            wanted: wanted.into(),
            called_off,
            ..Default::default()
        };
        Arc::new(View {
            machines: vec![crate::cluster::machine(&placed)],
            ..Default::default()
        })
    };
    let (wakes, cluster) = wakes();
    let (tell, learned) = watch::channel(record(Recorded::Hibernated, None));
    let held: Vec<_> = (0..3)
        .map(|_| {
            let (wakes, learned) = (wakes.clone(), learned.clone());
            tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    tell.send_replace(record(Recorded::Running, None));
    tokio::time::sleep(Duration::from_secs(40)).await;
    assert!(
        held.iter().all(|one| !one.is_finished()),
        "held while it wakes"
    );
    tell.send_replace(record(
        Recorded::Hibernated,
        Some(proto::LastCalledOff {
            doing: proto::Doing::Start.into(),
            why: "the vmm could not be started: no room".to_owned(),
            at: None,
        }),
    ));
    let answered = Instant::now();
    for one in held {
        assert!(not_running(&one.await.unwrap()), "as at the most");
    }
    assert_eq!(answered.elapsed(), Duration::ZERO, "at once");
    assert_eq!(
        cluster.asked.lock().unwrap().len(),
        1,
        "one wake for all three"
    );
    let next = {
        let (wakes, learned) = (wakes.clone(), learned.clone());
        tokio::spawn(async move { wakes.reach(&learned, &host(true)).await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(cluster.asked.lock().unwrap().len(), 2, "the next asks anew");
    next.abort();
}

//! A machine switched here whose disks this worker cannot open (its
//! TakeOver fails, or is answered only after the worker stopped waiting):
//! the disks are given up and their follow ended before this worker says it
//! cannot run the machine, nothing of it is said or promised before, and
//! nothing here ever resumes them.

use super::prepared::prepared;
use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        ..Default::default()
    }
}

/// The worker the machine moved from says where it let the disk go: the
/// disk is to be taken over here, not warmed.
async fn handed_over(coming: &mut Coming) {
    coming
        .client
        .pushed(crate::proto::PushedRequest {
            machine: "m".into(),
            volume: "m.root".into(),
            through: 0,
            at: 0,
            left: Some(crate::proto::DiskLeft {
                live: "m.root.live".into(),
                sequence: 0,
                newest_slot: None,
                newest_at: None,
                ..Default::default()
            }),
            held: Vec::new(),
        })
        .await
        .expect("the disk is read up to where it was let go");
}

/// The switch is agreed, as a switch leaves the machine: on this worker,
/// arriving from worker-0, its volume open here.
fn switched_from_worker_0(coming: &Coming) {
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.arriving = Some("worker-0".into());
                m.phase = Phase::Running;
                m.wanted = Phase::Running;
            }
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                volume.open = Some("worker-1".into());
                volume.held = Some("worker-1".into());
            }
        })
        .unwrap();
}

/// The disk orders of m.root, in the order given.
fn disk_orders(coming: &Coming) -> Vec<&'static str> {
    coming
        .here
        .lock()
        .unwrap()
        .disks
        .iter()
        .filter(|(_, of)| of == "m.root")
        .map(|(what, _)| *what)
        .collect()
}

/// What this worker answers when the worker the machine moved from tells it
/// to run the machine, waited for at most a moment.
async fn told_to_run(coming: &mut Coming) -> Result<(), tonic::Status> {
    match tokio::time::timeout(
        Duration::from_secs(2),
        coming.client.run(crate::proto::RunRequest {
            machine: "m".into(),
            at: 1,
            sends_again: true,
        }),
    )
    .await
    {
        Ok(answered) => answered.map(|_| ()),
        Err(_) => Err(tonic::Status::deadline_exceeded("no answer yet")),
    }
}

/// Waits until this worker says it cannot run the machine.
async fn cannot_run(coming: &mut Coming, within: Duration) -> tonic::Status {
    tokio::time::timeout(within, async {
        loop {
            match told_to_run(coming).await {
                Err(status) if crate::work::cannot_run_there(&status).is_some() => return status,
                Ok(()) => panic!("the machine runs here"),
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("this worker says it cannot run the machine")
}

fn answer(coming: &Coming) -> crate::work::runs::Answer {
    crate::work::runs::answer(&coming.shared.runs, &MachineId::from("m"), None, false)
}

fn position(orders: &[&str], of: &str) -> usize {
    orders
        .iter()
        .position(|what| *what == of)
        .unwrap_or_else(|| panic!("no {of} in {orders:?}"))
}

#[tokio::test]
async fn a_take_over_that_fails_is_given_up_and_unfollowed_before_this_worker_says_it_cannot_run() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .here
        .lock()
        .unwrap()
        .take_over_fails
        .insert(String::from("m.root"));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    let refused = cannot_run(&mut coming, Duration::from_secs(15)).await;
    let why = crate::work::cannot_run_there(&refused).unwrap_or_default();
    assert!(why.contains("could not be opened"), "{why}");
    let orders = disk_orders(&coming);
    assert!(
        position(&orders, "take over failed") < position(&orders, "give up")
            && position(&orders, "give up") < position(&orders, "unfollow"),
        "given up, then unfollowed, before it cannot run: {orders:?}"
    );
    assert!(
        !orders.contains(&"resume"),
        "nothing here resumes a disk it gave up: {orders:?}"
    );
    assert!(
        !coming
            .here
            .lock()
            .unwrap()
            .warmed
            .contains(&String::from("m.root")),
        "the machine is never started here from its disks"
    );
    assert_eq!(
        answer(&coming),
        crate::work::runs::Answer::DoesNot,
        "once its disks are let go, this worker says it does not run the machine"
    );
    coming.end().await;
}

/// The TakeOver lands only after this worker stopped waiting for it: until
/// the GiveUp behind it is answered, nothing says or promises that the
/// machine does not run here; then it is given up, unfollowed, and only then
/// cannot run, and the disk is never resumed here.
#[tokio::test]
async fn a_take_over_that_lands_after_the_wait_is_given_up_before_this_worker_says_it_cannot_run() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    let lands = Instant::now() + Duration::from_secs(14);
    coming.here.lock().unwrap().take_over_late = Some((String::from("m.root"), lands));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !crate::work::runs::is_opening(&coming.shared.runs, &MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its disks are being opened here");
    while Instant::now() + Duration::from_secs(1) < lands {
        assert_eq!(
            answer(&coming),
            crate::work::runs::Answer::CannotTell,
            "nothing is said of the guest while a TakeOver ordered here may land"
        );
        if let Err(status) = told_to_run(&mut coming).await {
            assert!(
                crate::work::cannot_run_there(&status).is_none(),
                "no cannot-run while the TakeOver may land: {}",
                status.message()
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    cannot_run(&mut coming, Duration::from_secs(15)).await;
    let orders = disk_orders(&coming);
    assert!(
        position(&orders, "take over") < position(&orders, "give up")
            && position(&orders, "give up") < position(&orders, "unfollow"),
        "the late take-over, then its give-up, then the unfollow: {orders:?}"
    );
    assert!(
        !orders.contains(&"resume"),
        "the late take-over is never resumed here: {orders:?}"
    );
    assert_eq!(answer(&coming), crate::work::runs::Answer::DoesNot);
    coming.end().await;
}

/// Once the machine is back where it came from, a second move of it here
/// arrives as any move does: what was refused of the first is forgotten
/// with it.
#[tokio::test]
async fn a_second_move_after_one_whose_disks_could_not_be_opened_arrives() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .here
        .lock()
        .unwrap()
        .take_over_fails
        .insert(String::from("m.root"));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    cannot_run(&mut coming, Duration::from_secs(15)).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.arriving = None;
                m.moving = None;
            }
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                volume.open = Some("worker-0".into());
                volume.held = Some("worker-0".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while lock(&coming.shared.unopened).contains_key(&MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("what was refused of the first move is forgotten once it is back");
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.regions = vec![Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec!["m.again".into()],
                }];
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let expected = coming
                .client
                .expect(crate::proto::ExpectRequest {
                    position: 0,
                    regions: Vec::new(),
                    assets: false,
                    attempt: String::from("m-second"),
                    machine: "m".into(),
                    from: "worker-0".into(),
                    built: Some(built()),
                })
                .await;
            if expected.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the second move is expected here");
    coming.sent().await;
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if told_to_run(&mut coming).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the second move arrives: the machine runs here");
    coming.end().await;
}

/// Giving up what was made of the machine here fails (its memory is still in
/// use): its disks are let go all the same, before, and this worker says it
/// cannot run it.
#[tokio::test]
async fn disks_that_could_not_be_opened_are_let_go_even_when_the_machine_is_not_given_up() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .here
        .lock()
        .unwrap()
        .take_over_fails
        .insert(String::from("m.root"));
    coming.memory.0.lock().unwrap().in_use = Some(Arc::new(|| true));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    cannot_run(&mut coming, Duration::from_secs(30)).await;
    let orders = disk_orders(&coming);
    assert!(
        position(&orders, "give up") < position(&orders, "unfollow"),
        "{orders:?}"
    );
    assert!(!orders.contains(&"resume"), "{orders:?}");
    coming.memory.0.lock().unwrap().in_use = None;
    coming.end().await;
}

/// A person stops and starts the machine (the way out when the worker it
/// came from answers nobody): it is no longer on its way here from there, and
/// its start here is no longer refused for the take-over that failed.
#[tokio::test]
async fn a_machine_no_longer_arriving_from_where_it_came_is_not_refused_for_a_failed_take_over() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    coming
        .here
        .lock()
        .unwrap()
        .take_over_fails
        .insert(String::from("m.root"));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    cannot_run(&mut coming, Duration::from_secs(15)).await;
    assert!(lock(&coming.shared.unopened).contains_key(&MachineId::from("m")));
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.arriving = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while lock(&coming.shared.unopened).contains_key(&MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the failed take-over is forgotten once the machine is not arriving from there");
    coming.end().await;
}

/// This worker's program starts again while the machine's TakeOver still
/// runs in its storage server, which carries it on and tells it held once it
/// lands: the worker started again never says, before, that it cannot run
/// the machine nor that what was sent is lost; the volume is given up behind
/// the TakeOver, unfollowed, and only then does it say it cannot run it.
#[tokio::test]
async fn a_take_over_that_lands_after_this_worker_started_again_is_given_up_before_it_cannot_run() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    prepared(&coming.processes).await;
    let lands = Instant::now() + Duration::from_secs(12);
    coming.here.lock().unwrap().take_over_late = Some((String::from("m.root"), lands));
    handed_over(&mut coming).await;
    switched_from_worker_0(&coming);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !crate::work::runs::is_opening(&coming.shared.runs, &MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its disks are being taken over here");
    let mut restarted = super::restart_as(&mut coming, true).await;
    let ask =
        |client: &mut crate::proto::workers_client::WorkersClient<tonic::transport::Channel>| {
            let mut client = client.clone();
            async move {
                tokio::time::timeout(
                    Duration::from_secs(2),
                    client.run(crate::proto::RunRequest {
                        machine: "m".into(),
                        at: 1,
                        sends_again: true,
                    }),
                )
                .await
            }
        };
    while Instant::now() + Duration::from_secs(1) < lands {
        if let Ok(Err(status)) = ask(&mut restarted.client).await {
            assert!(
                crate::work::cannot_run_there(&status).is_none()
                    && status.code() != tonic::Code::NotFound,
                "nothing but not yet while its TakeOver may still land: {}",
                status.message()
            );
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Err(status)) = ask(&mut restarted.client).await
                && crate::work::cannot_run_there(&status).is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("once the landed TakeOver is given up, it says it cannot run the machine");
    let orders = disk_orders(&coming);
    assert!(
        position(&orders, "take over") < position(&orders, "give up")
            && position(&orders, "give up") < position(&orders, "unfollow"),
        "the TakeOver lands, is given up, then unfollowed: {orders:?}"
    );
    assert!(
        !orders.contains(&"resume"),
        "never resumed here: {orders:?}"
    );
    restarted.stop.cancel();
    let _ = restarted.working.await;
}

/// This worker's program starts again while a machine is on its way here,
/// and its storage server does not say what it holds: nothing is said of the
/// machine, neither that it runs nor that what was sent is lost, and the
/// worker says what it waits for.
#[tokio::test]
async fn a_worker_started_again_says_nothing_of_a_coming_machine_until_its_storage_server_says_what_it_holds()
 {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    prepared(&coming.processes).await;
    coming.here.lock().unwrap().never_sized = true;
    let mut restarted = super::restart_as(&mut coming, true).await;
    switched_from_worker_0(&coming);
    for _ in 0..10 {
        let told = tokio::time::timeout(
            Duration::from_secs(2),
            restarted.client.run(crate::proto::RunRequest {
                machine: "m".into(),
                at: 1,
                sends_again: true,
            }),
        )
        .await;
        if let Ok(Err(status)) = told {
            assert!(
                status.code() != tonic::Code::NotFound
                    && crate::work::cannot_run_there(&status).is_none(),
                "only not yet: {}",
                status.message()
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        !coming
            .here
            .lock()
            .unwrap()
            .disks
            .iter()
            .any(|(what, of)| *what == "give up" && of == "m.root"),
        "nothing is given up before the storage server says what it holds"
    );
    restarted.stop.cancel();
    let _ = restarted.working.await;
}

/// A machine this worker started again with, unsettled, whose last then comes
/// here and runs (its disks warmed, as after a send-again): once it runs, this
/// worker says it runs it, never that it cannot tell.
#[tokio::test]
async fn a_machine_unsettled_whose_last_comes_and_runs_is_said_to_run() {
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    lock(&coming.shared.unsettled).insert(MachineId::from("m"));
    crate::work::runs::opening(&coming.shared.runs, &MachineId::from("m"), true);
    coming.sent().await;
    prepared(&coming.processes).await;
    switched_from_worker_0(&coming);
    tokio::time::timeout(Duration::from_secs(15), async {
        while told_to_run(&mut coming).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the machine runs here");
    let said = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match answer(&coming) {
                crate::work::runs::Answer::Starting => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                said => return said,
            }
        }
    })
    .await
    .expect("its start is over");
    assert_eq!(
        said,
        crate::work::runs::Answer::Runs,
        "a machine that runs here is said to run here"
    );
    coming.end().await;
}

/// A machine switched here whose state holds a register this host's KVM does
/// not take can never run here: its restore in the vmm built ahead and its
/// start in another are refused for it alike. Its disks are given back, and
/// this worker says at once that it cannot run it, naming the register, so
/// that the worker it moved from asks it back now and holds it still no
/// longer than that: never for the few seconds it gives a worker that only
/// does not run it yet.
#[tokio::test]
async fn a_machine_whose_register_this_host_does_not_take_cannot_run_here_at_once() {
    let mut coming = coming_built(Some(built())).await;
    coming.sent().await;
    prepared(&coming.processes).await;
    *coming.processes.starts.not_taken.lock().unwrap() = Some(String::from("MSR 0x3a"));
    handed_over(&mut coming).await;
    let switched = Instant::now();
    switched_from_worker_0(&coming);
    let refused = cannot_run(&mut coming, Duration::from_secs(15)).await;
    let held = switched.elapsed();
    assert!(
        held < crate::work::BACK_AFTER,
        "it says so within {held:?} of the switch, before the worker it left would ask it back of its own ({:?})",
        crate::work::BACK_AFTER
    );
    let why = crate::work::cannot_run_there(&refused).unwrap_or_default();
    assert!(
        why.contains("this host does not take the machine's MSR 0x3a"),
        "{why}"
    );
    let orders = disk_orders(&coming);
    assert!(
        orders.contains(&"give up") && !orders.contains(&"resume"),
        "its disks are given back and never resumed here: {orders:?}"
    );
    assert_eq!(answer(&coming), crate::work::runs::Answer::DoesNot);
    coming.end().await;
}

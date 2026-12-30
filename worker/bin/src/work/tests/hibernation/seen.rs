//! A machine whose process was found gone is started again at once, whether
//! or not the cluster can be reached; but no capture of it is taken until
//! its worker has seen everything the cluster agreed before the new run
//! began. Every capture agreed by then may be of the run that ended, and is
//! never taken; one agreed after is of the new run, and is taken as any
//! other. The worker's own node is held back from applying here, so that a
//! capture agreed while the worker was away comes to it only after the
//! start again, every time.

use super::run::{kill_vmm, point_of, until_captures_let_go};
use super::*;

/// Holds the worker's own node before the next change the cluster agrees.
fn hold_node(staged: &Staged) -> virtax_cluster::apply_held::Held {
    let from = staged.control.repository().agreed().0.0 + 1;
    virtax_cluster::apply_held::hold(&staged.directory.path().join("worker"), from)
}

/// The point as the worker's own node has it.
fn seen_here(staged: &Staged, point: &str) -> Option<crate::state::Point> {
    crate::cluster::Cluster::state(&*staged.real)
        .points
        .get(&PointId::from(point))
        .cloned()
}

/// Whether a vmm holds `machine`.
fn vmm_holds(staged: &Staged, machine: &str) -> bool {
    staged
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .any(|(_, vmm)| {
            vmm.0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .is_some_and(|(held, _)| held.id == machine)
        })
}

/// Whether a vmm runs `machine`: holds it and has started it, so that a
/// worker stopped from then on finds its new run going on.
fn vmm_runs(staged: &Staged, machine: &str) -> bool {
    staged
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .any(|(_, vmm)| {
            vmm.0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .is_some_and(|(held, phase)| {
                    held.id == machine && *phase == i32::from(machine::Phase::Running)
                })
        })
}

/// Asks a capture of `machine` as `point`, and waits until the cluster has
/// agreed it.
async fn asked(staged: &Staged, machine: &str, point: &str) {
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: point.into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: format!("dsk-{point}"),
                    live: format!("lyr-{point}"),
                }],
            },
        ))
        .await;
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// What the worker says of `machine`'s captures.
fn captures_said(machine: &str) -> Option<String> {
    crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Capture)
}

/// The capture is agreed at the cluster while the worker is away, and its
/// own node has not applied it when the worker starts the machine again:
/// the machine runs again at once, the capture is never taken, and one asked
/// after is.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_agreed_while_the_worker_was_away_and_seen_only_after_the_start_again_is_never_taken()
 {
    let mut staged = Staged::up_applying(64, cluster::Applies { from: 5, to: 12 }).await;
    let machine = "mch-seen-late";
    staged.machine(machine, SMALL).await;
    staged.stop_worker().await;
    kill_vmm(&staged, machine).await;
    let held = hold_node(&staged);
    asked(&staged, machine, "pnt-seen-late").await;
    let agreed_at = staged.control.repository().agreed().0.0;
    assert!(
        seen_here(&staged, "pnt-seen-late").is_none(),
        "the worker's node has not applied the capture"
    );
    staged.start_worker();
    until(
        "the machine is started again while the worker's node is held",
        || vmm_holds(&staged, machine),
    )
    .await;
    let kept = staged.directory.path().join("held.json");
    until(
        "the worker proposes the marker its captures wait on",
        || crate::work::MARKERS.lock().unwrap().get(&kept).is_some(),
    )
    .await;
    assert!(seen_here(&staged, "pnt-seen-late").is_none(), "still held");
    // The node applies the capture, and nothing agreed after it: not the
    // marker proposed after the start again, so the capture waits.
    held.let_through(agreed_at + 1);
    until("the worker's node applies the capture", || {
        seen_here(&staged, "pnt-seen-late").is_some()
    })
    .await;
    until("the worker says the machine's captures wait", || {
        crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Held).is_some()
    })
    .await;
    assert_eq!(
        staged.states.last(machine),
        None,
        "no capture is taken of the machine while its captures wait"
    );
    drop(held);
    until("the worker says why the point is never taken", || {
        captures_said(machine).is_some_and(|said| {
            said.contains("it was agreed before this worker had seen all the cluster agreed before the machine's new run began")
        })
    })
    .await;
    until_captures_let_go(&staged, machine).await;
    let late = point_of(&staged, "pnt-seen-late").expect("the point is there");
    assert!(
        !late.ready && late.failed.is_none(),
        "never taken of the new run: {late:?}"
    );
    assert_eq!(staged.states.last(machine), None, "nothing was taken");
    staged.capture(machine, "pnt-seen-after").await;
    assert!(!point_of(&staged, "pnt-seen-late").expect("there").ready);
    staged.down().await;
}

/// The worker stops after it started the machine again and before its view
/// holds what the cluster agreed: at its next start the new run's vmm is
/// there, and the capture agreed while it was away is still never taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_stops_while_a_machine_s_captures_are_held_holds_them_again_when_it_starts() {
    let mut staged = Staged::up_applying(65, cluster::Applies { from: 5, to: 12 }).await;
    let machine = "mch-seen-again";
    staged.machine(machine, SMALL).await;
    staged.stop_worker().await;
    kill_vmm(&staged, machine).await;
    let held = hold_node(&staged);
    asked(&staged, machine, "pnt-seen-again").await;
    staged.start_worker();
    until(
        "the machine runs again while the worker's node is held",
        || vmm_runs(&staged, machine),
    )
    .await;
    staged.stop_worker().await;
    assert!(vmm_holds(&staged, machine), "the new run goes on");
    staged.start_worker();
    // Started again, it holds the machine's captures once more and proposes a
    // marker for them: its second under the same record.
    let kept = staged.directory.path().join("held.json");
    until(
        "the worker started again holds the captures and proposes its marker",
        || {
            crate::work::MARKERS
                .lock()
                .unwrap()
                .get(&kept)
                .is_some_and(|markers| *markers >= 2)
        },
    )
    .await;
    drop(held);
    until("the worker's node applies the capture", || {
        seen_here(&staged, "pnt-seen-again").is_some()
    })
    .await;
    until_captures_let_go(&staged, machine).await;
    let late = point_of(&staged, "pnt-seen-again").expect("the point is there");
    assert!(
        !late.ready && late.failed.is_none(),
        "never taken of the new run: {late:?}"
    );
    staged.capture(machine, "pnt-seen-again-after").await;
    staged.down().await;
}

/// As the one above, with the kept machines whose captures are held unread at
/// the next start: every machine there has its captures held, on the safe
/// side, and the capture agreed while the worker was away is never taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_held_machines_do_not_read_holds_every_machine_s_captures() {
    let mut staged = Staged::up_applying(68, cluster::Applies { from: 5, to: 12 }).await;
    let machine = "mch-seen-unread";
    staged.machine(machine, SMALL).await;
    staged.stop_worker().await;
    kill_vmm(&staged, machine).await;
    let held = hold_node(&staged);
    asked(&staged, machine, "pnt-seen-unread").await;
    staged.start_worker();
    until(
        "the machine runs again while the worker's node is held",
        || vmm_runs(&staged, machine),
    )
    .await;
    staged.stop_worker().await;
    assert!(vmm_holds(&staged, machine), "the new run goes on");
    std::fs::write(
        staged.directory.path().join("captures_held.json"),
        b"not what was kept",
    )
    .expect("written");
    staged.start_worker();
    // Started again, it holds the machine's captures once more and proposes a
    // marker for them: its second under the same record.
    let kept = staged.directory.path().join("held.json");
    until(
        "the worker started again holds the captures and proposes its marker",
        || {
            crate::work::MARKERS
                .lock()
                .unwrap()
                .get(&kept)
                .is_some_and(|markers| *markers >= 2)
        },
    )
    .await;
    drop(held);
    until("the worker's node applies the capture", || {
        seen_here(&staged, "pnt-seen-unread").is_some()
    })
    .await;
    until_captures_let_go(&staged, machine).await;
    let late = point_of(&staged, "pnt-seen-unread").expect("the point is there");
    assert!(
        !late.ready && late.failed.is_none(),
        "never taken of the new run: {late:?}"
    );
    staged.capture(machine, "pnt-seen-unread-after").await;
    staged.down().await;
}

/// A vmm that ends under a running worker, with a capture its node applies
/// only after the end: the cluster fails the point as the machine stops, and
/// it is never taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_seen_late_of_a_machine_whose_vmm_ended_under_its_worker_is_never_taken() {
    let staged = Staged::up(66).await;
    let machine = "mch-seen-end";
    staged.machine(machine, SMALL).await;
    let held = hold_node(&staged);
    asked(&staged, machine, "pnt-seen-end").await;
    kill_vmm(&staged, machine).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(held);
    until("the worker's node applies the capture", || {
        seen_here(&staged, "pnt-seen-end").is_some()
    })
    .await;
    let failed = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = point_of(&staged, "pnt-seen-end").and_then(|point| point.failed) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the point is failed");
    assert_eq!(
        failed,
        "its machine stopped before the point's state was kept"
    );
    assert!(!point_of(&staged, "pnt-seen-end").expect("there").ready);
    staged.down().await;
}

/// A hundred machines found gone in one pass are covered by one marker.
#[tokio::test(flavor = "multi_thread")]
async fn a_hundred_machines_found_gone_in_one_pass_propose_one_marker() {
    let mut staged = Staged::up(67).await;
    let machines: Vec<String> = (0..100).map(|n| format!("mch-gone-{n}")).collect();
    for machine in &machines {
        staged.machine(machine, SMALL).await;
    }
    staged.stop_worker().await;
    for machine in &machines {
        kill_vmm(&staged, machine).await;
    }
    staged.start_worker();
    until("every machine is started again", || {
        machines.iter().all(|machine| vmm_holds(&staged, machine))
    })
    .await;
    let held = staged.directory.path().join("held.json");
    let markers = || crate::work::MARKERS.lock().unwrap().get(&held).copied();
    until("a marker is proposed", || markers().is_some()).await;
    for machine in &machines {
        until_captures_let_go(&staged, machine).await;
    }
    assert_eq!(markers(), Some(1), "one marker for the pass");
    staged.down().await;
}

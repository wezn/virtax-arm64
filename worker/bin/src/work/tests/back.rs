//! A machine on its way to another worker that does not run it, asked back by
//! the worker it moved from, in the order the spec gives against sending it
//! again.

use super::handover::{BROUGHT_BACK, CALLED_OFF, RUNS_ASKED, hand_over_ending};
use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "root".into(),
            queues: 1,
        }],
        ..Default::default()
    }
}

fn asked_back(name: &str) -> usize {
    BROUGHT_BACK
        .lock()
        .unwrap()
        .iter()
        .filter(|asked| *asked == name)
        .count()
}

/// The worker a machine moved to does not run it and says it does not: the
/// worker it moved from asks the cluster to have it back once a few seconds
/// have passed, takes its disks and packets back and lets it run on here.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_the_other_worker_does_not_run_is_asked_back_and_runs_on_here() {
    let name = "prepared-never-runs-back";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(
        asked_back(name),
        1,
        "asked back once, under the second rules"
    );
    assert_eq!(
        handed.phases,
        vec![i32::from(machine::Phase::Running)],
        "it runs on here"
    );
    let volume = format!("{name}.root");
    assert!(
        !handed
            .here
            .lock()
            .unwrap()
            .disks
            .iter()
            .any(|(what, of)| *what == "give up" && *of == volume),
        "its disks are never given up here: they are this worker's again"
    );
}

/// A machine wanted hibernated by the time it is brought back is hibernated
/// from the copy this worker holds, not let run.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_wanted_hibernated_when_brought_back_is_hibernated_here_from_its_copy() {
    let name = "prepared-never-runs-back-sleeps";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1);
    let machine = &handed.state.machines[&MachineId::from(name)];
    assert_eq!(machine.wanted, Phase::Hibernated);
    let hibernating =
        crate::waiting::reason(&MachineId::from(name), crate::waiting::Source::Worker)
            .is_some_and(|why| why.contains("saved in the pool"));
    assert!(
        machine.phase == Phase::Hibernated || hibernating,
        "hibernated here from its copy, or being hibernated: {:?}",
        machine.phase
    );
    assert_eq!(
        crate::waiting::reason(&MachineId::from(name), crate::waiting::Source::Moved),
        None,
        "it no longer says it waits for the worker it moved to"
    );
    assert!(
        handed
            .phases
            .iter()
            .all(|phase| *phase != i32::from(machine::Phase::Running)),
        "never let run here: {:?}",
        handed.phases
    );
}

/// The worker it moved to says it does not run the machine, but runs it by
/// the time the cluster decides: the cluster refuses to bring it back, and
/// this worker gives up its copy once the other runs it. Until then it keeps
/// the disks it let go, as they were let go, and writes nothing to them; it
/// gives them up with its copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_the_cluster_does_not_bring_back_because_the_other_runs_it_is_given_up_here() {
    let name = "prepared-never-runs-said-not-but-runs";
    let handed = hand_over_ending(name, Some(built()), "worker-1").await;
    assert!(asked_back(name) >= 1, "asked back, and refused");
    let kept = handed.kept.expect("what worker-0 kept of it");
    assert!(
        kept.ended,
        "its copy here is given up once worker-1 runs it"
    );
    let volume = format!("{name}.root");
    let here = handed.here.lock().unwrap();
    assert!(
        !here
            .disks
            .iter()
            .any(|(what, of)| (*what == "give up" || *what == "resume") && *of == volume),
        "its disks are neither given up nor taken back while worker-1 has not said it runs it: {:?}",
        here.disks
    );
    assert!(
        here.dropped.contains(&volume),
        "its disks are given up here with its copy once worker-1 runs it: {:?}",
        here.dropped
    );
}

/// A machine brought back while it is being sent again is sent no more: the
/// sending in flight ends, nothing is sent after it, and the machine runs on
/// here.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_brought_back_while_it_is_sent_again_is_sent_no_more_and_runs_on_here() {
    let name = "prepared-again-lost-each-time-back-mid";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    let sent = LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, part, _)| machine == name && *part == 0)
        .count();
    assert_eq!(
        sent, 2,
        "its first last and the one sent again when it was brought back, no more"
    );
    assert_eq!(
        asked_back(name),
        0,
        "brought back by the cluster, not asked by this worker"
    );
    assert_eq!(handed.phases, vec![i32::from(machine::Phase::Running)]);
}

/// The worker it moved to first cannot say whether it runs the machine, then
/// says it does not: the machine is asked back again after a while, and
/// brought back. Its disks are never given up meanwhile, though the switch
/// was told to run there longer than a moving machine waits: they are taken
/// back as they were let go, never opened again from the pool.
#[tokio::test(flavor = "multi_thread")]
async fn a_back_that_could_not_be_settled_is_tried_again_and_brings_the_machine_back() {
    let name = "prepared-never-runs-back-tells-late";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    let asked = RUNS_ASKED
        .lock()
        .unwrap()
        .iter()
        .filter(|asked| *asked == name)
        .count();
    assert!(asked >= 2, "the other worker is asked again: {asked}");
    assert_eq!(asked_back(name), 1, "brought back on its second answer");
    assert_eq!(handed.phases, vec![i32::from(machine::Phase::Running)]);
    let volume = format!("{name}.root");
    let disks = handed.here.lock().unwrap().disks.clone();
    assert!(
        !disks
            .iter()
            .any(|(what, of)| *what == "give up" && *of == volume),
        "its disks are never given up while it can still be brought back: {disks:?}"
    );
    assert!(
        disks
            .iter()
            .any(|(what, of)| *what == "resume" && *of == volume),
        "its disks are taken back as they were let go: {disks:?}"
    );
}

/// A worker held up asks nothing back from its frozen view: the other worker
/// is not asked whether it runs the machine, and nothing is proposed.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_source_does_not_ask_a_machine_back() {
    let name = "prepared-held-at-switch-never-runs-back";
    let _handed = hand_over_ending(name, Some(built()), "worker-1").await;
    assert_eq!(asked_back(name), 0, "nothing is proposed");
    assert!(
        !RUNS_ASKED.lock().unwrap().iter().any(|asked| asked == name),
        "the other worker is not asked"
    );
}

/// The worker a machine moved to lost what was sent of it, and every sending
/// again fails there (as against a worker of the build before, which cannot
/// make the machine's regions after its switch): the machine is asked back,
/// brought back, and runs on here from its own copy, never lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_sending_again_fails_each_time_is_brought_back_and_runs_on_here() {
    let name = "prepared-never-runs-forgot-always-back";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1, "asked back once");
    assert_eq!(
        handed.phases,
        vec![i32::from(machine::Phase::Running)],
        "it runs on here"
    );
}

/// A switch undone is asked back and nothing else: the worker the machine
/// moved from reports nothing of it while the cluster has it on the other
/// worker, which the cluster would refuse, and the machine is brought back
/// and runs on here.
#[tokio::test(flavor = "multi_thread")]
async fn a_switch_undone_is_brought_back_with_nothing_of_it_reported_from_here() {
    let name = "prepared-never-runs-back-called-off";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1);
    assert_eq!(
        CALLED_OFF
            .lock()
            .unwrap()
            .iter()
            .filter(|of| *of == name)
            .count(),
        0,
        "no call-off of the move is reported from here"
    );
    assert_eq!(
        handed.phases,
        vec![i32::from(machine::Phase::Running)],
        "it runs on here"
    );
}

/// A cluster that applies every change as the cluster's own apply does, to
/// its agreed state: a report as the worker `node` makes it, and a
/// bring-back as `node` asks it. What it refuses is kept.
struct Applied {
    node: NodeName,
    agreed: Mutex<virtax_cluster::state::State>,
    refused: Mutex<Vec<String>>,
    sequence: std::sync::atomic::AtomicU64,
    changed: tokio::sync::watch::Sender<u64>,
}

impl Applied {
    /// At rules 8: `machine` switched to worker-1 from worker-0, arriving there,
    /// running as it is wanted; this cluster seen from worker-0.
    fn switched(machine: &str) -> Self {
        Self::switched_at(machine, 8)
    }

    /// As [`Applied::switched`], at `rules`.
    fn switched_at(machine: &str, rules: u32) -> Self {
        let mut agreed = virtax_cluster::state::State::default();
        virtax_cluster::rules::fifth::raised(&mut agreed);
        let _ = agreed.take_touched();
        let mut agreed = agreed.with_rules(rules);
        let mut placed = virtax_cluster::proto::Placed {
            id: machine.into(),
            on: Some("worker-1".into()),
            arriving: Some(virtax_cluster::proto::Arriving {
                from: "worker-0".into(),
            }),
            ..Default::default()
        };
        placed.set_wanted(virtax_machine::proto::Phase::Running);
        placed.set_phase(virtax_machine::proto::Phase::Running);
        crate::machines_held::put(&mut agreed, placed);
        Self {
            node: NodeName::from("worker-0"),
            agreed: Mutex::new(agreed),
            refused: Mutex::default(),
            sequence: std::sync::atomic::AtomicU64::new(0),
            changed: tokio::sync::watch::channel(0).0,
        }
    }

    fn apply(
        &self,
        change: virtax_cluster::proto::change::Change,
    ) -> Result<(), virtax_cluster::apply::Refusal> {
        let outcome = virtax_cluster::apply::apply_to(
            &mut self.agreed.lock().unwrap(),
            virtax_cluster::proto::Change {
                change: Some(change),
            },
        );
        self.changed.send_modify(|generation| *generation += 1);
        match outcome {
            virtax_cluster::apply::Outcome::Done(_) => Ok(()),
            virtax_cluster::apply::Outcome::Refused(refusal) => {
                self.refused.lock().unwrap().push(refusal.reason.clone());
                Err(refusal)
            }
        }
    }

    fn report(&self, change: &Change) -> Result<(), String> {
        let crate::reported::Reporting::Reported(mut reported) = crate::reported::reporting(change)
        else {
            return Err(format!("the cluster has no change for {change:?}"));
        };
        reported.by = self.node.0.clone();
        reported.incarnation = 1;
        reported.sequence = self
            .sequence
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.apply(virtax_cluster::proto::change::Change::Reported(reported))
            .map_err(|refusal| refusal.reason)
    }

    fn placed(&self, machine: &str) -> virtax_cluster::proto::Placed {
        self.agreed
            .lock()
            .unwrap()
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .cloned()
            .expect("the machine is in the agreed state")
    }
}

impl Cluster for Applied {
    fn node(&self) -> &NodeName {
        &self.node
    }

    fn state(&self) -> Arc<State> {
        Arc::new(State::new(64 * MIB, Vec::new()))
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn position(&self) -> u64 {
        *self.changed.borrow()
    }

    fn register(&self, change: Change) {
        let _ = self.report(&change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.report(&change)
    }

    async fn grant(
        &self,
        _: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        Err(crate::state::Refused::PoolFull)
    }

    async fn usage(&self, _: virtax_cluster::Usage) {}

    async fn runs_there(&self, _: &NodeName, _: &MachineId) -> Option<bool> {
        Some(false)
    }

    async fn bring_back(
        &self,
        machine: &MachineId,
        to: &NodeName,
    ) -> Result<(), crate::cluster::Unbrought> {
        self.apply(virtax_cluster::proto::change::Change::BringBack(
            virtax_cluster::proto::BringBack {
                machine: machine.0.clone(),
                from: self.node.0.clone(),
                to: to.0.clone(),
            },
        ))
        .map_err(|refusal| crate::cluster::Unbrought::Refused(refusal.reason))
    }
}

/// Against the cluster's own apply, at rules 8: the switch was agreed (the
/// machine on worker-1, arriving from here), worker-1 says it does not run
/// it, and this worker asks it back. The machine is back on this worker, as
/// it is wanted, and no report of this worker is refused on the way. A
/// worker that reported the move's call-off first, as the cluster takes from
/// no worker but the machine's, waited on a call-off that never came and
/// never asked it back.
#[tokio::test]
async fn a_machine_asked_back_is_back_here_by_the_cluster_s_own_apply() {
    let cluster = Applied::switched("mch_back");
    let back = crate::work::switch::ask_back(
        &cluster,
        &MachineId::from("mch_back"),
        &NodeName::from("worker-1"),
    )
    .await;
    assert_eq!(back, crate::work::switch::Back::Brought);
    let placed = cluster.placed("mch_back");
    assert_eq!(placed.on.as_deref(), Some("worker-0"), "it is back here");
    assert!(placed.arriving.is_none(), "it arrives nowhere any more");
    assert_eq!(
        placed.phase(),
        virtax_machine::proto::Phase::Running,
        "it runs on"
    );
    assert_eq!(
        cluster.refused.lock().unwrap().as_slice(),
        &[] as &[String],
        "nothing this worker said was refused"
    );
}

/// The cluster's own apply refuses this worker's report of a machine it has
/// on another worker, and so does the worker's stand-in for the cluster: no
/// test can again rest on a report the cluster would refuse.
#[tokio::test]
async fn a_report_of_a_machine_on_another_worker_is_refused_by_the_apply_and_by_the_stand_in() {
    let call_off = Change::Stayed {
        machine: MachineId::from("mch_back"),
        why: String::from("called off"),
        doing: crate::state::Doing::Move,
        point: None,
    };
    let applied = Applied::switched("mch_back");
    assert!(applied.decide(call_off.clone()).await.is_err());
    let directory = tempfile::tempdir().unwrap();
    let local = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 * MIB, Vec::new()),
    )
    .unwrap();
    local
        .change(|state| {
            state.machines.insert(
                MachineId::from("mch_back"),
                crate::state::Machine {
                    interrupt_controller: crate::state::InterruptController::GicV3,
                    most: None,
                    shape: Shape {
                        cpus: 1,
                        memory: MIB,
                        boot: "root".into(),
                        nets: Vec::new(),
                    },
                    boot: Boot::Kernel {
                        kernel: "/kernel".into(),
                        command_line: String::new(),
                        assets: None,
                    },
                    disks: Vec::new(),
                    on: Some("worker-1".into()),
                    phase: Phase::Running,
                    wanted: Phase::Running,
                    from: None,
                    regions: Vec::new(),
                    moving: None,
                    gently: None,
                    held_still_at_most: None,
                    ended: None,
                    arriving: Some("worker-0".into()),
                    begin: None,
                },
            );
        })
        .unwrap();
    let refused = local
        .decide(call_off)
        .await
        .expect_err("the stand-in refuses it as the cluster does");
    assert!(refused.contains("on worker-1"), "{refused}");
}

/// The regions of a machine sent again, which the switch let go, are the
/// worker's to tell that has the machine: the cluster's own apply takes them
/// from the worker it moved to, and refuses them from the one it moved from.
#[tokio::test]
async fn a_machine_s_regions_are_taken_from_the_worker_it_moved_to_and_not_from_the_one_it_left() {
    let regions = Change::Regions {
        machine: MachineId::from("mch_back"),
        regions: vec![crate::state::Region {
            at: 0,
            size: 64 * MIB,
            layers: vec![MemoryLayerName::from("mch_back.1")],
        }],
    };
    let source = Applied::switched("mch_back");
    assert!(
        source.decide(regions.clone()).await.is_err(),
        "the worker it moved from is refused"
    );
    let destination = Applied {
        node: NodeName::from("worker-1"),
        ..Applied::switched("mch_back")
    };
    destination
        .decide(regions)
        .await
        .expect("the worker it moved to tells them");
    assert!(destination.refused.lock().unwrap().is_empty());
}

/// The worker a machine moved to says it cannot run it (it could not open its
/// disks, and let go of all it had of them): the machine is asked back at
/// once, never sent again, has its disks again, and runs on here, the cluster
/// having it on this worker.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_disks_the_other_worker_cannot_open_is_asked_back_at_once_and_runs_on_here()
{
    let name = "prepared-never-runs-cannot-open-back";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1, "asked back once");
    let refused = super::CANNOT_RUN_SINCE.lock().unwrap()[name];
    let back = super::handover::BROUGHT_BACK_AT.lock().unwrap()[name];
    assert!(
        back.duration_since(refused) < crate::work::BACK_AFTER / 2,
        "asked back at once, not after the few seconds a worker that does not run it is given: {:?}",
        back.duration_since(refused)
    );
    let sent = LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, part, _)| machine == name && *part == 0)
        .count();
    assert_eq!(sent, 1, "never sent again: {sent} lasts");
    assert_eq!(
        handed.phases,
        vec![i32::from(machine::Phase::Running)],
        "it runs on here"
    );
    let machine = &handed.state.machines[&MachineId::from(name)];
    assert_eq!(
        machine.on,
        Some("worker-0".into()),
        "the cluster has it here"
    );
    assert_eq!(machine.arriving, None);
    let volume = format!("{name}.root");
    assert!(
        handed
            .here
            .lock()
            .unwrap()
            .disks
            .iter()
            .any(|(what, of)| *what == "resume" && *of == volume),
        "its disk is taken back as it was let go"
    );
}

/// A switch undone at the ninth rules, while a pass of the worker the machine
/// is brought back to decides from a view from before the bring-back: the
/// record has the volume and its live layer's places here again (one granted
/// to the layer since this worker's switch), the view still has them on
/// worker-1. This worker writes the layer again: nothing of it is given back.
#[tokio::test(flavor = "multi_thread")]
async fn a_switch_undone_gives_back_no_place_of_the_live_layer_it_writes_again() {
    let name = "prepared-never-runs-back-called-off-held-after-switch";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1, "the machine is brought back");
    assert!(!handed.gave_back, "a place of the live layer is given back");
}

/// The worker a machine moved to lost what was sent of it, takes it again,
/// and then reads nothing of its last, while its connection answers its
/// pings: the machine is asked back within the bound its last was sent
/// within, never held still here without an end, and runs on here.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_send_again_stalls_is_asked_back_within_its_last_s_bound() {
    let name = "prepared-again-lost-each-time-stalls-again-back";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    let back = super::handover::BROUGHT_BACK_AT
        .lock()
        .unwrap()
        .get(name)
        .copied()
        .expect("the machine is brought back");
    let stalled = STALLED_AT
        .lock()
        .unwrap()
        .get(name)
        .copied()
        .expect("the last sent again stalled there");
    assert!(
        back.duration_since(stalled) < Duration::from_secs(3),
        "brought back within the 1 s bound and the ask's own round trip: {:?} after the stall",
        back.duration_since(stalled)
    );
    assert_eq!(asked_back(name), 1, "asked back once");
    let sent = LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, part, _)| machine == name && *part == 0)
        .count();
    assert_eq!(sent, 2, "its first last and the one sent again, no more");
    assert_eq!(
        handed.phases,
        vec![i32::from(machine::Phase::Running)],
        "it runs on here"
    );
}

/// As above, and the worker it moved to then says nothing of whether it runs
/// the machine: the machine is not brought back, it is held still here, and
/// it says so while it waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_send_again_stalls_and_whose_other_worker_says_nothing_is_held_still_saying_so()
 {
    let name = "prepared-again-lost-each-time-stalls-again-silent";
    let _handed = hand_over_ending(name, Some(built()), "worker-1").await;
    let (waiting, held) = super::handover::SILENT
        .lock()
        .unwrap()
        .get(name)
        .cloned()
        .expect("the machine was looked at while it waits");
    assert_eq!(
        asked_back(name),
        0,
        "not brought back without the other worker's word"
    );
    assert_eq!(
        held,
        vec![i32::from(machine::Phase::Paused)],
        "held still here"
    );
    let told = crate::waiting::told(&MachineId::from(name));
    assert!(
        told.iter().flatten().any(|said| said
            .starts_with("held still: it moved to worker-1, which has not run it; asked back ")
            && said.contains("(worker-1 cannot say whether it runs the machine)")),
        "while it is asked back it says so: {told:?}"
    );
    let waiting = waiting.expect("the machine says why it waits");
    assert!(
        waiting.starts_with(
            "it moved to worker-1, which has not run it yet: this worker keeps it held still, with all of it, until worker-1 says it runs ("
        ),
        "{waiting}: past the move's end it is the still copy, saying it waits for the other worker"
    );
}

/// What the worker a machine arrives from says of why the machine waits is
/// refused below the fourteenth rules, by the cluster's own apply and by the
/// stand-in alike, and taken from them on: the line a machine held still
/// after its switch says reaches the record.
#[tokio::test]
async fn a_waiting_line_of_the_worker_a_machine_arrives_from_is_taken_from_the_fourteenth_rules() {
    let line = super::super::switch::waits_to_ask_back(
        &NodeName::from("worker-1"),
        1,
        "worker-1 cannot say whether it runs the machine",
        Duration::from_secs(1),
    );
    let waits = Change::Waiting {
        machine: MachineId::from("mch_back"),
        why: Some(line.clone()),
    };
    let below = Applied::switched_at("mch_back", 13);
    let refused = below
        .report(&waits)
        .expect_err("refused below the fourteenth");
    assert!(refused.contains("worker"), "{refused}");
    assert_eq!(below.placed("mch_back").waiting, None);
    let from = Applied::switched_at("mch_back", 14);
    from.report(&waits).expect("taken from the fourteenth");
    assert_eq!(
        from.placed("mch_back").waiting.as_deref(),
        Some(line.as_str())
    );

    let directory = tempfile::tempdir().unwrap();
    let local = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 * MIB, Vec::new()),
    )
    .unwrap();
    local
        .change(|state| {
            state.machines.insert(
                MachineId::from("mch_back"),
                crate::state::Machine {
                    interrupt_controller: crate::state::InterruptController::GicV3,
                    most: None,
                    shape: Shape {
                        cpus: 1,
                        memory: MIB,
                        boot: "root".into(),
                        nets: Vec::new(),
                    },
                    boot: Boot::Kernel {
                        kernel: "/kernel".into(),
                        command_line: String::new(),
                        assets: None,
                    },
                    disks: Vec::new(),
                    on: Some("worker-1".into()),
                    phase: Phase::Running,
                    wanted: Phase::Running,
                    from: None,
                    regions: Vec::new(),
                    moving: None,
                    gently: None,
                    held_still_at_most: None,
                    ended: None,
                    arriving: Some("worker-0".into()),
                    begin: None,
                },
            );
        })
        .unwrap();
    local.at_rules(13);
    assert!(
        local.decide(waits.clone()).await.is_err(),
        "the stand-in refuses it below the fourteenth"
    );
    local.at_rules(14);
    local
        .decide(waits)
        .await
        .expect("the stand-in takes it from the fourteenth");
}

/// A machine whose move is undone is pointed back at the device this worker
/// made for its net and gave it, the one its vmm opened: no other is made
/// for it, and none is named for it but that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_move_is_undone_is_pointed_back_at_its_own_device() {
    let name = "prepared-never-runs-forgot-always-back-net";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    assert_eq!(asked_back(name), 1, "brought back");
    let (taps, made) = &handed.taps;
    let own: Vec<&String> = taps.iter().filter(|tap| tap.starts_with("vx")).collect();
    let [own] = own.as_slice() else {
        panic!("one device of its own on worker-0: {taps:?}");
    };
    assert_eq!(*made, 1, "made once, at its start: {taps:?}");
    let pointed = crate::work::redirect::flips::tapped("worker-0", name);
    assert!(
        !pointed.is_empty(),
        "its address is pointed back here as it comes back"
    );
    assert!(
        pointed.iter().all(|tap| tap == *own),
        "and only ever at its own device {own}: {pointed:?}"
    );
}

/// A worker that could not open the machine's disks at the switch, and so
/// said it can never run it, is asked again at the next move: that cause
/// may pass, and only an Expect's refusal is kept for the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_after_a_switch_whose_disks_could_not_be_opened_is_tried_again() {
    let name = "prepared-never-runs-cannot-open-back-moved-again";
    let handed = hand_over_ending(name, Some(built()), "worker-0").await;
    let (pauses_before, _, _) = handed.twice.expect("moved twice");
    assert!(
        handed.pauses > pauses_before,
        "the second move goes to the switch again: {} pauses, {pauses_before} before it",
        handed.pauses
    );
    assert!(
        !handed
            .stayed
            .iter()
            .any(|why| why.contains("as it said before in this run of it")),
        "never called off for an earlier word: {:?}",
        handed.stayed
    );
}

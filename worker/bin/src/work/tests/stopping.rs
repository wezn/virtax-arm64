use super::handover::Peered;
use super::overtaken::{Step, eventually, holders};
use super::*;
use crate::work::stopping::Gate;

/// A worker whose program can be stopped and started again over the same
/// storage server, vmms, memory and cluster, as `systemctl restart` does with
/// a worker's program alone. Worker-1 answers at `worker-1.sock` only while a
/// test serves it there.
struct Restartable {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    processes: Arc<FakeProcesses>,
    memory: FakeMemory,
    here: Arc<Mutex<Here>>,
    serving: CancellationToken,
    stop: CancellationToken,
    working: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
    /// What the running program knows of whether it runs each machine: a
    /// fresh one at each start, as a program started again has.
    runs: crate::work::runs::Runs,
}

impl Restartable {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        let serving = CancellationToken::new();
        let here: Arc<Mutex<Here>> = Arc::default();
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: Arc::default(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.path().join("link.sock"), serving.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
        let mut restartable = Self {
            directory,
            local,
            processes: Arc::new(FakeProcesses::default()),
            memory: FakeMemory::default(),
            here,
            serving,
            stop: CancellationToken::new(),
            working: None,
            runs: crate::work::runs::Runs::default(),
        };
        restartable.start();
        restartable
    }

    fn start(&mut self) {
        let path = self.directory.path();
        let worker = Worker::new(Parts {
            cluster: Arc::new(Peered {
                local: self.local.clone(),
                peer: path.join("worker-1.sock"),
            }),
            link: Link::open(path.join("link.sock"), self.local.clone()),
            memory: Arc::new(self.memory.clone()),
            processes: self.processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: path.join("vmm"),
                blocks: path.join("blocks.sock"),
                held: path.join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets: Sockets::default(),
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap();
        self.runs = crate::work::runs::Runs::default();
        let worker = worker.with_runs(self.runs.clone()).unwrap();
        self.stop = CancellationToken::new();
        self.working = Some(tokio::spawn(worker.work(self.stop.clone())));
    }

    /// Stops the worker's program; its vmms and storage server run on.
    async fn stop(&mut self) {
        self.stop.cancel();
        if let Some(working) = self.working.take() {
            tokio::time::timeout(Duration::from_secs(30), working)
                .await
                .expect("the worker's program stops")
                .unwrap()
                .unwrap();
        }
    }

    /// Serves a worker-1 that says it runs every machine it is told to run.
    fn serve_worker_1(&self) -> CancellationToken {
        let (peers, _) = crate::peers::peers();
        let stop = CancellationToken::new();
        let (at, serving) = (self.directory.path().join("worker-1.sock"), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(TakesPages(
                        peers,
                        Arc::default(),
                    )),
                ),
                &at,
                serving,
            )
            .await
        });
        stop
    }

    async fn create(&self, machine: &str) {
        self.create_on(machine, Vec::new()).await;
    }

    async fn create_on(&self, machine: &str, nets: Vec<Net>) {
        self.create_as(machine, nets, None).await;
    }

    /// Makes `machine` begun as an oci machine is, with a Begin for its
    /// init.
    async fn create_begun(&self, machine: &str) {
        self.create_as(machine, Vec::new(), Some(begin_of(machine, &[])))
            .await;
    }

    async fn create_as(&self, machine: &str, nets: Vec<Net>, begin: Option<Vec<u8>>) {
        let volume = format!("{machine}.root");
        want(
            &self.local,
            Want::Volume {
                volume: volume.as_str().into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &self.local,
            Want::Create {
                machine: machine.into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets,
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: volume.as_str().into(),
                }],
                begin,
            },
        )
        .await;
        want(&self.local, phase_of(machine, Phase::Running)).await;
        eventually("the machine runs in a vmm", || {
            holders(&self.processes, machine) == 1
        })
        .await;
    }

    /// A change of the cluster that the work of every machine here looks at.
    async fn nudge(&self, name: &str) {
        want(
            &self.local,
            Want::Volume {
                volume: name.into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
    }

    /// The phase `machine` is in as its vmm says.
    fn in_vmm(&self, machine: &str) -> Option<i32> {
        self.processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                vmm.0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .filter(|(held, _)| held.id == machine)
                    .map(|(_, phase)| *phase)
            })
    }

    async fn end(mut self) {
        self.stop().await;
        self.serving.cancel();
    }
}

/// The program of a worker is stopped while the work of a running machine
/// waits on its vmm's answer, and the answer then comes as a broken channel
/// would give it: the stopping worker ends no vmm, the machine runs on in its
/// vmm, and the worker started again finds it there.
#[tokio::test]
async fn a_worker_stopped_while_a_machines_work_waits_on_its_vmm_ends_no_vmm() {
    let mut worker = Restartable::new().await;
    worker.create("stop-look").await;
    let processes = Arc::clone(&worker.processes);
    let gate = &processes.starts.gate;
    *gate.at.lock().unwrap() = Some(Step::Holding);
    worker.nudge("stop-look-nudge").await;
    tokio::time::timeout(Duration::from_secs(20), gate.reached.cancelled())
        .await
        .expect("the machine's work asks its vmm what it holds");
    worker.stop().await;
    worker
        .processes
        .starts
        .holding_fails
        .store(1, Ordering::SeqCst);
    gate.released.cancel();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        holders(&worker.processes, "stop-look"),
        1,
        "the stopping worker ends no vmm"
    );
    worker
        .processes
        .starts
        .holding_fails
        .store(0, Ordering::SeqCst);
    worker.start();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(holders(&worker.processes, "stop-look"), 1);
    assert_eq!(
        worker.in_vmm("stop-look"),
        Some(i32::from(machine::Phase::Running)),
        "the machine runs on in its vmm"
    );
    assert_eq!(
        worker.local.state().machines[&MachineId::from("stop-look")].phase,
        Phase::Running
    );
    worker.end().await;
}

/// A vmm that is there but answers a look as a broken channel would is not
/// taken for gone: the machine keeps its vmm and its phase, and is looked at
/// again.
#[tokio::test]
async fn a_look_that_fails_while_the_vmm_lives_leaves_the_machine_running_and_is_tried_again() {
    let worker = Restartable::new().await;
    worker.create("look-fails").await;
    let starts = &worker.processes.starts;
    let before = starts.holdings.load(Ordering::SeqCst);
    starts.holding_fails.store(1, Ordering::SeqCst);
    worker.nudge("look-fails-nudge").await;
    eventually("the look fails, and the machine is looked at again", || {
        starts.holding_fails.load(Ordering::SeqCst) == 0
            && starts.holdings.load(Ordering::SeqCst) >= before + 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        holders(&worker.processes, "look-fails"),
        1,
        "the vmm is not ended"
    );
    assert_eq!(
        worker.in_vmm("look-fails"),
        Some(i32::from(machine::Phase::Running))
    );
    assert_eq!(
        worker.local.state().machines[&MachineId::from("look-fails")].phase,
        Phase::Running
    );
    worker.end().await;
}

/// A vmm that does not answer the inventory of a worker started again keeps
/// its socket and is looked at again; the machine it holds is not started a
/// second time meanwhile.
#[tokio::test]
async fn a_vmm_that_does_not_answer_the_inventory_keeps_its_socket_and_its_machine() {
    let mut worker = Restartable::new().await;
    worker.create("unanswered").await;
    worker.stop().await;
    worker
        .processes
        .starts
        .holding_fails
        .store(1, Ordering::SeqCst);
    worker.start();
    eventually("the inventory asked the vmm", || {
        worker.processes.starts.holding_fails.load(Ordering::SeqCst) == 0
    })
    .await;
    worker.nudge("unanswered-nudge").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        holders(&worker.processes, "unanswered"),
        1,
        "the machine is not started in a second vmm"
    );
    let sockets = worker
        .processes
        .running
        .lock()
        .unwrap()
        .keys()
        .filter(|socket| socket.exists())
        .count();
    assert_eq!(
        sockets,
        worker.processes.count(),
        "every vmm keeps its socket"
    );
    assert_eq!(
        worker.in_vmm("unanswered"),
        Some(i32::from(machine::Phase::Running))
    );
    worker.end().await;
}

/// The disk of a machine whose vmm does not say what it holds after a
/// restart of the worker is never let go here, as if no machine here used
/// it, while that vmm has not answered.
#[tokio::test]
async fn a_vmm_that_answers_late_after_a_restart_keeps_its_machines_disk_held() {
    let mut worker = Restartable::new().await;
    worker.create("answers-late").await;
    let volume = "answers-late.root".to_owned();
    worker.stop().await;
    let starts = Arc::clone(&worker.processes.starts);
    starts.holding_fails.store(3, Ordering::SeqCst);
    worker.start();
    eventually("the vmm answered at last", || {
        starts.holding_fails.load(Ordering::SeqCst) == 0
    })
    .await;
    worker.nudge("answers-late-nudge").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    {
        let here = worker.here.lock().unwrap();
        let let_go: Vec<&(&str, String)> = here
            .disks
            .iter()
            .filter(|(_, disk)| *disk == volume)
            .collect();
        assert!(
            !here.dropped.contains(&volume) && let_go.is_empty(),
            "the disk of the machine its vmm holds is never let go here: dropped {:?}, let go {let_go:?}",
            here.dropped
        );
    }
    assert_eq!(
        worker.in_vmm("answers-late"),
        Some(i32::from(machine::Phase::Running))
    );
    worker.end().await;
}

/// A vmm that does not answer keeps only the disks of the machines that may
/// be its: a warm disk no machine of this worker has is dropped all the same.
#[tokio::test]
async fn a_vmm_that_answers_late_keeps_no_disk_of_no_machine_here() {
    let mut worker = Restartable::new().await;
    worker.create("late-beside").await;
    worker.stop().await;
    let idle = "nobodys.root".to_owned();
    worker.here.lock().unwrap().warmed.push(idle.clone());
    let starts = Arc::clone(&worker.processes.starts);
    starts.holding_fails.store(3, Ordering::SeqCst);
    worker.start();
    eventually("the idle disk is dropped", || {
        worker.here.lock().unwrap().dropped.contains(&idle)
    })
    .await;
    assert!(
        starts.holding_fails.load(Ordering::SeqCst) > 0,
        "dropped while the vmm had not answered yet"
    );
    eventually("the vmm answered at last", || {
        starts.holding_fails.load(Ordering::SeqCst) == 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let dropped = worker.here.lock().unwrap().dropped.clone();
    assert!(
        !dropped.contains(&"late-beside.root".to_owned()),
        "the machine's own disk is never dropped: {dropped:?}"
    );
    worker.end().await;
}

/// Leaves `machine` paused in its vmm on worker-0 while the cluster has it
/// running on worker-1, as a move whose switch was agreed does when the
/// program of worker-0 is stopped before the move's last step; then starts
/// worker-0's program again.
async fn a_still_copy(worker: &mut Restartable, machine: &str) {
    worker.create(machine).await;
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&worker.local, phase_of(machine, Phase::Paused)).await;
    eventually("the machine is paused in its vmm", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Paused))
    })
    .await;
    worker.stop().await;
    worker
        .local
        .change(|state| {
            let moved = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            moved.on = Some("worker-1".into());
            moved.wanted = Phase::Running;
            moved.phase = Phase::Running;
        })
        .unwrap();
    worker.start();
}

/// The still copy a move left is kept paused, and nothing resumes it, while
/// the worker the machine moved to does not say the machine runs there.
#[tokio::test]
async fn a_still_copy_is_never_resumed_while_the_worker_it_moved_to_does_not_say_it_runs() {
    let mut worker = Restartable::new().await;
    a_still_copy(&mut worker, "copy-kept").await;
    for n in 0..3 {
        worker.nudge(&format!("copy-kept-nudge-{n}")).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        holders(&worker.processes, "copy-kept"),
        1,
        "the copy is kept"
    );
    assert_eq!(
        worker.in_vmm("copy-kept"),
        Some(i32::from(machine::Phase::Paused)),
        "the copy is never resumed"
    );
    worker.end().await;
}

/// The still copy a move left is ended once the worker the machine moved to
/// says the machine runs there; it is never resumed before.
#[tokio::test]
async fn a_still_copy_is_ended_once_the_worker_it_moved_to_says_it_runs() {
    let mut worker = Restartable::new().await;
    let worker_1 = worker.serve_worker_1();
    a_still_copy(&mut worker, "copy-ended").await;
    for n in 0..20 {
        if holders(&worker.processes, "copy-ended") == 0 {
            break;
        }
        assert_eq!(
            worker.in_vmm("copy-ended"),
            Some(i32::from(machine::Phase::Paused)),
            "the copy is never resumed"
        );
        worker.nudge(&format!("copy-ended-nudge-{n}")).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        holders(&worker.processes, "copy-ended"),
        0,
        "the copy is ended once worker-1 says the machine runs there"
    );
    worker_1.cancel();
    worker.end().await;
}

/// The still copy a move left, found after this worker started again, is
/// sent again, whole, when the worker the machine moved to says it lost what
/// was sent of it, and is ended once that worker runs it; it is never
/// resumed meanwhile.
#[tokio::test]
async fn a_still_copy_whose_machine_the_other_worker_lost_is_sent_again_and_then_ended() {
    let mut worker = Restartable::new().await;
    let worker_1 = worker.serve_worker_1();
    a_still_copy(&mut worker, "copy-forgot-once").await;
    for n in 0..40 {
        if holders(&worker.processes, "copy-forgot-once") == 0 {
            break;
        }
        assert_eq!(
            worker.in_vmm("copy-forgot-once"),
            Some(i32::from(machine::Phase::Paused)),
            "the copy is never resumed"
        );
        worker.nudge(&format!("copy-forgot-once-nudge-{n}")).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let sent = super::LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, part, _)| machine == "copy-forgot-once" && *part == 0)
        .count();
    assert_eq!(sent, 1, "its state was sent again once");
    assert_eq!(
        holders(&worker.processes, "copy-forgot-once"),
        0,
        "the copy is ended once worker-1 runs the machine"
    );
    worker_1.cancel();
    worker.end().await;
}

/// A still copy ended because its machine was stopped tells the worker it
/// moved to that it is gone, so that a start there later is a cold one and
/// not refused for a memory that never comes.
#[tokio::test]
async fn a_still_copy_ended_by_a_stop_tells_the_worker_it_moved_to_that_it_is_gone() {
    let mut worker = Restartable::new().await;
    let worker_1 = worker.serve_worker_1();
    a_still_copy(&mut worker, "copy-never-runs-stopped").await;
    for n in 0..4 {
        worker
            .nudge(&format!("copy-never-runs-stopped-nudge-{n}"))
            .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(holders(&worker.processes, "copy-never-runs-stopped"), 1);
    assert!(
        !super::FORGOTTEN
            .lock()
            .unwrap()
            .iter()
            .any(|machine| machine == "copy-never-runs-stopped"),
        "nothing is forgotten while the copy is kept"
    );
    worker
        .local
        .change(|state| {
            state
                .machines
                .get_mut(&MachineId::from("copy-never-runs-stopped"))
                .unwrap()
                .wanted = Phase::Stopped;
        })
        .unwrap();
    for n in 0..20 {
        if super::FORGOTTEN
            .lock()
            .unwrap()
            .iter()
            .any(|machine| machine == "copy-never-runs-stopped")
        {
            break;
        }
        worker
            .nudge(&format!("copy-never-runs-stopped-stop-{n}"))
            .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        holders(&worker.processes, "copy-never-runs-stopped"),
        0,
        "the copy is ended by the stop"
    );
    assert_eq!(
        super::FORGOTTEN
            .lock()
            .unwrap()
            .iter()
            .filter(|machine| *machine == "copy-never-runs-stopped")
            .count(),
        1,
        "worker-1 is told once that the copy is gone"
    );
    worker_1.cancel();
    worker.end().await;
}

/// A worker started again beside a vmm whose guest runs says nothing of
/// whether it runs the machine, and promises nothing, until every vmm it found
/// has said what it holds; then it says it runs it.
#[tokio::test]
async fn a_worker_started_again_answers_whether_it_runs_a_machine_only_once_its_vmms_have_said() {
    let mut worker = Restartable::new().await;
    let id = MachineId::from("runs-survives");
    worker.create("runs-survives").await;
    want(&worker.local, phase_of("runs-survives", Phase::Running)).await;
    worker.stop().await;
    worker
        .processes
        .starts
        .holding_fails
        .store(usize::MAX, Ordering::SeqCst);
    worker.start();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        crate::work::runs::answer(&worker.runs, &id, Some(1), false),
        crate::work::runs::Answer::CannotTell,
        "its vmm has not said what it holds yet"
    );
    assert!(
        !crate::work::runs::promised(&worker.runs, &id),
        "nothing is promised"
    );
    worker
        .processes
        .starts
        .holding_fails
        .store(0, Ordering::SeqCst);
    eventually("it says it runs the machine once its vmm has said", || {
        crate::work::runs::answer(&worker.runs, &id, Some(1), false)
            == crate::work::runs::Answer::Runs
    })
    .await;
    worker.end().await;
}

/// A machine this worker finds running at its start has its Begin told
/// again, and its ends are asked only once init has answered it: one made
/// from another machine's point, whose Begin init had not answered when the
/// worker stopped, would otherwise hear the source machine's last end, which
/// init forgets only as it hears this machine's Begin.
#[tokio::test]
async fn a_machine_found_running_at_the_worker_s_start_has_its_ends_asked_only_once_init_answered_its_begin()
 {
    use super::ended::{asks, begin_later, end, has};
    let mut worker = Restartable::new().await;
    let machine = "found-unbegun";
    has(machine, Vec::new());
    worker.create_begun(machine).await;
    worker.stop().await;
    has(machine, vec![end(1, 9, true)]);
    begin_later(machine, true);
    let before = asks(machine).len();
    worker.start();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        asks(machine).len(),
        before,
        "nothing is asked of the machine found running before init answers its Begin told again"
    );
    begin_later(machine, false);
    eventually("its ends are asked once init answers its Begin", || {
        asks(machine).len() > before
    })
    .await;
    worker.end().await;
}

/// A still copy whose machine the worker it moved to loses every time it is
/// sent is sent again twice in all, then kept held still: the count of its
/// sendings outlives the passes that skip it while it is being sent.
#[tokio::test]
async fn a_still_copy_lost_every_time_it_is_sent_is_sent_again_twice_then_kept_held() {
    let mut worker = Restartable::new().await;
    let worker_1 = worker.serve_worker_1();
    a_still_copy(&mut worker, "copy-lost-each-time").await;
    let sent = || {
        super::LASTS
            .lock()
            .unwrap()
            .iter()
            .filter(|(machine, part, _)| machine == "copy-lost-each-time" && *part == 0)
            .count()
    };
    for n in 0..40 {
        assert_eq!(
            worker.in_vmm("copy-lost-each-time"),
            Some(i32::from(machine::Phase::Paused)),
            "the copy is never resumed"
        );
        worker
            .nudge(&format!("copy-lost-each-time-nudge-{n}"))
            .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(sent(), 2, "its state was sent again twice, and no more");
    assert_eq!(
        holders(&worker.processes, "copy-lost-each-time"),
        1,
        "the copy is kept held still"
    );
    worker_1.cancel();
    worker.end().await;
}

/// The stop's gate: once it is closed nothing is held still anew and no vmm
/// is ended, but by the work of a move whose machine runs where it moved;
/// the stop waits for the work that holds a machine still, and only for it.
#[tokio::test]
async fn a_closed_gate_holds_nothing_still_anew_and_lets_only_a_move_that_ran_there_end_its_vmm() {
    let gate = Arc::new(Gate::default());
    let mut moving = gate.hold(&MachineId::from("moving")).unwrap();
    let hibernating = gate.hold(&MachineId::from("hibernating")).unwrap();
    assert!(gate.may_end().is_ok() && moving.may_end().is_ok());
    let mut still = gate.close();
    still.sort();
    assert_eq!(
        still,
        vec![MachineId::from("hibernating"), MachineId::from("moving")]
    );
    assert!(gate.hold(&MachineId::from("other")).is_err());
    assert!(
        gate.may_end().is_err(),
        "no vmm is ended once the stop began"
    );
    assert!(moving.may_end().is_err() && hibernating.may_end().is_err());
    moving.ran_there();
    assert!(
        moving.may_end().is_ok(),
        "a move that runs where it moved ends its vmm here as its last step"
    );
    assert!(
        !gate
            .released_by(tokio::time::Instant::now() + Duration::from_millis(100))
            .await
    );
    let waiting = tokio::spawn({
        let gate = Arc::clone(&gate);
        async move {
            gate.released_by(tokio::time::Instant::now() + Duration::from_secs(10))
                .await
        }
    });
    drop(moving);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting.is_finished(),
        "the stop waits for every held machine"
    );
    drop(hibernating);
    assert!(waiting.await.unwrap());
}

/// A machine of this worker's left paused by a switch its program was stopped
/// in: the cluster still has it moving to worker-1, on `on`; when `released`,
/// the storage server says its disk is let go as it is.
async fn a_half_switch(worker: &mut Restartable, machine: &str, on: &str, released: bool) {
    worker.create_on(machine, eth0("10.64.0.9")).await;
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&worker.local, phase_of(machine, Phase::Paused)).await;
    eventually("the machine is paused in its vmm", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Paused))
    })
    .await;
    worker.stop().await;
    worker
        .local
        .change(|state| {
            let moving = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            moving.on = Some(on.into());
            moving.moving = (on == "worker-0").then(|| "worker-1".into());
            moving.wanted = Phase::Running;
            moving.phase = Phase::Running;
        })
        .unwrap();
    if released {
        worker
            .here
            .lock()
            .unwrap()
            .released_on_connect
            .push(format!("{machine}.root"));
    }
    worker.start();
}

fn resumed_disks(worker: &Restartable, machine: &str) -> usize {
    let volume = format!("{machine}.root");
    worker
        .here
        .lock()
        .unwrap()
        .disks
        .iter()
        .filter(|(what, of)| *what == "resume" && *of == volume)
        .count()
}

/// Stopped after its packets went to the other worker and before its disk
/// was let go: the next worker points its net here again and resumes it.
#[tokio::test]
async fn a_switch_cut_short_after_the_redirect_is_undone_and_the_machine_runs_on_here() {
    let mut worker = Restartable::new().await;
    a_half_switch(&mut worker, "half-redirected", "worker-0", false).await;
    eventually("the machine runs on here", || {
        worker.in_vmm("half-redirected") == Some(i32::from(machine::Phase::Running))
    })
    .await;
    let flips = crate::work::redirect::flips::of("half-redirected");
    assert!(
        flips
            .iter()
            .any(|flip| flip == "worker-0: half-redirected 10.64.0.9 here"),
        "its net's packets come here again: {flips:?}"
    );
    assert_eq!(
        resumed_disks(&worker, "half-redirected"),
        1,
        "every disk of the machine is taken back, let go or not, since a Release still under way may be told only later"
    );
    worker.end().await;
}

/// Stopped after its disk was let go and before the switch was proposed: the
/// next worker takes the disk back as it was let go before the machine runs.
#[tokio::test]
async fn a_switch_cut_short_after_the_release_takes_the_disk_back_before_the_machine_runs() {
    let mut worker = Restartable::new().await;
    a_half_switch(&mut worker, "half-released", "worker-0", true).await;
    eventually("the machine runs on here", || {
        worker.in_vmm("half-released") == Some(i32::from(machine::Phase::Running))
    })
    .await;
    assert_eq!(
        resumed_disks(&worker, "half-released"),
        1,
        "its disk is taken back as it was let go, once"
    );
    worker.end().await;
}

/// Stopped after the switch was proposed and agreed: the next worker learns
/// it from the cluster, keeps the copy as it is, and takes nothing back.
#[tokio::test]
async fn a_switch_cut_short_after_it_was_agreed_is_the_still_copy_and_nothing_is_taken_back() {
    let mut worker = Restartable::new().await;
    a_half_switch(&mut worker, "half-agreed", "worker-1", true).await;
    for n in 0..3 {
        worker.nudge(&format!("half-agreed-nudge-{n}")).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert_eq!(
        worker.in_vmm("half-agreed"),
        Some(i32::from(machine::Phase::Paused)),
        "the copy is never resumed"
    );
    assert_eq!(
        resumed_disks(&worker, "half-agreed"),
        0,
        "its disk is not taken back"
    );
    worker.end().await;
}

/// A machine of this worker's paused here, whose program stopped, and that
/// the cluster has since run elsewhere and ended as `phase`, then placed here
/// again to run: its vmm here is no run of it any more. When `released`, the
/// storage server says the disk is let go as it is. Answers the vmm's socket.
async fn outlived(
    worker: &mut Restartable,
    machine: &str,
    phase: Phase,
    released: bool,
    late: Option<Duration>,
) -> std::path::PathBuf {
    worker.create_on(machine, eth0("10.64.0.9")).await;
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&worker.local, phase_of(machine, Phase::Paused)).await;
    eventually("the machine is paused in its vmm", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Paused))
    })
    .await;
    worker.stop().await;
    let socket = held_at(worker, machine).expect("a vmm holds the machine");
    worker
        .local
        .change(|state| {
            let here = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            here.on = Some("worker-0".into());
            here.moving = None;
            here.wanted = Phase::Running;
            here.phase = phase;
        })
        .unwrap();
    if released {
        worker
            .here
            .lock()
            .unwrap()
            .released_on_connect
            .push(format!("{machine}.root"));
    }
    worker.here.lock().unwrap().tells_released_late = late;
    worker.start();
    socket
}

/// The socket of the vmm that holds `machine`, and the phase it holds it in.
fn held_at(worker: &Restartable, machine: &str) -> Option<std::path::PathBuf> {
    worker
        .processes
        .running
        .lock()
        .unwrap()
        .iter()
        .find_map(|(at, (_, vmm))| {
            vmm.0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .filter(|(held, _)| held.id == machine)
                .map(|_| at.clone())
        })
}

/// Whether the vmm at `socket` still holds `machine`.
fn still_holds(worker: &Restartable, socket: &std::path::Path, machine: &str) -> bool {
    worker
        .processes
        .running
        .lock()
        .unwrap()
        .get(socket)
        .is_some_and(|(_, vmm)| {
            vmm.0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .is_some_and(|(held, _)| held.id == machine)
        })
}

fn given_up_disks(worker: &Restartable, machine: &str) -> usize {
    let volume = format!("{machine}.root");
    worker
        .here
        .lock()
        .unwrap()
        .disks
        .iter()
        .filter(|(what, of)| *what == "give up" && *of == volume)
        .count()
}

/// The vmm is ended, never resumed, and nothing of the disk is taken back
/// from it; a disk let go here is given up.
async fn outlived_is_ended(machine: &str, phase: Phase, released: bool, late: Option<Duration>) {
    let mut worker = Restartable::new().await;
    let socket = outlived(&mut worker, machine, phase, released, late).await;
    eventually("the vmm that is no run of the machine is ended", || {
        !still_holds(&worker, &socket, machine)
    })
    .await;
    if released {
        eventually("the disk let go here is given up", || {
            given_up_disks(&worker, machine) > 0
        })
        .await;
    }
    assert_eq!(
        resumed_disks(&worker, machine),
        0,
        "nothing of its disk is taken back from it"
    );
    assert_eq!(
        given_up_disks(&worker, machine),
        usize::from(released),
        "a disk let go here is given up, once"
    );
    worker.end().await;
}

#[tokio::test]
async fn a_vmm_found_holding_a_machine_the_cluster_has_stopped_is_ended_never_resumed() {
    outlived_is_ended("outlived-stopped", Phase::Stopped, false, None).await;
}

#[tokio::test]
async fn a_vmm_found_holding_a_machine_the_cluster_has_stopped_gives_up_its_disk_let_go() {
    outlived_is_ended("outlived-stopped-released", Phase::Stopped, true, None).await;
}

#[tokio::test]
async fn a_vmm_found_holding_a_machine_the_cluster_has_hibernated_is_ended_never_resumed() {
    outlived_is_ended("outlived-hibernated", Phase::Hibernated, false, None).await;
}

#[tokio::test]
async fn a_vmm_found_holding_a_machine_the_cluster_has_hibernated_gives_up_its_disk_let_go() {
    outlived_is_ended(
        "outlived-hibernated-released",
        Phase::Hibernated,
        true,
        None,
    )
    .await;
}

/// A storage server that says late what it holds let go: the vmm waits for
/// its word, and the disk is given up all the same.
#[tokio::test]
async fn a_vmm_found_holding_a_machine_the_cluster_has_stopped_waits_to_hear_its_disk_let_go() {
    outlived_is_ended(
        "outlived-told-late",
        Phase::Stopped,
        true,
        Some(Duration::from_secs(2)),
    )
    .await;
}

/// A machine of this worker's whose disk the storage server here still holds
/// let go for a switch, and whose vmm ended with the worker's program; the
/// cluster has it here, in `phase`, wanted running. Its start gives the disk
/// up before it opens it, and the machine runs in a vmm of its own.
async fn let_go_with_no_vmm_is_given_up_at_the_start(machine: &str, phase: Phase) {
    let mut worker = Restartable::new().await;
    worker.create_on(machine, eth0("10.64.0.9")).await;
    worker.stop().await;
    let socket = held_at(&worker, machine).expect("a vmm holds the machine");
    crate::vmm::Processes::end(worker.processes.as_ref(), &socket, Duration::ZERO)
        .await
        .expect("the vmm ends");
    worker
        .local
        .change(|state| {
            let here = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            here.on = Some("worker-0".into());
            here.moving = None;
            here.wanted = Phase::Running;
            here.phase = phase;
        })
        .unwrap();
    worker
        .here
        .lock()
        .unwrap()
        .released_on_connect
        .push(format!("{machine}.root"));
    worker.start();
    eventually("the machine runs in a vmm of its own", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Running))
    })
    .await;
    assert_eq!(
        given_up_disks(&worker, machine),
        1,
        "the disk let go here is given up before the start opens it"
    );
    assert_eq!(
        resumed_disks(&worker, machine),
        0,
        "nothing of it is taken back"
    );
    worker.end().await;
}

#[tokio::test]
async fn a_disk_let_go_here_of_a_machine_stopped_since_is_given_up_before_its_start() {
    let_go_with_no_vmm_is_given_up_at_the_start("let-go-stopped", Phase::Stopped).await;
}

#[tokio::test]
async fn a_disk_let_go_here_of_a_machine_whose_vmm_ended_is_given_up_before_its_start() {
    let_go_with_no_vmm_is_given_up_at_the_start("let-go-ended", Phase::Running).await;
}

/// While the record still has the machine moving to another worker, a disk
/// let go here for that move is not given up until the cluster has agreed
/// that the move is called off: a copy of its switch may still be on its way,
/// and the call-off agreed first refuses it. This worker asks for the call-off
/// itself, so a move that nothing else calls off does not keep the machine
/// down for good: once it is agreed, the disk is given up and the machine
/// starts here.
#[tokio::test]
async fn a_disk_let_go_for_a_move_not_called_off_is_given_up_once_this_worker_calls_the_move_off() {
    let machine = "let-go-moving";
    let mut worker = Restartable::new().await;
    worker.create_on(machine, eth0("10.64.0.9")).await;
    worker.stop().await;
    let socket = held_at(&worker, machine).expect("a vmm holds the machine");
    crate::vmm::Processes::end(worker.processes.as_ref(), &socket, Duration::ZERO)
        .await
        .expect("the vmm ends");
    worker
        .local
        .change(|state| {
            let here = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            here.on = Some("worker-0".into());
            here.moving = Some("worker-1".into());
            here.wanted = Phase::Running;
            here.phase = Phase::Running;
        })
        .unwrap();
    worker
        .here
        .lock()
        .unwrap()
        .released_on_connect
        .push(format!("{machine}.root"));
    worker.start();
    eventually("the machine runs here once its move is called off", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Running))
    })
    .await;
    assert_eq!(
        worker.local.state().machines[&MachineId::from(machine)].moving,
        None,
        "the cluster has the move called off"
    );
    assert_eq!(
        given_up_disks(&worker, machine),
        1,
        "its disk is given up before the start opens it"
    );
    assert_eq!(resumed_disks(&worker, machine), 0);
    worker.end().await;
}

/// The machine then starts as any does, in a vmm of its own.
#[tokio::test]
async fn a_machine_stopped_elsewhere_whose_old_vmm_is_ended_starts_as_any_does() {
    let mut worker = Restartable::new().await;
    let socket = outlived(&mut worker, "outlived-starts", Phase::Stopped, true, None).await;
    eventually("the machine runs in a vmm of its own", || {
        held_at(&worker, "outlived-starts").is_some_and(|at| at != socket)
            && worker.in_vmm("outlived-starts") == Some(i32::from(machine::Phase::Running))
    })
    .await;
    assert!(!still_holds(&worker, &socket, "outlived-starts"));
    assert_eq!(resumed_disks(&worker, "outlived-starts"), 0);
    worker.end().await;
}

/// The undo has the cluster agree that the move is called off before it takes
/// anything back, so a switch the stopped program had handed to the leader
/// and that comes after it is refused: the machine is moving nowhere.
#[tokio::test]
async fn a_late_switch_after_the_undo_is_refused_and_the_machine_stays_here() {
    let mut worker = Restartable::new().await;
    a_half_switch(&mut worker, "half-late", "worker-0", true).await;
    eventually("the machine runs on here", || {
        worker.in_vmm("half-late") == Some(i32::from(machine::Phase::Running))
    })
    .await;
    assert_eq!(
        worker.local.state().machines[&MachineId::from("half-late")].moving,
        None,
        "the cluster has the move called off"
    );
    let late = worker
        .local
        .switch(
            crate::state::Switch {
                machine: MachineId::from("half-late"),
                from: "worker-0".into(),
                to: "worker-1".into(),
                volumes: Vec::new(),
            },
            std::time::Instant::now(),
        )
        .await;
    assert!(
        matches!(late, Err(crate::cluster::Unswitched::Refused(_))),
        "a switch after the call-off is refused: {late:?}"
    );
    assert_eq!(
        worker.local.state().machines[&MachineId::from("half-late")].on,
        Some("worker-0".into())
    );
    worker.end().await;
}

/// Leaves `machine` as [`a_still_copy`] does, but arriving on worker-1 from
/// here, as a switch agreed and not yet run there leaves it.
async fn an_arriving_still_copy(worker: &mut Restartable, machine: &str) {
    a_still_copy(worker, machine).await;
    worker
        .local
        .change(|state| {
            let moved = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            moved.arriving = Some("worker-0".into());
        })
        .unwrap();
}

/// Waits until the still copy of `machine` is brought back here.
async fn brought_back(worker: &Restartable, machine: &str) {
    for n in 0..60 {
        if super::handover::BROUGHT_BACK
            .lock()
            .unwrap()
            .iter()
            .any(|back| back == machine)
        {
            return;
        }
        worker.nudge(&format!("{machine}-nudge-{n}")).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("{machine} is never asked back");
}

/// The still copy's pass asks to have the machine back and nothing else: it
/// reports nothing of a machine the cluster has on another worker, which the
/// cluster would take from no worker but that one.
#[tokio::test]
async fn a_still_copy_asked_back_is_brought_back_and_reports_nothing_of_the_machine() {
    let mut worker = Restartable::new().await;
    let worker_1 = worker.serve_worker_1();
    let name = "copy-never-runs-back";
    an_arriving_still_copy(&mut worker, name).await;
    brought_back(&worker, name).await;
    assert_eq!(
        super::handover::CALLED_OFF
            .lock()
            .unwrap()
            .iter()
            .filter(|off| *off == name)
            .count(),
        0,
        "no call-off of the move is reported from here"
    );
    worker_1.cancel();
    worker.end().await;
}

/// A wanted stop whose vmm cannot be ended yet neither lets the machine's
/// disks go nor says it stopped; a later pass ends it, and then it is.
#[tokio::test]
async fn a_stop_whose_vmm_does_not_end_is_said_only_once_a_later_pass_ends_it() {
    let worker = Restartable::new().await;
    worker.create("end-fails").await;
    worker.processes.ends_fail.store(true, Ordering::SeqCst);
    want(
        &worker.local,
        Want::Want {
            machine: "end-fails".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_ne!(
        worker.local.state().machines[&MachineId::from("end-fails")].phase,
        Phase::Stopped,
        "not said stopped while its vmm does not end"
    );
    assert_eq!(
        holders(&worker.processes, "end-fails"),
        1,
        "its vmm is there"
    );
    let volume = String::from("end-fails.root");
    let let_go = |worker: &Restartable| {
        let here = worker.here.lock().unwrap();
        here.dropped.contains(&volume) || here.disks.iter().any(|(_, disk)| *disk == volume)
    };
    assert!(
        !let_go(&worker),
        "its disks are not let go while its vmm may still write"
    );
    worker.processes.ends_fail.store(false, Ordering::SeqCst);
    want(&worker.local, phase_of("end-fails", Phase::Stopped)).await;
    assert!(let_go(&worker), "and then its disks are let go");
    assert_eq!(
        holders(&worker.processes, "end-fails"),
        0,
        "a later pass ends it"
    );
    worker.end().await;
}

/// A vmm there that says nothing at all is hung whole: a machine wanted
/// stopped is given up from it after as many looks as a vmm may take no
/// connection, and is said stopped.
#[tokio::test]
async fn a_machine_wanted_stopped_whose_vmm_says_nothing_is_given_up_from_it() {
    let worker = Restartable::new().await;
    worker.create("hung-stop").await;
    worker
        .processes
        .starts
        .holding_fails
        .store(usize::MAX, Ordering::SeqCst);
    want(
        &worker.local,
        Want::Want {
            machine: "hung-stop".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&worker.local, phase_of("hung-stop", Phase::Stopped)).await;
    assert_eq!(
        holders(&worker.processes, "hung-stop"),
        0,
        "its vmm is ended"
    );
    worker
        .processes
        .starts
        .holding_fails
        .store(0, Ordering::SeqCst);
    worker.end().await;
}

/// A machine wanted running whose vmm says nothing keeps its vmm: it is
/// looked at again, however many looks find it silent.
#[tokio::test]
async fn a_machine_wanted_running_whose_vmm_says_nothing_keeps_it() {
    let worker = Restartable::new().await;
    worker.create("hung-run").await;
    let starts = &worker.processes.starts;
    let before = starts.holdings.load(Ordering::SeqCst);
    starts.holding_fails.store(usize::MAX, Ordering::SeqCst);
    for nudge in 0..6 {
        worker.nudge(&format!("hung-run-nudge-{nudge}")).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    eventually("several looks find it silent", || {
        starts.holdings.load(Ordering::SeqCst) >= before + 4
    })
    .await;
    assert_eq!(
        holders(&worker.processes, "hung-run"),
        1,
        "the vmm is not ended"
    );
    assert_eq!(
        worker.local.state().machines[&MachineId::from("hung-run")].phase,
        Phase::Running
    );
    starts.holding_fails.store(0, Ordering::SeqCst);
    worker.end().await;
}

/// A vmm that answers what it holds with an error is not hung, however many
/// looks it answers so: a machine wanted stopped is not given up from it.
#[tokio::test]
async fn a_vmm_that_answers_with_an_error_is_not_taken_for_one_hung() {
    let worker = Restartable::new().await;
    worker.create("refuses").await;
    let starts = &worker.processes.starts;
    starts.holding_refuses.store(true, Ordering::SeqCst);
    let before = starts.holdings.load(Ordering::SeqCst);
    want(
        &worker.local,
        Want::Want {
            machine: "refuses".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    for nudge in 0..6 {
        worker.nudge(&format!("refuses-nudge-{nudge}")).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    eventually("several looks are answered with an error", || {
        starts.holdings.load(Ordering::SeqCst) >= before + 4
    })
    .await;
    assert_eq!(
        holders(&worker.processes, "refuses"),
        1,
        "its vmm is not ended as one hung"
    );
    assert_ne!(
        worker.local.state().machines[&MachineId::from("refuses")].phase,
        Phase::Stopped
    );
    starts.holding_refuses.store(false, Ordering::SeqCst);
    want(&worker.local, phase_of("refuses", Phase::Stopped)).await;
    worker.end().await;
}

/// A machine whose vmm ended while the worker's program was stopped is
/// started again at the program's start, over its regions made anew: the
/// regions its run that ended left in the host module are given up first,
/// never kept beside the new ones at the same place, holding memory for
/// nothing and named in every later point.
#[tokio::test]
async fn a_machine_started_again_after_its_vmm_ended_unseen_keeps_no_region_of_the_run_before() {
    let machine = "ended-unseen-regions";
    let mut worker = Restartable::new().await;
    worker.create_on(machine, eth0("10.64.0.9")).await;
    let before: Vec<RegionName> = worker
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .keys()
        .cloned()
        .collect();
    assert_eq!(before.len(), 1, "one region of the machine: {before:?}");
    worker.stop().await;
    let socket = held_at(&worker, machine).expect("a vmm holds the machine");
    crate::vmm::Processes::end(worker.processes.as_ref(), &socket, Duration::ZERO)
        .await
        .expect("the vmm ends");
    // The run before's region lies on a frozen layer of its own that nothing
    // else holds: as a freeze of it leaves it.
    let frozen = MemoryLayerName::from("ended-unseen-regions.f0");
    {
        let mut module = worker.memory.0.lock().unwrap();
        module.layers.insert(frozen.clone());
        if let Some((under, _)) = module.regions.get_mut(&before[0]) {
            under.push(frozen.clone());
        }
    }
    let path = worker.directory.path().join("held.json");
    let mut held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    held[machine]["regions"][0]["under"] = serde_json::json!([frozen.0.clone()]);
    std::fs::write(&path, serde_json::to_vec(&held).unwrap()).unwrap();
    worker.start();
    eventually("the machine runs in a vmm of its own again", || {
        held_at(&worker, machine).is_some_and(|at| at != socket)
            && worker.in_vmm(machine) == Some(i32::from(machine::Phase::Running))
    })
    .await;
    let regions: Vec<RegionName> = worker
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .keys()
        .cloned()
        .collect();
    assert_eq!(regions.len(), 1, "only the region made anew: {regions:?}");
    assert!(
        !regions.contains(&before[0]),
        "the run before's region is given up"
    );
    let held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(worker.directory.path().join("held.json")).unwrap())
            .unwrap();
    assert_eq!(
        held[machine]["regions"].as_array().map(Vec::len),
        Some(1),
        "the record names the new region alone: {held}"
    );
    assert!(
        !worker.memory.0.lock().unwrap().layers.contains(&frozen),
        "the run before's layer that nothing lies on is given up"
    );
    worker.end().await;
}

/// A machine hibernated whose point lists two regions of its own at 0 (a
/// run that ended unseen left one beside the next) wakes: one region is
/// made, the one made last, and it runs.
#[tokio::test]
async fn a_wake_from_a_point_with_two_own_regions_at_one_place_makes_the_newer_and_runs() {
    let machine = "two-at-zero";
    let worker = Restartable::new().await;
    worker.create_on(machine, eth0("10.64.0.9")).await;
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&worker.local, phase_of(machine, Phase::Hibernated)).await;
    let point = worker.local.state().machines[&MachineId::from(machine)]
        .from
        .clone()
        .expect("hibernated from its point");
    let older = MemoryLayerName::from(format!("{machine}.1"));
    worker
        .local
        .change(|state| {
            let taken = state
                .points
                .get_mut(&point)
                .and_then(|point| point.taken.as_mut())
                .expect("taken");
            let size = taken.memory[0].size;
            taken.memory.push(crate::state::Region {
                at: 0,
                size,
                layers: vec![older.clone()],
            });
        })
        .unwrap();
    let before = worker.memory.0.lock().unwrap().regions.len();
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Running,
        },
    )
    .await;
    eventually("the machine runs again", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Running))
    })
    .await;
    let (count, older_made) = {
        let module = worker.memory.0.lock().unwrap();
        (
            module.regions.len(),
            module
                .regions
                .values()
                .any(|(under, _)| under.contains(&older)),
        )
    };
    assert_eq!(count, before + 1, "one region is made for the place");
    assert!(!older_made, "the older region of the place is not made");
    worker.end().await;
}

/// What makes "made last" the run that went on, pinned: a record that holds a
/// borrowed region R first, lying on another machine's layer, and the
/// machine's own N after it, at one place, as a release before 2966's mend
/// could leave it. Each hold freezes R before N, so N's newest layer is
/// stamped later at every freeze; after two captures and a hibernation the
/// wake makes N's place from N, never from R.
#[tokio::test]
async fn a_borrowed_region_recorded_first_is_frozen_first_and_the_wake_makes_the_machine_s_own() {
    let machine = "pinned-order";
    let mut worker = Restartable::new().await;
    worker.create_on(machine, eth0("10.64.0.9")).await;
    worker.stop().await;
    let theirs = MemoryLayerName::from("other.18ed");
    let borrowed = RegionName::from("region-b");
    let size = {
        let mut module = worker.memory.0.lock().unwrap();
        module.layers.insert(theirs.clone());
        module.regions.insert(
            borrowed.clone(),
            (
                vec![theirs.clone()],
                MemoryLayerName::from(format!("{machine}.1")),
            ),
        );
        module.mapped.insert(
            borrowed.clone(),
            crate::work::memory_name(&MachineId::from(machine)),
        );
        64 * MIB
    };
    let path = worker.directory.path().join("held.json");
    let mut held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let regions = held[machine]["regions"].as_array_mut().expect("regions");
    regions.insert(
        0,
        serde_json::json!({
            "name": borrowed.0,
            "at": 0,
            "size": size,
            "under": [theirs.0],
            "own": format!("{machine}.1"),
        }),
    );
    std::fs::write(&path, serde_json::to_vec(&held).unwrap()).unwrap();
    worker.start();
    for point in ["p1", "p2"] {
        want(
            &worker.local,
            Want::Capture {
                machine: machine.into(),
                point: point.into(),
            },
        )
        .await;
        tokio::time::timeout(Duration::from_secs(20), async {
            while worker
                .local
                .state()
                .points
                .get(&PointId::from(point))
                .is_none_or(|found| found.taken.is_none())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the capture is taken");
    }
    let regions = worker.local.state().points[&PointId::from("p2")]
        .taken
        .clone()
        .expect("taken")
        .memory;
    let stamp = |region: &crate::state::Region| {
        let newest = region.layers.last().expect("a layer");
        u128::from_str_radix(newest.0.rsplit_once('.').expect("stamped").1, 16).unwrap()
    };
    let (on_theirs, own): (Vec<_>, Vec<_>) = regions
        .iter()
        .partition(|region| region.layers.contains(&theirs));
    assert_eq!((on_theirs.len(), own.len()), (1, 1), "{regions:?}");
    assert!(
        stamp(own[0]) > stamp(on_theirs[0]),
        "the region recorded after is frozen after, at every freeze: {regions:?}"
    );
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&worker.local, phase_of(machine, Phase::Hibernated)).await;
    want(
        &worker.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Running,
        },
    )
    .await;
    eventually("the machine wakes and runs", || {
        worker.in_vmm(machine) == Some(i32::from(machine::Phase::Running))
    })
    .await;
    let over_theirs = worker
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .values()
        .any(|(under, _)| under.contains(&theirs));
    assert!(
        !over_theirs,
        "no region is made over the other machine's layer"
    );
    worker.end().await;
}

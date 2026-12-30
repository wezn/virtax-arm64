use super::*;

fn hibernation_of(local: &Local, machine: &str) -> PointId {
    local
        .state()
        .points
        .iter()
        .find(|(_, point)| {
            point.of == MachineId::from(machine) && point.kept == Kept::ForTheMachineAlone
        })
        .map(|(point, _)| point.clone())
        .expect("the machine has a point of its own")
}

fn vmm_phase(processes: &FakeProcesses, machine: &str) -> Option<i32> {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .find_map(|(_, vmm)| match &vmm.0.lock().unwrap().holding {
            Some((held, phase)) if held.id == machine => Some(*phase),
            _ => None,
        })
}

fn run_on(processes: &FakeProcesses, machine: &str) {
    for (_, vmm) in processes.running.lock().unwrap().values() {
        if let Some((held, phase)) = &mut vmm.0.lock().unwrap().holding
            && held.id == machine
        {
            *phase = machine::Phase::Running.into();
        }
    }
}

async fn reason_once(id: &MachineId, has: impl Fn(&str) -> bool) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(why) = crate::waiting::reason(id, crate::waiting::Source::Worker)
                && has(&why)
            {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine says why it is not hibernated")
}

/// Waits for the cluster to have the machine wanted as it is again, running,
/// which is how a called-off hibernation is told: the worker said why only
/// for as long as the machine was not as wanted.
async fn wanted_running_again(local: &Local, id: &MachineId) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if local.state().machines.get(id).is_some_and(|machine| {
                machine.wanted == Phase::Running && machine.phase == Phase::Running
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation is called off and the machine is wanted running again");
}

/// The cluster's state carries no point's state bytes, as control's does not:
/// what a worker that carries a hibernation on finds is a point taken without
/// them, after a restart or any second try.
fn without_bytes(local: &Local, point: &PointId) {
    local
        .change(|state| {
            if let Some(taken) = state
                .points
                .get_mut(point)
                .and_then(|found| found.taken.as_mut())
            {
                taken.state = Saved(Vec::new());
            }
        })
        .unwrap();
}

#[tokio::test]
async fn a_hibernation_carried_on_keeps_the_state_taken_again_from_the_vmm_never_an_empty_one() {
    let bench = Bench::new().await;
    bench.create("m-again", "10.64.0.3").await;
    want(&bench.local, phase_of("m-again", Phase::Running)).await;
    bench.here.lock().unwrap().keeping_fails = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-again".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m-again");
    reason_once(&id, |_| true).await;
    let point = hibernation_of(&bench.local, "m-again");
    without_bytes(&bench.local, &point);
    bench.here.lock().unwrap().keeping_fails = false;
    want(&bench.local, phase_of("m-again", Phase::Hibernated)).await;
    assert_eq!(
        bench.kept.lock().unwrap().get(&point.0),
        Some(&vec![7, 7, 7]),
        "the state kept is the one the vmm gave again"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_hibernation_whose_state_cannot_be_taken_again_is_called_off_and_the_machine_runs() {
    let bench = Bench::new().await;
    bench.create("m-off", "10.64.0.3").await;
    want(&bench.local, phase_of("m-off", Phase::Running)).await;
    bench.here.lock().unwrap().keeping_fails = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-off".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m-off");
    reason_once(&id, |_| true).await;
    let point = hibernation_of(&bench.local, "m-off");
    without_bytes(&bench.local, &point);
    run_on(&bench.processes, "m-off");
    wanted_running_again(&bench.local, &id).await;
    bench.here.lock().unwrap().keeping_fails = false;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(bench.phase("m-off"), Phase::Running);
    assert_eq!(
        vmm_phase(&bench.processes, "m-off"),
        Some(machine::Phase::Running.into()),
        "the machine runs and is not paused again for the wish that stands"
    );
    assert_eq!(bench.regions(), 1, "its memory is still held");
    assert!(
        !bench.kept.lock().unwrap().contains_key(&point.0),
        "no state was kept for the hibernation"
    );
    want(
        &bench.local,
        Want::Want {
            machine: "m-off".into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reason is gone once the machine is as wanted");
    bench.end().await;
}

#[tokio::test]
async fn a_machine_is_not_given_up_before_its_kept_state_reads_back_as_the_bytes_saved() {
    let bench = Bench::new().await;
    bench.create("m-back", "10.64.0.3").await;
    want(&bench.local, phase_of("m-back", Phase::Running)).await;
    bench.here.lock().unwrap().keeping_nothing = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-back".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m-back");
    let point = hibernation_of(&bench.local, "m-back");
    wanted_running_again(&bench.local, &id).await;
    assert!(
        !bench.local.state().points.contains_key(&point),
        "the called-off hibernation's point is dropped, kept or not"
    );
    assert_eq!(bench.phase("m-back"), Phase::Running);
    assert_eq!(
        vmm_phase(&bench.processes, "m-back"),
        Some(machine::Phase::Running.into()),
        "the machine is resumed"
    );
    assert_eq!(bench.regions(), 1, "its memory is not given up");
    bench.end().await;
}

/// A cluster that agrees on this worker's reports only some time after they
/// are made, as a real one does: until then they are in its view of the
/// state but not in what it has agreed.
struct Slowly {
    local: Arc<Local>,
    pending: Arc<Mutex<VecDeque<Change>>>,
    changed: tokio::sync::watch::Sender<u64>,
    sending: mpsc::UnboundedSender<Change>,
}

impl Slowly {
    fn new(local: Arc<Local>, delay: Duration) -> Arc<Self> {
        let (sending, mut receiving) = mpsc::unbounded_channel::<Change>();
        let changed = tokio::sync::watch::Sender::new(0);
        let pending: Arc<Mutex<VecDeque<Change>>> = Arc::default();
        {
            let (local, pending, changed) = (local.clone(), pending.clone(), changed.clone());
            tokio::spawn(async move {
                while let Some(change) = receiving.recv().await {
                    tokio::time::sleep(delay).await;
                    local.register(change);
                    pending.lock().unwrap().pop_front();
                    changed.send_modify(|generation| *generation += 1);
                }
            });
        }
        {
            let (mut watching, changed) = (local.changes(), changed.clone());
            tokio::spawn(async move {
                while watching.changed().await.is_ok() {
                    changed.send_modify(|generation| *generation += 1);
                }
            });
        }
        Arc::new(Self {
            local,
            pending,
            changed,
            sending,
        })
    }
}

impl Cluster for Slowly {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        let mut state = State::clone(&self.local.state());
        for change in self.pending.lock().unwrap().iter() {
            let _ = state.apply(change);
        }
        Arc::new(state)
    }

    fn agreed(&self) -> Arc<State> {
        self.local.state()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn position(&self) -> u64 {
        *self.changed.borrow()
    }

    fn register(&self, change: Change) {
        self.pending.lock().unwrap().push_back(change.clone());
        self.changed.send_modify(|generation| *generation += 1);
        let _ = self.sending.send(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

#[tokio::test]
async fn a_points_state_is_ordered_kept_only_once_the_cluster_has_agreed_on_the_point() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let slowly = Slowly::new(local.clone(), Duration::from_millis(300));
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let here: Arc<Mutex<Here>> = Arc::default();
    let kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
    let storage = FakeStorage {
        cluster: local.clone(),
        kept: kept.clone(),
        here: here.clone(),
        lives: Arc::default(),
    };
    let (at, serving_stop) = (link_at.clone(), stop.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
            &at,
            serving_stop,
        )
        .await
    });
    let worker = Worker::new(Parts {
        cluster: slowly.clone(),
        link: Link::open(link_at, slowly.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(
        &local,
        Want::Volume {
            volume: "m-agreed.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m-agreed".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0("10.64.0.3"),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m-agreed.root".into(),
            }],
            begin: None,
        },
    )
    .await;
    want(&local, phase_of("m-agreed", Phase::Running)).await;
    want(
        &local,
        Want::Want {
            machine: "m-agreed".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&local, phase_of("m-agreed", Phase::Hibernated)).await;
    assert_eq!(
        here.lock().unwrap().refused_keeps,
        0,
        "no Keep reached the storage server before the cluster agreed on its point"
    );
    let point = hibernation_of(&local, "m-agreed");
    assert_eq!(kept.lock().unwrap().get(&point.0), Some(&vec![7, 7, 7]));
    stop.cancel();
    working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_start_the_vmm_refuses_is_tried_again_after_a_while_and_left_after_a_few_tries_until_the_wish_changes()
 {
    use std::sync::atomic::Ordering;
    let bench = Bench::new().await;
    let starts = bench.processes.starts.clone();
    starts.refusing.store(true, Ordering::SeqCst);
    bench.create("m-refused", "10.64.0.3").await;
    let id = MachineId::from("m-refused");
    reason_once(&id, |why| why.contains("not a state a vmm saved")).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        starts.asked.load(Ordering::SeqCst),
        1,
        "a refused start is not tried again at once"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        starts.asked.load(Ordering::SeqCst),
        TRIES as usize,
        "after a few tries the machine is left as it is"
    );
    assert_eq!(bench.phase("m-refused"), Phase::Stopped);
    starts.refusing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(starts.asked.load(Ordering::SeqCst), TRIES as usize);
    want(
        &bench.local,
        Want::Want {
            machine: "m-refused".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&bench.local, phase_of("m-refused", Phase::Paused)).await;
    bench.end().await;
}

#[tokio::test]
async fn a_stop_is_acted_on_at_once_while_a_hibernation_waits_for_its_memory() {
    let bench = Bench::new().await;
    bench.create("m-stop", "10.64.0.3").await;
    want(&bench.local, phase_of("m-stop", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-stop".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while vmm_phase(&bench.processes, "m-stop") != Some(machine::Phase::Paused.into()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hibernation holds the machine still");
    let asked = std::time::Instant::now();
    want(
        &bench.local,
        Want::Want {
            machine: "m-stop".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of("m-stop", Phase::Stopped)).await;
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "the stop waited {:?} behind the hibernation",
        asked.elapsed()
    );
    assert_eq!(
        bench.regions(),
        0,
        "the stopped machine's memory is given up"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_vmm_that_said_its_machine_stopped_is_given_a_short_while_to_exit() {
    let bench = Bench::new().await;
    bench.create("m-ended", "10.64.0.3").await;
    want(&bench.local, phase_of("m-ended", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "m-ended".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of("m-ended", Phase::Stopped)).await;
    assert_eq!(
        bench.processes.ended_within.lock().unwrap().as_slice(),
        [crate::vmm::STOPPED],
        "the vmm that answered the stop is killed after {:?} at most, not {:?}",
        crate::vmm::STOPPED,
        crate::vmm::ENDING
    );
    bench.end().await;
}

#[tokio::test]
async fn a_keep_the_storage_server_does_not_answer_is_ordered_again_after_a_silence() {
    let bench = Bench::new().await;
    bench.create("m-silent", "10.64.0.3").await;
    want(&bench.local, phase_of("m-silent", Phase::Running)).await;
    bench.here.lock().unwrap().unanswered_keeps = 1;
    want(
        &bench.local,
        Want::Want {
            machine: "m-silent".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("m-silent", Phase::Hibernated)).await;
    let point = hibernation_of(&bench.local, "m-silent");
    assert_eq!(
        bench.kept.lock().unwrap().get(&point.0),
        Some(&vec![7, 7, 7])
    );
    bench.end().await;
}

#[tokio::test]
async fn work_on_orders_the_storage_server_never_answers_fails_with_the_reason_after_a_few_silences()
 {
    let bench = Bench::new().await;
    bench.create("m-mute", "10.64.0.3").await;
    want(&bench.local, phase_of("m-mute", Phase::Running)).await;
    bench.here.lock().unwrap().unanswered_keeps = usize::MAX;
    want(
        &bench.local,
        Want::Want {
            machine: "m-mute".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let why = reason_once(&MachineId::from("m-mute"), |why| {
        why.contains("said nothing")
    })
    .await;
    assert!(
        why.starts_with("the machine stays held here, paused, until its hibernation is safe in the pool: the storage server said nothing for ")
            && why.ends_with(" seconds, 3 times, while waiting for its memory and state to be in the pool"),
        "{why}"
    );
    assert_eq!(bench.regions(), 1, "nothing of the machine is given up");
    bench.end().await;
}

#[tokio::test]
async fn a_machine_says_why_it_waits_in_words_without_the_forms_a_program_holds_things_in() {
    use std::sync::atomic::Ordering;
    let bench = Bench::new().await;
    bench
        .processes
        .starts
        .refusing
        .store(true, Ordering::SeqCst);
    bench.create("m-words", "10.64.0.3").await;
    let why = reason_once(&MachineId::from("m-words"), |_| true).await;
    assert_eq!(
        why,
        "the vmm refused to start the machine: the state cannot be read: it is not a state a vmm saved"
    );
    bench
        .processes
        .starts
        .refusing
        .store(false, Ordering::SeqCst);
    want(
        &bench.local,
        Want::Want {
            machine: "m-words".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&bench.local, phase_of("m-words", Phase::Paused)).await;
    bench.here.lock().unwrap().keeping_fails = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-words".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let why = reason_once(&MachineId::from("m-words"), |why| why.contains("pool")).await;
    let point = hibernation_of(&bench.local, "m-words");
    assert_eq!(
        why,
        format!(
            "the machine stays held here, paused, until its hibernation is safe in the pool: the storage server refused it while waiting for its memory and state to be in the pool: no such point {point}"
        )
    );
    bench.end().await;
}

#[tokio::test]
async fn a_called_off_hibernation_reports_the_machine_running_so_its_point_goes_and_a_later_hibernation_works()
 {
    let bench = Bench::new().await;
    bench.create("m-again-off", "10.64.0.3").await;
    want(&bench.local, phase_of("m-again-off", Phase::Running)).await;
    bench.here.lock().unwrap().keeping_nothing = true;
    let hibernate = || Want::Want {
        machine: "m-again-off".into(),
        phase: Phase::Hibernated,
    };
    want(&bench.local, hibernate()).await;
    let id = MachineId::from("m-again-off");
    wanted_running_again(&bench.local, &id).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench
            .local
            .state()
            .points
            .values()
            .any(|point| point.of == id && point.kept == Kept::ForTheMachineAlone)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect(
        "the cluster drops the called-off hibernation's point once the machine is reported running",
    );
    bench.here.lock().unwrap().keeping_nothing = false;
    want(
        &bench.local,
        Want::Want {
            machine: "m-again-off".into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs as wanted");
    want(&bench.local, hibernate()).await;
    want(&bench.local, phase_of("m-again-off", Phase::Hibernated)).await;
    let point = hibernation_of(&bench.local, "m-again-off");
    assert_eq!(
        bench.kept.lock().unwrap().get(&point.0),
        Some(&vec![7, 7, 7])
    );
    bench.end().await;
}

#[tokio::test]
async fn a_save_the_storage_server_is_slow_on_is_never_ordered_twice() {
    let bench = Bench::new().await;
    bench.create("m-slow-save", "10.64.0.3").await;
    want(&bench.local, phase_of("m-slow-save", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-slow-save".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        bench.here.lock().unwrap().saves,
        1,
        "a save is given once: a second one would write the layer into the pool again"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m-slow-save", Phase::Hibernated)).await;
    assert_eq!(bench.here.lock().unwrap().saves, 1);
    bench.end().await;
}

#[tokio::test]
async fn a_hibernation_whose_first_wait_fails_after_its_state_was_kept_completes_with_that_state() {
    let bench = Bench::new().await;
    bench.create("m-kept-first", "10.64.0.3").await;
    want(&bench.local, phase_of("m-kept-first", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-kept-first".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m-kept-first");
    let point = hibernation_of(&bench.local, "m-kept-first");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !bench
            .local
            .state()
            .points
            .get(&point)
            .is_some_and(|found| found.kept_in_pool)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the hibernation's state is kept");
    without_bytes(&bench.local, &point);
    reason_once(&id, |why| why.contains("said nothing")).await;
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m-kept-first", Phase::Hibernated)).await;
    assert_eq!(
        bench.kept.lock().unwrap().get(&point.0),
        Some(&vec![7, 7, 7])
    );
    bench.end().await;
}

#[tokio::test]
async fn a_machine_that_starts_paused_is_told_to_begin_only_once_it_is_resumed() {
    let bench = Bench::new().await;
    bench.create("m-paused", "10.64.0.3").await;
    want(&bench.local, phase_of("m-paused", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "m-paused".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of("m-paused", Phase::Stopped)).await;
    let before = begun_of(&bench.processes.begun, "m-paused").len();
    bench
        .local
        .change(|state| {
            if let Some(machine) = state.machines.get_mut(&MachineId::from("m-paused")) {
                machine.begin = Some(begin_of("m-paused", &[]));
                machine.wanted = Phase::Paused;
                machine.on = Some("worker-0".into());
            }
        })
        .unwrap();
    want(&bench.local, phase_of("m-paused", Phase::Paused)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        begun_of(&bench.processes.begun, "m-paused").len(),
        before,
        "a paused machine has not begun"
    );
    assert_eq!(
        bench.processes.called_not_running("m-paused"),
        0,
        "a paused machine is not told to begin: its init cannot answer"
    );
    want(
        &bench.local,
        Want::Want {
            machine: "m-paused".into(),
            phase: Phase::Running,
        },
    )
    .await;
    told_times(&bench.processes.begun, "m-paused", before + 1).await;
    bench.end().await;
}

fn lone_machine(state: &mut State, id: &str, point: Option<&str>) {
    let machine = MachineId::from(id);
    if let Some(point) = point {
        state.points.insert(
            PointId::from(point),
            Point {
                of: machine.clone(),
                kept: Kept::ForTheMachineAlone,
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: Vec::new(),
                },
                boot: Boot::Firmware {
                    firmware: "/firmware.fd".into(),
                },
                taken: Some(crate::state::Taken {
                    of: None,
                    on: "worker-0".into(),
                    state: Saved(Vec::new()),
                    memory: Vec::new(),
                    disks: Vec::new(),
                    tops: std::collections::BTreeMap::new(),
                }),
                kept_in_pool: true,
                blocks: Vec::new(),
                segments: Vec::new(),
                disks: Vec::new(),
                ready: true,
                failed: false,
            },
        );
    }
    state.machines.insert(
        machine,
        Machine {
            interrupt_controller: crate::state::InterruptController::GicV3,
            most: None,
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Firmware {
                firmware: "/firmware.fd".into(),
            },
            disks: Vec::new(),
            on: Some("worker-0".into()),
            phase: Phase::Running,
            wanted: Phase::Hibernated,
            from: point.map(PointId::from),
            regions: Vec::new(),
            begin: None,
            moving: None,
            gently: None,
            held_still_at_most: None,
            ended: None,
            arriving: None,
        },
    );
}

#[tokio::test]
async fn a_machine_wanted_hibernated_with_no_vmm_here_is_hibernated_when_its_hibernation_is_kept() {
    let bench = Bench::new().await;
    bench
        .local
        .change(|state| lone_machine(state, "m-kept-novmm", Some("m-kept-novmm.1")))
        .unwrap();
    want(&bench.local, phase_of("m-kept-novmm", Phase::Hibernated)).await;
    bench.end().await;
}

#[tokio::test]
async fn a_machine_wanted_hibernated_with_no_vmm_and_no_hibernation_says_its_memory_is_lost() {
    let bench = Bench::new().await;
    bench
        .local
        .change(|state| lone_machine(state, "m-lost", None))
        .unwrap();
    let why = reason_once(&MachineId::from("m-lost"), |why| why.contains("lost")).await;
    assert_eq!(
        why,
        "its memory is lost: it has no vmm on this worker and no hibernation of it is in the pool"
    );
    want(&bench.local, phase_of("m-lost", Phase::Stopped)).await;
    bench.end().await;
}

#[test]
fn the_same_begin_encoded_in_another_order_is_the_same_thing_asked() {
    use prost::Message;
    let entry = |key: &str, value: &str| {
        let mut one = init::BeginRequest {
            machine: String::from("m-begin"),
            ..Default::default()
        };
        one.env.insert(key.to_owned(), value.as_bytes().to_vec());
        one.encode_to_vec()
    };
    let (a, b) = (entry("A", "1"), entry("B", "2"));
    let one: Vec<u8> = a.iter().chain(&b).copied().collect();
    let other: Vec<u8> = b.iter().chain(&a).copied().collect();
    assert_ne!(one, other, "the bytes differ");
    let machine = |begin: Vec<u8>| Machine {
        interrupt_controller: crate::state::InterruptController::GicV3,
        most: None,
        shape: Shape {
            cpus: 1,
            memory: 64 * MIB,
            boot: "root".into(),
            nets: Vec::new(),
        },
        boot: Boot::Firmware {
            firmware: "/firmware.fd".into(),
        },
        disks: Vec::new(),
        on: Some("worker-0".into()),
        phase: Phase::Stopped,
        wanted: Phase::Running,
        from: None,
        regions: Vec::new(),
        begin: Some(begin),
        moving: None,
        gently: None,
        held_still_at_most: None,
        ended: None,
        arriving: None,
    };
    assert_eq!(
        super::super::asked(&machine(one)),
        super::super::asked(&machine(other)),
        "a start that fails is backed off however the begin's maps were encoded"
    );
}

#[tokio::test]
async fn a_wake_waits_for_its_memory_and_state_to_be_in_the_pool_as_this_worker_sees_it() {
    let bench = Bench::new().await;
    bench.create("m-lag", "10.64.0.3").await;
    want(&bench.local, phase_of("m-lag", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "m-lag".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("m-lag", Phase::Hibernated)).await;
    let point = hibernation_of(&bench.local, "m-lag");
    let layers: Vec<MemoryLayerName> = bench.local.state().points[&point]
        .taken
        .iter()
        .flat_map(|taken| &taken.memory)
        .flat_map(|region| region.layers.clone())
        .collect();
    let seen = |whole: bool| {
        let (point, layers) = (point.clone(), layers.clone());
        move |state: &mut State| {
            if let Some(found) = state.points.get_mut(&point) {
                found.kept_in_pool = whole;
            }
            for layer in &layers {
                if let Some(found) = state.memory.get_mut(layer) {
                    found.whole = whole;
                    if !whole {
                        found.here.clear();
                    }
                }
            }
        }
    };
    bench.local.change(seen(false)).unwrap();
    want(
        &bench.local,
        Want::Want {
            machine: "m-lag".into(),
            phase: Phase::Running,
        },
    )
    .await;
    let why = reason_once(&MachineId::from("m-lag"), |why| why.contains("waits for")).await;
    assert!(
        why == "it waits for its memory to be in the pool"
            || why == "it waits for its point's state to be in the pool",
        "{why}"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(bench.phase("m-lag"), Phase::Hibernated);
    bench.local.change(seen(true)).unwrap();
    want(&bench.local, phase_of("m-lag", Phase::Running)).await;
    bench.end().await;
}

#[tokio::test]
async fn a_move_called_off_before_it_paused_the_machine_does_not_ask_its_vmm_to_resume_it() {
    let bench = Bench::new().await;
    bench.create("m-stays", "10.64.0.3").await;
    want(&bench.local, phase_of("m-stays", Phase::Running)).await;
    bench.here.lock().unwrap().saving_fails = true;
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m-stays")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&MachineId::from("m-stays")]
            .moving
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the move is called off");
    assert_eq!(bench.phase("m-stays"), Phase::Running);
    assert_eq!(
        vmm_phase(&bench.processes, "m-stays"),
        Some(machine::Phase::Running.into()),
        "the machine runs on"
    );
    assert_eq!(
        bench.processes.resumed_not_paused("m-stays"),
        0,
        "a machine its move did not leave paused is not resumed"
    );
    bench.end().await;
}

#[test]
fn a_freeze_refused_for_want_of_layers_is_said_in_words_and_any_other_names_the_freeze() {
    let deep = super::super::freeze_failed(anyhow::Error::from(std::io::Error::from_raw_os_error(
        libc::ENOSPC,
    )));
    assert_eq!(
        format!("{deep:#}"),
        "its memory on this worker has 64 layers, as many as a region may have, and cannot be frozen once more"
    );
    let other = super::super::freeze_failed(anyhow::Error::from(
        std::io::Error::from_raw_os_error(libc::EIO),
    ));
    assert_eq!(
        format!("{other:#}"),
        format!(
            "its memory on this worker cannot be frozen: {}",
            std::io::Error::from_raw_os_error(libc::EIO)
        )
    );
}

/// Records `other` as a machine hibernated elsewhere whose memory lies on
/// every layer `machine` has now, as one carried on from a point of it and
/// hibernated does: nothing of it is on this worker.
fn under_a_machine_elsewhere(bench: &Bench, machine: &str, other: &str) {
    bench
        .local
        .change(|state| {
            let mut copy = state.machines[&MachineId::from(machine)].clone();
            copy.disks.clear();
            copy.on = None;
            copy.phase = Phase::Hibernated;
            copy.wanted = Phase::Hibernated;
            copy.from = None;
            copy.moving = None;
            copy.arriving = None;
            state.machines.insert(MachineId::from(other), copy);
        })
        .unwrap();
}

#[tokio::test]
async fn a_machine_with_almost_as_many_layers_as_a_region_may_have_moves_with_no_rounds() {
    let bench = Bench::new().await;
    bench.create("m-deep", "10.64.0.3").await;
    want(&bench.local, phase_of("m-deep", Phase::Running)).await;
    let id = MachineId::from("m-deep");
    for capture in 0..62 {
        let point = format!("p-deep-{capture}");
        want(
            &bench.local,
            Want::Capture {
                machine: "m-deep".into(),
                point: point.as_str().into(),
            },
        )
        .await;
        want(
            &bench.local,
            until(Awaited::Ready {
                point: point.as_str().into(),
            }),
        )
        .await;
        // Under another machine's region too: a point holds the layers back
        // only up to half the most a region may have, another machine's
        // region always.
        under_a_machine_elsewhere(&bench, "m-deep", "n-deep");
    }
    assert_eq!(
        bench.local.state().machines[&id].regions[0].layers.len(),
        63,
        "the machine's memory has one layer short of the most but one"
    );
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&id) {
                m.moving = Some("worker-1".into());
                m.held_still_at_most = Some(Duration::from_secs(60));
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&id].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over with the switch alone");
    bench.end().await;
}

#[tokio::test]
async fn a_machine_whose_memory_was_made_short_moves_with_its_merged_layer() {
    let bench = Bench::new().await;
    bench.create("m-merged", "10.64.0.3").await;
    want(&bench.local, phase_of("m-merged", Phase::Running)).await;
    let id = MachineId::from("m-merged");
    let depth = |bench: &Bench| bench.local.state().machines[&id].regions[0].layers.len();
    for _ in 0..12 {
        want(
            &bench.local,
            Want::Want {
                machine: "m-merged".into(),
                phase: Phase::Hibernated,
            },
        )
        .await;
        want(&bench.local, phase_of("m-merged", Phase::Hibernated)).await;
        want(
            &bench.local,
            Want::Want {
                machine: "m-merged".into(),
                phase: Phase::Running,
            },
        )
        .await;
        want(&bench.local, phase_of("m-merged", Phase::Running)).await;
    }
    let made_short = tokio::time::timeout(Duration::from_secs(10), async {
        while depth(&bench) > super::super::LONGEST {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        made_short.is_ok(),
        "12 hibernations left the machine's memory short: {} layers",
        depth(&bench)
    );
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&id) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&id].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine moves with its merged layer");
    let state = bench.local.state();
    let point = state.machines[&id]
        .from
        .clone()
        .expect("it is carried on from its point");
    let taken = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken");
    assert!(
        taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .all(|layer| state.memory[layer].whole),
        "every layer it moves with, the merged one too, is in the pool"
    );
    bench.end().await;
}

#[tokio::test]
async fn a_machine_stopped_before_it_ever_ran_lets_go_of_its_worker() {
    let bench = Bench::new().await;
    bench
        .local
        .change(|state| {
            lone_machine(state, "m-never", None);
            if let Some(m) = state.machines.get_mut(&MachineId::from("m-never")) {
                m.phase = Phase::Stopped;
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&MachineId::from("m-never")]
            .on
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine is on no worker once it is stopped");
    assert_eq!(bench.phase("m-never"), Phase::Stopped);
    bench.end().await;
}

#[tokio::test]
async fn a_machine_waiting_for_its_point_is_let_go_at_once_when_its_start_is_called_off() {
    let bench = Bench::new().await;
    let id = MachineId::from("m-orphan");
    bench
        .local
        .change(|state| {
            lone_machine(state, "m-orphan", None);
            if let Some(m) = state.machines.get_mut(&id) {
                m.phase = Phase::Stopped;
                m.wanted = Phase::Running;
                m.from = Some(PointId::from("p-never-taken"));
            }
        })
        .unwrap();
    reason_once(&id, |why| why.contains("p-never-taken")).await;
    let called_off = Instant::now();
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&id) {
                m.wanted = Phase::Stopped;
                m.on = None;
                m.from = None;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the worker no longer says the machine waits: {:?}",
            crate::waiting::reason(&id, crate::waiting::Source::Worker)
        )
    });
    assert!(
        called_off.elapsed() < Duration::from_secs(5),
        "the start stops waiting for the point at once: {:?}",
        called_off.elapsed()
    );
    bench.end().await;
}

#[tokio::test]
async fn a_hibernation_whose_memory_is_slow_to_be_saved_says_how_far_the_save_is() {
    let bench = Bench::new().await;
    bench.create("m-slow", "10.64.0.3").await;
    want(&bench.local, phase_of("m-slow", Phase::Running)).await;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-slow".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    let id = MachineId::from("m-slow");
    let why = reason_once(&id, |why| {
        why.starts_with("it waits for its memory to be saved in the pool: ")
    })
    .await;
    assert!(why.ends_with(" GiB"), "{why}");
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m-slow", Phase::Hibernated)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reason is gone once the save is done");
    bench.end().await;
}

fn patient() -> super::super::Silences {
    super::super::Silences {
        any: Duration::from_secs(60),
        saving: Duration::from_secs(60),
    }
}

async fn moved_away(bench: &Bench, machine: &str) -> String {
    let id = MachineId::from(machine);
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&id) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some((_, why)) = bench.local.stayed().into_iter().find(|(of, _)| *of == id) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the move is called off")
}

#[tokio::test]
async fn a_move_whose_state_does_not_reach_the_pool_while_the_machine_may_be_held_still_says_the_pool_is_too_slow()
 {
    let bench = Bench::with_silences(patient()).await;
    bench.create("m-held", "10.64.0.3").await;
    want(&bench.local, phase_of("m-held", Phase::Running)).await;
    bench.here.lock().unwrap().unanswered_keeps = 1;
    let why = moved_away(&bench, "m-held").await;
    assert!(
        why.starts_with("its memory and state did not reach the pool within the 1 s a moving machine may be held still (")
            && why.contains(" GiB saved): the pool is too slow for a move now, and the move can be tried again"),
        "{why}"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while vmm_phase(&bench.processes, "m-held") != Some(machine::Phase::Running.into()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs on here, as it was");
    assert_eq!(bench.phase("m-held"), Phase::Running);
    assert_eq!(
        bench.local.state().machines[&MachineId::from("m-held")].on,
        Some("worker-0".into())
    );
    bench.end().await;
}

#[tokio::test]
async fn a_move_that_would_hold_the_machine_still_too_long_says_where_the_time_went() {
    let bench = Bench::with_silences(patient()).await;
    bench.create("m-long", "10.64.0.3").await;
    want(&bench.local, phase_of("m-long", Phase::Running)).await;
    bench.here.lock().unwrap().dropping_slowly = true;
    let id = MachineId::from("m-long");
    let letting_go = {
        let here = Arc::clone(&bench.here);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10_500)).await;
            here.lock().unwrap().dropping_slowly = false;
        })
    };
    let why = moved_away(&bench, "m-long").await;
    letting_go.await.unwrap();
    assert!(
        why.starts_with("it would be held still ")
            && why.contains(
                " s, more than the 1 s a moving machine may be: saving its memory and state took "
            )
            && why.contains(" s and letting its disks go ")
            && why.ends_with(
                " s; the pool is too slow for a move now, and the move can be tried again"
            ),
        "{why}"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while vmm_phase(&bench.processes, "m-long") != Some(machine::Phase::Running.into()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs on here, as it was");
    assert_eq!(
        bench.local.state().machines[&id].on,
        Some("worker-0".into())
    );
    bench.end().await;
}

#[tokio::test]
async fn a_volume_not_open_here_has_no_freeze_ordered_here_when_it_gets_a_new_live_layer() {
    let bench = Bench::new().await;
    bench.create("m-cold", "10.64.0.3").await;
    want(&bench.local, phase_of("m-cold", Phase::Running)).await;
    want(
        &bench.local,
        Want::Capture {
            machine: "m-cold".into(),
            point: "p-cold".into(),
        },
    )
    .await;
    want(
        &bench.local,
        until(Awaited::Ready {
            point: "p-cold".into(),
        }),
    )
    .await;
    want(
        &bench.local,
        Want::Want {
            machine: "m-cold".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&bench.local, phase_of("m-cold", Phase::Hibernated)).await;
    bench
        .here
        .lock()
        .unwrap()
        .warming_slowly
        .insert("m-cold.root".into());
    want(
        &bench.local,
        Want::Want {
            machine: "m-cold".into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = bench.here.lock().unwrap().freezes;
    bench
        .local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m-cold.root")) {
                volume.live = Some(LayerName::from("m-cold.root.frozen-elsewhere"));
            }
        })
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        bench.here.lock().unwrap().freezes,
        before,
        "no freeze is ordered here for a volume that is not open here"
    );
    bench.here.lock().unwrap().warming_slowly.clear();
    bench.end().await;
}

/// A machine wanted hibernated is made shorter first: one whose memory has
/// as many layers as a region may have, held there by another machine's
/// region, is refused its hibernation's freeze; once that machine is
/// removed, its memory is merged and it hibernates, and a wake gives it the
/// memory the hibernation kept.
#[tokio::test]
async fn a_machine_wanted_hibernated_at_the_most_layers_is_made_shorter_first_and_hibernates() {
    let bench = Bench::new().await;
    bench.create("m-limit", "10.64.0.3").await;
    want(&bench.local, phase_of("m-limit", Phase::Running)).await;
    let id = MachineId::from("m-limit");
    for capture in 0..63 {
        let point = PointId::from(format!("p-limit-{capture}").as_str());
        want(
            &bench.local,
            Want::Capture {
                machine: "m-limit".into(),
                point: point.clone(),
            },
        )
        .await;
        want(
            &bench.local,
            until(Awaited::Ready {
                point: point.clone(),
            }),
        )
        .await;
        // Under another machine's region too: that holds the machine's
        // layers back whatever their number.
        under_a_machine_elsewhere(&bench, "m-limit", "n-limit");
    }
    assert_eq!(
        bench.local.state().machines[&id].regions[0].layers.len(),
        super::super::MOST_LAYERS,
        "the machine's memory has as many layers as a region may have"
    );
    want(
        &bench.local,
        Want::Want {
            machine: "m-limit".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        bench.phase("m-limit"),
        Phase::Running,
        "its hibernation's freeze is refused while another machine holds every layer"
    );
    bench
        .local
        .change(|state| state.machines.remove(&MachineId::from("n-limit")))
        .unwrap();
    want(&bench.local, phase_of("m-limit", Phase::Hibernated)).await;
    let state = bench.local.state();
    let kept: Vec<MemoryLayerName> = state.machines[&id]
        .from
        .as_ref()
        .and_then(|point| state.points.get(point))
        .and_then(|point| point.taken.as_ref())
        .map(|taken| {
            taken
                .memory
                .iter()
                .flat_map(|region| region.layers.clone())
                .collect()
        })
        .expect("the hibernation's point is taken");
    assert!(
        kept.len() < super::super::MOST_LAYERS,
        "the memory was made shorter before it was frozen: {} layers",
        kept.len()
    );
    want(
        &bench.local,
        Want::Want {
            machine: "m-limit".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&bench.local, phase_of("m-limit", Phase::Running)).await;
    let woken = bench.local.state().machines[&id].regions[0].layers.clone();
    assert_eq!(
        woken[..kept.len()],
        kept[..],
        "the woken machine's memory is the memory its hibernation kept"
    );
    bench.end().await;
}

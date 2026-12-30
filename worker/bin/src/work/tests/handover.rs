use super::*;

/// The cluster of worker-0, with worker-1 reached through a fake that writes down what it is asked.
pub(super) struct Peered {
    pub(super) local: Arc<Local>,
    pub(super) peer: PathBuf,
}

/// Every machine whose destination the source asked whether it runs it.
pub(super) static RUNS_ASKED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Every machine the source asked the cluster to have back, in order.
pub(super) static BROUGHT_BACK: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// When each machine was first asked back.
/// What a machine whose other worker says nothing says while it waits, and
/// the phases worker-0 holds it in meanwhile.
pub(super) static SILENT: Mutex<BTreeMap<String, Silent>> = Mutex::new(BTreeMap::new());
pub(super) type Silent = (Option<String>, Vec<i32>);
pub(super) static BROUGHT_BACK_AT: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());

/// For each expect worker-1 was asked, its machine and how many regions it
/// carried for worker-1 to tell the cluster.
pub(super) static EXPECT_REGIONS: Mutex<Vec<(String, usize)>> = Mutex::new(Vec::new());

/// The machines whose move was called off in the cluster, as each was.
pub(super) static CALLED_OFF: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The workers a test holds up, by the path their peer is served at: why,
/// and the view each keeps while the cluster goes on without it.
static HELD: Mutex<BTreeMap<PathBuf, (String, Arc<State>)>> = Mutex::new(BTreeMap::new());

/// The views a test has lag behind the record, by peer path, without the
/// worker being held up: each pass decides from it while the record, its
/// places included, goes on.
static LAGGING: Mutex<BTreeMap<PathBuf, Arc<State>>> = Mutex::new(BTreeMap::new());

impl Peered {
    /// Has worker-0's passes decide from the record as it is now, while the
    /// record goes on: a pass that began before a change landed.
    fn lag(&self) {
        LAGGING
            .lock()
            .unwrap()
            .insert(self.peer.clone(), self.local.state());
    }

    /// Holds worker-0 up as a node whose build cannot follow: its view stays
    /// as it is now, while what it decides is still applied to the cluster.
    fn hold(&self, why: &str) {
        HELD.lock()
            .unwrap()
            .insert(self.peer.clone(), (why.to_owned(), self.local.state()));
    }

    fn held_view(&self) -> Option<(String, Arc<State>)> {
        HELD.lock().unwrap().get(&self.peer).cloned()
    }
}

impl Cluster for Peered {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn rules(&self) -> u32 {
        self.local.rules()
    }

    fn held_here(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Vec<(crate::names::PoolVolumeName, u64)> {
        self.local.held_here(layer)
    }

    fn granted_to(&self, layer: &crate::state::AnyLayer) -> Vec<crate::state::Placed> {
        self.local.granted_to(layer)
    }

    fn state(&self) -> Arc<State> {
        let lagging = LAGGING.lock().unwrap().get(&self.peer).cloned();
        if let Some(view) = lagging {
            return view;
        }
        match self.held_view() {
            Some((_, view)) => view,
            None => self.local.state(),
        }
    }

    fn held(&self) -> Option<String> {
        self.held_view().map(|(why, _)| why)
    }

    async fn runs_there(&self, _worker: &NodeName, machine: &MachineId) -> Option<bool> {
        let asked = {
            let mut asked = RUNS_ASKED.lock().unwrap();
            asked.push(machine.0.clone());
            asked.iter().filter(|of| **of == machine.0).count()
        };
        if machine.0.contains("-tells-late") && asked == 1 {
            return None;
        }
        if machine.0.contains("-runs-there") {
            return Some(true);
        }
        (machine.0.contains("-back") || machine.0.contains("-said-not")).then_some(false)
    }

    async fn bring_back(
        &self,
        machine: &MachineId,
        _to: &NodeName,
    ) -> Result<(), crate::cluster::Unbrought> {
        BROUGHT_BACK.lock().unwrap().push(machine.0.clone());
        BROUGHT_BACK_AT
            .lock()
            .unwrap()
            .entry(machine.0.clone())
            .or_insert_with(Instant::now);
        if machine.0.contains("-runs-there") || machine.0.contains("-said-not-but-runs") {
            return Err(crate::cluster::Unbrought::RunsThere);
        }
        let hibernated = machine.0.contains("-back-sleeps");
        self.local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(machine) {
                    m.on = Some("worker-0".into());
                    m.moving = None;
                    m.arriving = None;
                    if hibernated {
                        m.wanted = Phase::Hibernated;
                    }
                }
                for disk in state
                    .machines
                    .get(machine)
                    .map(|m| m.disks.clone())
                    .unwrap_or_default()
                {
                    if let Some(volume) = state.volumes.get_mut(&disk.volume) {
                        volume.open = Some("worker-0".into());
                    }
                }
            })
            .map_err(|error| crate::cluster::Unbrought::Refused(format!("{error:#}")))
    }

    async fn decide_placing(
        &self,
        change: Change,
        machine: &MachineId,
    ) -> (Result<(), String>, Option<crate::cluster::Placement>) {
        self.local.decide_placing(change, machine).await
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        if let Change::Stayed { machine, .. } = &change
            && machine.0.starts_with("prepared-copy-late")
        {
            let local = Arc::clone(&self.local);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                local.register(change);
            });
            return;
        }
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        if let Change::Stayed {
            machine,
            doing: crate::state::Doing::Move,
            ..
        } = &change
        {
            CALLED_OFF.lock().unwrap().push(machine.0.clone());
        }
        let decided = self.local.decide(change).await;
        match (decided, self.held()) {
            (Ok(()), Some(held)) => Err(format!("{}: {held}", crate::real::AGREED_WHILE_HELD)),
            (decided, _) => decided,
        }
    }

    async fn switch(
        &self,
        switch: crate::state::Switch,
        by: std::time::Instant,
    ) -> Result<u64, crate::cluster::Unswitched> {
        if switch.machine.0.contains("held-at-switch") {
            self.hold("held as its switch was proposed");
        }
        if switch.machine.0.contains("held-refused-at-switch") {
            self.hold("held as its switch was proposed");
            return Err(crate::cluster::Unswitched::Refused(String::from(
                "the cluster refused the switch while this worker was held",
            )));
        }
        if switch.machine.0.starts_with("prepared-stopped-refused") {
            let held = RUN_HELD.lock().unwrap().get(&switch.machine.0).cloned();
            if let Some((told, released)) = held {
                told.cancel();
                released.cancelled().await;
            }
            return Err(crate::cluster::Unswitched::Refused(String::from(
                "the cluster is not as the switch expects it",
            )));
        }
        if switch.machine.0.starts_with("prepared-refused") {
            return Err(crate::cluster::Unswitched::Refused(String::from(
                "the cluster is not as the switch expects it",
            )));
        }
        if switch.machine.0.starts_with("prepared-copy-late") {
            let (local, late) = (Arc::clone(&self.local), switch.clone());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let agreed = local.switch(late.clone(), by).await.is_ok();
                LATE_COPIES
                    .lock()
                    .unwrap()
                    .push((late.machine.0.clone(), agreed));
            });
            return Err(crate::cluster::Unswitched::Refused(String::from(
                "a volume of the machine is not open on the worker it leaves",
            )));
        }
        if switch.machine.0.starts_with("prepared-control-gone") {
            tokio::time::sleep(Duration::from_secs(3)).await;
            return self.local.switch(switch, by).await;
        }
        if switch.machine.0.starts_with("prepared-unproposed") {
            return Err(crate::cluster::Unswitched::NotProposed(String::from(
                "the reports this worker made before it are not decided in time",
            )));
        }
        if switch.machine.0.starts_with("prepared-reproposed") {
            self.local.switch(switch, by).await?;
            return Err(crate::cluster::Unswitched::Refused(String::from(
                "the machine is not on the worker it leaves",
            )));
        }
        self.local.switch(switch, by).await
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

    fn peer(&self, _worker: &NodeName) -> Option<crate::peers::Client> {
        let traced = virtax_program::telemetry::grpc::traced_channel(
            virtax_program::unix_channel(self.peer.clone()),
            crate::proto::METHODS,
            virtax_program::telemetry::grpc::always_traced,
        );
        Some(
            crate::proto::workers_client::WorkersClient::with_interceptor(
                traced,
                virtax_cluster::proof::NodeProof::default().carry(),
            ),
        )
    }
}

/// Each earlier copy of a refused switch that reached the cluster late, by
/// machine, and whether the cluster agreed it.
pub(super) static LATE_COPIES: Mutex<Vec<(String, bool)>> = Mutex::new(Vec::new());

/// What worker-1 was asked while machine `m` moved to it from worker-0.
pub(super) struct Handed {
    /// Whether worker-0 gave back a place after the switch (see the
    /// "held-after-switch" machines).
    pub(super) gave_back: bool,
    pub(super) comings: Vec<crate::proto::Coming>,
    /// How each expect said the machine is built.
    pub(super) expected: Vec<Option<vmm::AsBuilt>>,
    /// Whether each expect said worker-0 answers for its machines' assets.
    pub(super) shows: Vec<bool>,
    /// What worker-0's storage server was ordered and did.
    pub(super) here: Arc<Mutex<Here>>,
    /// The cluster's state once the move ended.
    pub(super) state: Arc<State>,
    /// The phase each of worker-0's vmms says its machine is in, then.
    pub(super) phases: Vec<i32>,
    /// What worker-0's host module was asked and read, in order.
    pub(super) asked: Vec<Seen>,
    /// How many rounds worker-0 had sent at each ask from its rounds' guard
    /// on, when its module writes from the guard on.
    pub(super) guard_rounds: Vec<usize>,
    /// How many readers of the machine's memory worker-0 made, and for each
    /// one let go of, how much of `asked` had been asked by then.
    pub(super) readers: usize,
    pub(super) let_go: Vec<usize>,
    /// The regions each reader worker-0 made region by region was made for.
    pub(super) region_lists: Vec<Vec<(RegionName, u64, u64)>>,
    /// Every chunk of the machine's pages worker-1 took, rounds and last.
    pub(super) chunks: Vec<crate::proto::PageChunk>,
    /// Each time worker-1 was asked to take the machine's packets: the
    /// request, and the phase of worker-0's vmm and how many times it had
    /// saved the machine's state at that moment.
    pub(super) redirects: Vec<(crate::proto::RedirectRequest, Option<i32>, usize)>,
    /// Why each called-off move of the machine stayed, as worker-0 said.
    pub(super) stayed: Vec<String>,
    /// How long the move took, from the cluster asking it to its end.
    pub(super) took: Duration,
    /// For a machine worker-1 does not run at first: what worker-0 held of
    /// it once its move's own asking was over, the reason it gave, and
    /// whether it let it go once worker-1 ran it.
    pub(super) kept: Option<Kept>,
    /// The steps worker-0 took on the files it reads again when it starts.
    pub(super) steps: Arc<durable::recording::Recording>,
    /// Where worker-0 keeps what it holds.
    pub(super) held: PathBuf,
    /// How many times worker-0's vmms were ordered to pause their machines.
    pub(super) pauses: usize,
    /// The taps worker-0 made and has, once the move ended, and how many it
    /// made in all.
    pub(super) taps: (Vec<String>, usize),
    /// For a machine whose name ends `-moved-again`, moved to worker-1 a
    /// second time once the first move ended: worker-0's vmms' pauses and
    /// worker-1's expects before it, and how long it took to end.
    pub(super) twice: Option<(usize, usize, Duration)>,
}

/// What worker-0 kept of a machine that moved and was not run.
#[derive(Debug)]
pub(super) struct Kept {
    pub(super) held: Vec<i32>,
    /// What worker-0 held of it after it was wanted hibernated meanwhile.
    pub(super) held_wanted_otherwise: Option<Vec<i32>>,
    pub(super) waiting: Option<String>,
    pub(super) ended: bool,
}

/// Moves machine `m` from worker-0, whose vmm says it is built as `built`,
/// to a worker-1 that writes down what it is asked.
async fn hand_over(built: Option<vmm::AsBuilt>) -> Handed {
    hand_over_named("m", built).await
}

/// As [`hand_over`], for a machine named `name`: one named `prepared...` is
/// one worker-1 says it has a vmm built ahead for.
pub(super) async fn hand_over_named(name: &str, built: Option<vmm::AsBuilt>) -> Handed {
    hand_over_ending(name, built, "worker-1").await
}

/// As [`hand_over_named`], waiting until the machine is on `ends_on` and no
/// longer moving.
pub(super) async fn hand_over_ending(
    name: &str,
    built: Option<vmm::AsBuilt>,
    ends_on: &str,
) -> Handed {
    hand_over_shaped(name, built, ends_on, |_| {}).await
}

/// As [`hand_over_ending`], with worker-0's host module shaped by `shape`
/// before the machine moves.
pub(super) async fn hand_over_shaped(
    name: &str,
    built: Option<vmm::AsBuilt>,
    ends_on: &str,
    shape: impl FnOnce(&mut Module),
) -> Handed {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let here: Arc<Mutex<Here>> = Arc::default();
    here.lock().unwrap().old_build = name.starts_with("prepared-old-storage");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: here.clone(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let peer_at = directory.path().join("worker-1.sock");
    let (peers, mut asked) = crate::peers::peers();
    let taken: Arc<Mutex<Vec<crate::proto::PageChunk>>> = Arc::default();
    let peers = match super::shown::here_for(name) {
        Some(here) => peers.processors(here),
        None => peers,
    };
    let peers = match super::shown::msrs_for(name) {
        Some(here) => peers.msrs(here),
        None => peers,
    };
    let peer_serving = {
        let (at, stop, taken) = (peer_at.clone(), stop.clone(), Arc::clone(&taken));
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers,
                        Arc::clone(&taken),
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let comings = Arc::new(Mutex::new(Vec::<crate::proto::Coming>::new()));
    let expected = Arc::new(Mutex::new(Vec::<Option<vmm::AsBuilt>>::new()));
    let shows = Arc::new(Mutex::new(Vec::<bool>::new()));
    let redirects = Arc::new(Mutex::new(Vec::new()));
    let processes = Arc::new(FakeProcesses::default());
    let answering = {
        let (comings, expected, shows, redirects, processes) = (
            comings.clone(),
            expected.clone(),
            shows.clone(),
            redirects.clone(),
            processes.clone(),
        );
        tokio::spawn(async move {
            while let Some(asking) = asked.recv().await {
                let mut answer = Ok(());
                match asking.asked {
                    crate::peers::Asked::Bring(coming) => {
                        if coming.handed_over && coming.machine.contains("bring-refused") {
                            answer = Err(String::from("the pool part is refused"));
                        }
                        comings.lock().unwrap().push(coming);
                    }
                    crate::peers::Asked::Expect {
                        machine,
                        built,
                        shows: said,
                        regions,
                        ..
                    } => {
                        EXPECT_REGIONS
                            .lock()
                            .unwrap()
                            .push((machine.0.clone(), regions.len()));
                        expected.lock().unwrap().push(built);
                        shows.lock().unwrap().push(said);
                    }
                    crate::peers::Asked::Redirect {
                        request,
                        redirected,
                    } => {
                        let (phase, saves) = processes
                            .running
                            .lock()
                            .unwrap()
                            .values()
                            .find_map(|(_, vmm)| {
                                let held = vmm.0.lock().unwrap();
                                held.holding
                                    .as_ref()
                                    .filter(|(machine, _)| machine.id == request.machine)
                                    .map(|(_, phase)| (Some(*phase), held.saves))
                            })
                            .unwrap_or((None, 0));
                        let machine = request.machine.clone();
                        redirects.lock().unwrap().push((request, phase, saves));
                        if machine.contains("redirect-slow") {
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(3)).await;
                                let _ = redirected.send(Ok(5));
                            });
                            let _ = asking.answer.send(Ok(()));
                            continue;
                        }
                        let taken = if machine.contains("redirect-refused") {
                            Err(String::from("no machine is on its way here"))
                        } else if machine.contains("redirect-dropped") {
                            crate::work::redirect::flips::said(format!(
                                "worker-1: {machine} took its packets"
                            ));
                            Err(String::from("the answer was lost on the way"))
                        } else {
                            crate::work::redirect::flips::said(format!(
                                "worker-1: {machine} took its packets"
                            ));
                            Ok(5)
                        };
                        let _ = redirected.send(taken);
                    }
                    crate::peers::Asked::Forget { machine, .. } => {
                        crate::work::redirect::flips::said(format!(
                            "worker-1: {machine} forgotten"
                        ));
                    }
                    _ => {}
                }
                let _ = asking.answer.send(answer);
            }
        })
    };
    let memory = FakeMemory::default();
    memory.0.lock().unwrap().written = vec![512 << 20, 1 << 20];
    let mut shape = Some(shape);
    let sockets = Sockets::default();
    want(
        &local,
        Want::Volume {
            volume: format!("{name}.root").as_str().into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: name.into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: match name.contains("net") {
                    true => eth0("10.64.0.3"),
                    false => Vec::new(),
                },
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: format!("{name}.root").as_str().into(),
            }],
            begin: None,
        },
    )
    .await;
    let peered = Arc::new(Peered {
        local: local.clone(),
        peer: peer_at,
    });
    let link = Link::open(link_at, local.clone());
    let heard = Arc::clone(&link.heard);
    let worker = Worker::new(Parts {
        cluster: peered.clone(),
        link,
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let steps = Arc::new(durable::recording::Recording::default());
    local.written_with(steps.clone());
    {
        let name = name.to_owned();
        steps.watching(move || super::carried::of(&name).len().to_string());
    }
    let worker = worker.with_steps(steps.clone());
    if name.contains("-regions-remade") {
        // Between the rounds' start and the hold, the machine's first
        // region is made again under another name, as a region ended and
        // made anew would be: asked at the guard's ask.
        let shared = worker.shared();
        let machine = MachineId::from(name);
        memory.0.lock().unwrap().on_ask = Some(Box::new(move |ask| {
            if ask == 2
                && let Some(held) = lock(&shared.held).0.get_mut(&machine)
                && let Some(region) = held.regions.first_mut()
            {
                region.name = RegionName::from(format!("{}-remade", region.name).as_str());
            }
        }));
    }
    let working_stop = CancellationToken::new();
    let worker = match name.starts_with("prepared-each") {
        true => worker.with_move_connections(virtax_cluster::configuration::MoveConnections::Each),
        false => worker,
    };
    let worker = match name.starts_with("pool-way") {
        true => worker.with_move_way(virtax_cluster::configuration::MoveWay::Pool),
        false => worker,
    };
    let mut working = tokio::spawn(worker.work(working_stop.clone()));
    want(&local, phase_of(name, Phase::Running)).await;
    let run_held = name.starts_with("prepared-stopped").then(|| {
        let held = (CancellationToken::new(), CancellationToken::new());
        RUN_HELD
            .lock()
            .unwrap()
            .insert(name.to_owned(), held.clone());
        held
    });
    for (_, vmm) in processes.running.lock().unwrap().values() {
        vmm.0.lock().unwrap().built.clone_from(&built);
    }
    if let Some(shape) = shape.take() {
        shape(&mut memory.0.lock().unwrap());
    }
    // A disk the fake storage server says is in the pool as far as
    // PUSHED_FIRST is moved only once this worker has heard so, as a disk
    // that was written before its move is: its first telling then names
    // that place, whatever else runs beside the test.
    if name.contains("pushed-") {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !heard.read(|heard| {
                heard
                    .pushed
                    .values()
                    .any(|(through, _)| *through >= super::PUSHED_FIRST)
            }) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the worker hears how far the disk is in the pool before the move");
    }

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                m.moving = Some("worker-1".into());
                if name.contains("-lagging") {
                    m.phase = Phase::Stopped;
                }
                if name.starts_with("prepared-late") {
                    m.held_still_at_most = Some(Duration::from_millis(600));
                }
                if name.contains("redirect-slow") {
                    m.held_still_at_most = Some(Duration::from_millis(300));
                }
            }
            if name.contains("-not-open")
                && let Some(volume) = state
                    .volumes
                    .get_mut(&VolumeName::from(format!("{name}.root").as_str()))
            {
                volume.open = None;
            }
        })
        .unwrap();
    let asked_to_move = Instant::now();
    if let Some((told, released)) = &run_held {
        tokio::time::timeout(Duration::from_secs(10), told.cancelled())
            .await
            .expect("the move reaches its switch's last steps");
        working_stop.cancel();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !working.is_finished(),
            "the stop waits for the move that holds the machine still"
        );
        released.cancel();
        tokio::time::timeout(Duration::from_secs(30), &mut working)
            .await
            .expect("the stop ends once the move's last step is done")
            .unwrap()
            .unwrap();
    }
    let mut brought_mid = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if name.contains("back-mid") && !brought_mid {
                let sent = super::LASTS
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(machine, part, _)| machine == name && *part == 0)
                    .count();
                if sent >= 2 {
                    brought_mid = true;
                    local
                        .change(|state| {
                            if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                                m.on = Some("worker-0".into());
                                m.moving = None;
                                m.arriving = None;
                            }
                        })
                        .unwrap();
                }
            }
            let state = local.state();
            let machine = &state.machines[&MachineId::from(name)];
            if machine.on == Some(ends_on.into()) && machine.moving.is_none() {
                break;
            }
            drop(state);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the move ends");
    let took = asked_to_move.elapsed();
    let mut twice = None;
    if name.ends_with("-moved-again") {
        let pauses_before: usize = processes
            .running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap().pauses)
            .sum();
        let expects_before = expected.lock().unwrap().len();
        local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                    m.moving = Some("worker-1".into());
                }
            })
            .unwrap();
        let again = Instant::now();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let state = local.state();
                let machine = &state.machines[&MachineId::from(name)];
                if machine.on == Some(ends_on.into()) && machine.moving.is_none() {
                    break;
                }
                drop(state);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the second move ends");
        twice = Some((pauses_before, expects_before, again.elapsed()));
    }
    if name.contains("early-hibernated") {
        local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                    m.wanted = Phase::Hibernated;
                }
            })
            .unwrap();
    }
    if ends_on != "worker-1" {
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            let forgotten = format!("worker-1: {name} forgotten");
            while !crate::work::redirect::flips::of(name).contains(&forgotten) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }
    let held_here = |processes: &FakeProcesses| -> Vec<i32> {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .filter_map(|(_, vmm)| {
                vmm.0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .map(|(_, phase)| *phase)
            })
            .collect()
    };
    // Once the machine runs on worker-1, worker-0 gives its disk up and then
    // ends its still copy: both are waited for (a machine that never runs
    // there is waited for below), since the move is over only then.
    if ends_on == "worker-1" && name.starts_with("prepared") {
        let volume = format!("{name}.root");
        let waits_for_its_vmm = !name.contains("never-runs");
        let _ = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let let_go = {
                    let here = here.lock().unwrap();
                    here.dropped.contains(&volume)
                        || here
                            .disks
                            .iter()
                            .any(|(what, of)| *what == "give up" && *of == volume)
                };
                if let_go && (!waits_for_its_vmm || held_here(&processes).is_empty()) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }
    if name.contains("-silent") {
        tokio::time::sleep(Duration::from_secs(4)).await;
        let waiting = crate::waiting::reason(&MachineId::from(name), crate::waiting::Source::Moved);
        let held = held_here(&processes);
        SILENT
            .lock()
            .unwrap()
            .insert(name.to_owned(), (waiting, held));
        local
            .change(|state| {
                if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                    m.wanted = Phase::Stopped;
                }
            })
            .unwrap();
    }
    let mut kept = None;
    if name.contains("never-runs") {
        tokio::time::sleep(crate::work::MOVING_ON + Duration::from_secs(4)).await;
        let waiting = crate::waiting::reason(&MachineId::from(name), crate::waiting::Source::Moved);
        let held = held_here(&processes);
        let mut held_wanted_otherwise = None;
        if name.contains("hibernated") {
            local
                .change(|state| {
                    if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                        m.wanted = Phase::Hibernated;
                    }
                })
                .unwrap();
            tokio::time::sleep(Duration::from_secs(12)).await;
            held_wanted_otherwise = Some(held_here(&processes));
            local
                .change(|state| {
                    if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                        m.wanted = Phase::Running;
                    }
                })
                .unwrap();
        }
        super::RUNS_NOW.lock().unwrap().insert(name.to_owned());
        let volume = format!("{name}.root");
        let let_go = || {
            let here = here.lock().unwrap();
            here.dropped.contains(&volume)
                || here
                    .disks
                    .iter()
                    .any(|(what, of)| *what == "give up" && *of == volume)
        };
        let ended = tokio::time::timeout(Duration::from_secs(25), async {
            while !held_here(&processes).is_empty() || !let_go() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .is_ok();
        kept = Some(Kept {
            held,
            held_wanted_otherwise,
            waiting,
            ended,
        });
    }
    if name.contains("held-") {
        for n in 0..8 {
            want(
                &local,
                Want::Volume {
                    volume: format!("{name}-nudge-{n}").as_str().into(),
                    size: 64 * MIB,
                    over: Vec::new(),
                },
            )
            .await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    // Switched away at the ninth rules, then switched back here while a
    // pass of this worker decides from a view from before: the record has
    // the volume and its live layer's places here again (one granted to the
    // layer since this worker's own switch), the view still has them on
    // worker-1. This worker writes the layer: nothing of it is given back.
    let gave_back = match name.contains("held-after-switch") {
        false => false,
        true => {
            local.at_the_ninth_rules();
            let volume = VolumeName::from(format!("{name}.root").as_str());
            let live = local.state().volumes[&volume]
                .live
                .clone()
                .expect("a live layer");
            let placed = |at: u64, by: &str| crate::state::Placed {
                on: "pool".into(),
                at,
                by: by.into(),
            };
            local
                .change(|state| {
                    let moved = state.volumes.get_mut(&volume).expect("the volume");
                    moved.open = Some("worker-1".into());
                    moved.held = Some("worker-1".into());
                    state
                        .layers
                        .get_mut(&live)
                        .expect("the live layer")
                        .segments = vec![placed(14 * 64 * MIB, "worker-1")];
                })
                .unwrap();
            peered.lag();
            local
                .change(|state| {
                    let back = state.volumes.get_mut(&volume).expect("the volume");
                    back.open = Some("worker-0".into());
                    back.held = Some("worker-0".into());
                    state
                        .layers
                        .get_mut(&live)
                        .expect("the live layer")
                        .segments = vec![
                        placed(14 * 64 * MIB, "worker-0"),
                        placed(15 * 64 * MIB, "worker-0"),
                    ];
                })
                .unwrap();
            for n in 0..20 {
                want(
                    &local,
                    Want::Volume {
                        volume: format!("{name}-look-{n}").as_str().into(),
                        size: 64 * MIB,
                        over: Vec::new(),
                    },
                )
                .await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            LAGGING.lock().unwrap().clear();
            local.registered().iter().any(|change| {
                matches!(change, Change::GivenBack { layer: crate::state::AnyLayer::Disk(of), .. } if *of == live)
            })
        }
    };
    let phases = processes
        .running
        .lock()
        .unwrap()
        .values()
        .filter_map(|(_, vmm)| {
            vmm.0
                .lock()
                .unwrap()
                .holding
                .as_ref()
                .map(|(_, phase)| *phase)
        })
        .collect();
    let pauses = processes
        .running
        .lock()
        .unwrap()
        .values()
        .map(|(_, vmm)| vmm.0.lock().unwrap().pauses)
        .sum();
    working_stop.cancel();
    if run_held.is_none() {
        working.await.unwrap().unwrap();
    }
    stop.cancel();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
    let comings = comings.lock().unwrap().clone();
    let expected = expected.lock().unwrap().clone();
    let shows = shows.lock().unwrap().clone();
    let redirects = redirects.lock().unwrap().clone();
    let stayed = local
        .stayed()
        .into_iter()
        .filter(|(of, _)| *of == MachineId::from(name))
        .map(|(_, why)| why)
        .collect();
    let (asked, guard_rounds, readers, let_go, region_lists) = {
        let module = memory.0.lock().unwrap();
        (
            module.seen.clone(),
            module
                .from_guard
                .as_ref()
                .map(|from_guard| from_guard.asked.clone())
                .unwrap_or_default(),
            module.readers,
            module.let_go.clone(),
            module.region_lists.clone(),
        )
    };
    let chunks = taken.lock().unwrap().clone();
    Handed {
        comings,
        expected,
        shows,
        here,
        state: local.state(),
        phases,
        kept,
        asked,
        guard_rounds,
        readers,
        let_go,
        region_lists,
        chunks,
        redirects,
        stayed,
        took,
        steps,
        held: directory.path().join("held.json"),
        pauses,
        gave_back,
        taps: (
            processes.taps.lock().unwrap().iter().cloned().collect(),
            processes
                .taps_made
                .load(std::sync::atomic::Ordering::Relaxed),
        ),
        twice,
    }
}

#[tokio::test]
async fn only_the_hand_over_gives_the_machines_address_to_the_worker_it_moves_to() {
    let Handed { comings, .. } = hand_over(None).await;
    let [last] = comings.as_slice() else {
        panic!(
            "worker-1 is told to bring what of the machine is in the pool once, at the hand-over: the rounds send its memory straight; it was told {} times",
            comings.len()
        );
    };
    assert!(
        last.handed_over,
        "the hand-over, once the machine is held still and its disks let go, gives worker-1 its address"
    );
}

/// The worker a machine moves to is told how the machine is built, as its
/// vmm here says, so that it builds the vmm it keeps for it ahead the same.
#[tokio::test]
async fn the_worker_a_machine_moves_to_is_told_how_its_vmm_here_has_it_built() {
    let built = vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 2,
        room_memory: 128 * MIB,
        queues: 2,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "root".into(),
            queues: 2,
        }],
        assets: Some("the assets the machine sees".into()),
        shown: "leaf 0x7.0 Ebx 0x1".into(),
        msrs: vec![0x10, 0x1db],
    };
    let Handed {
        expected, shows, ..
    } = hand_over(Some(built.clone())).await;
    assert_eq!(
        expected,
        vec![Some(built)],
        "worker-1 is asked once to expect the machine, told how it is built here"
    );
    assert_eq!(
        shows,
        vec![true],
        "worker-1 is told it may ask this worker for the assets the machine sees"
    );
}

/// A vmm that does not say how its machine is built leaves the worker it
/// moves to without it: that worker then takes and starts the machine.
#[tokio::test]
async fn a_vmm_that_does_not_say_how_its_machine_is_built_sends_nothing_ahead() {
    let Handed { expected, .. } = hand_over(None).await;
    assert_eq!(
        expected,
        vec![None],
        "worker-1 is asked once to expect the machine, told nothing of how it is built"
    );
}

/// A cluster that writes down every report its worker makes, then passes it
/// on.
pub(super) struct Recorded {
    pub(super) inner: Peered,
    pub(super) seen: Arc<Mutex<Vec<Change>>>,
}

impl Recorded {
    /// The reports of `machine` that said it stopped.
    pub(super) fn stopped(seen: &Mutex<Vec<Change>>, machine: &str) -> Vec<Change> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|change| {
                matches!(change, Change::Transition { machine: id, to: Phase::Stopped, .. } if id.0 == machine)
            })
            .cloned()
            .collect()
    }
}

impl Cluster for Recorded {
    fn node(&self) -> &NodeName {
        self.inner.node()
    }

    fn state(&self) -> Arc<State> {
        self.inner.state()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.changes()
    }

    fn position(&self) -> u64 {
        self.inner.position()
    }

    fn register(&self, change: Change) {
        self.seen.lock().unwrap().push(change.clone());
        self.inner.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.seen.lock().unwrap().push(change.clone());
        self.inner.decide(change).await
    }

    async fn grant(
        &self,
        layer: &crate::state::AnyLayer,
    ) -> Result<crate::state::Placed, crate::state::Refused> {
        self.inner.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.inner.usage(usage).await;
    }

    fn peer(&self, worker: &NodeName) -> Option<crate::peers::Client> {
        self.inner.peer(worker)
    }
}

/// A hand-over through a point holds the machine still: held.json is
/// written in that window unsynced, and synced as it ends.
#[tokio::test]
async fn a_hand_over_writes_held_json_in_its_window_unsynced_and_syncs_it_as_it_ends() {
    let Handed { steps, held, .. } = hand_over_named("m-window", None).await;
    let windows = steps.windows_hold(&held, &allowed_in_a_window(&held));
    assert!(
        wrote_in_a_window(&windows, &held),
        "held.json is written in the window: {windows:?}"
    );
}

/// A hand-over called off once the machine is held still ends its window
/// too, with what was written in it synced.
#[tokio::test]
async fn a_hand_over_called_off_ends_its_window() {
    let Handed { steps, held, .. } =
        hand_over_ending("net-bring-refused-window", None, "worker-0").await;
    let windows = steps.windows_hold(&held, &allowed_in_a_window(&held));
    assert!(!windows.is_empty(), "the machine was held still");
}

/// A worker told to move machines through the pool hands a machine over
/// there even to a worker it reaches straight: nothing of its memory is sent
/// to that worker, and its state and memory are in the pool before the
/// switch.
#[tokio::test]
async fn under_the_pool_way_a_machine_is_handed_over_through_the_pool_to_a_peer_too() {
    let name = "pool-way-peered";
    let Handed { state, chunks, .. } = hand_over_named(name, None).await;
    let lasts = super::LASTS
        .lock()
        .unwrap()
        .iter()
        .filter(|(machine, _, _)| machine == name)
        .count();
    assert_eq!(lasts, 0, "no last was sent to worker-1");
    assert!(chunks.is_empty(), "nor any page: {}", chunks.len());
    let m = &state.machines[&MachineId::from(name)];
    assert_eq!(m.on, Some("worker-1".into()));
    let point = m.from.clone().expect("carried on from its own point");
    assert!(
        state.points[&point].kept_in_pool,
        "its state is in the pool"
    );
}

//! The worker's part in guest services and hooks, with stand-ins of its own so
//! that these tests do not change the ones in `work/tests.rs`.

use super::*;
use virtax_cluster::configuration::Hook;

/// The messages of init's proto as release/before has it (tests/init-before).
#[allow(dead_code, clippy::all, clippy::pedantic)]
mod before {
    include!(concat!(env!("OUT_DIR"), "/init_before/virtax.init.rs"));
}

/// The methods init's services had in release/before.
const BEFORE_METHODS: &[&str] = include!(concat!(env!("OUT_DIR"), "/init_before/methods.rs"));

#[derive(Default)]
struct Seen {
    holding: Option<(String, i32)>,
    assets: Vec<String>,
    gained: Vec<String>,
    library: Option<String>,
    asked_which: usize,
    replaced: Vec<String>,
    /// The library init used when each begin came, in order.
    begun_under: Vec<String>,
    /// The machine's init is the build before's: it answers with that proto,
    /// and a call that proto has not is unimplemented.
    before: bool,
    told: Telltale,
    /// The ends of the machine's command this init has; an init of the build
    /// before does not know the question.
    ends: Vec<init::End>,
    /// Whether an init of the build before was asked how the command ended.
    refused_ended: bool,
    replace_fails_once: bool,
    /// The first call after a replace is cut, as the old library's
    /// connection is: what comes then, in order.
    cuts: bool,
    after_replace: Option<Vec<String>>,
    slow: Slowed,
}

/// What every stand-in vmm of a trial does slowly, and whether its calls are
/// refused while it holds its machine paused, as the real vmm's are.
#[derive(Default)]
struct Slow {
    which: Option<Duration>,
    save: Option<Duration>,
    refuses_paused: bool,
}

type Slowed = Arc<Mutex<Slow>>;

/// A moment init answers only after a while, and what it was asked and
/// answered, in order.
#[derive(Default)]
struct Told {
    slow: Option<(init::Hook, Duration)>,
    said: Vec<String>,
}

type Telltale = Arc<Mutex<Told>>;

type Heard = Arc<Mutex<Vec<(String, init::Hook)>>>;

#[derive(Clone, Default)]
struct ServicesVmm(Arc<Mutex<Seen>>, Begun, Heard);

impl ServicesVmm {
    fn busy(&self) -> Result<Response<vmm::Busy>, Status> {
        let seen = self.0.lock().unwrap();
        let (id, phase) = seen
            .holding
            .clone()
            .ok_or_else(|| Status::failed_precondition("this vmm has no machine"))?;
        Ok(Response::new(vmm::Busy {
            holding: Some(machine::Machine {
                id,
                ..Default::default()
            }),
            phase,
            boots: 0,
            ..Default::default()
        }))
    }

    fn to(&self, phase: machine::Phase) -> Result<Response<vmm::Busy>, Status> {
        if let Some((_, now)) = &mut self.0.lock().unwrap().holding {
            *now = phase.into();
        }
        self.busy()
    }

    fn answer(bytes: Vec<u8>) -> Response<tonic::codegen::BoxStream<vmm::Characters>> {
        Response::new(Box::pin(tokio_stream::iter([Ok(vmm::Characters {
            bytes,
        })])))
    }
}

#[tonic::async_trait]
impl Vmm for ServicesVmm {
    async fn holding(
        &self,
        _: Request<vmm::HoldingRequest>,
    ) -> Result<Response<vmm::HoldingAnswer>, Status> {
        let holding = match self.busy() {
            Ok(busy) => vmm::holding_answer::Holding::Busy(Box::new(busy.into_inner())),
            Err(_) => vmm::holding_answer::Holding::Spare(vmm::Spare::default()),
        };
        Ok(Response::new(vmm::HoldingAnswer {
            holding: Some(holding),
        }))
    }

    async fn take(
        &self,
        request: Request<vmm::TakeRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        let request = request.into_inner();
        {
            let mut seen = self.0.lock().unwrap();
            seen.assets = request
                .fittings
                .as_ref()
                .and_then(|fittings| fittings.assets.clone())
                .map(|assets| assets.from)
                .unwrap_or_default();
            seen.holding = Some((
                request
                    .machine
                    .map(|machine| machine.id)
                    .unwrap_or_default(),
                machine::Phase::Stopped.into(),
            ));
        }
        self.busy()
    }

    async fn start(&self, _: Request<vmm::StartRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Running)
    }

    async fn stop(&self, _: Request<vmm::StopRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Stopped)
    }

    async fn pause(&self, _: Request<vmm::PauseRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Paused)
    }

    async fn resume(&self, _: Request<vmm::ResumeRequest>) -> Result<Response<vmm::Busy>, Status> {
        self.to(machine::Phase::Running)
    }

    /// As the real vmm: NoAssets for a machine given no assets, else a file
    /// of the assets it sees.
    async fn seen(&self, _: Request<vmm::SeenRequest>) -> Result<Response<vmm::Seen>, Status> {
        let assets = {
            let seen = self.0.lock().unwrap();
            if seen.holding.is_none() {
                return Err(Status::failed_precondition("this vmm has no machine"));
            }
            seen.assets.clone()
        };
        if assets.is_empty() {
            return Err(virtax_program::failure(
                tonic::Code::FailedPrecondition,
                "the machine was given no assets",
                "virtax.vmm.NoAssets",
                &vmm::NoAssets {},
            ));
        }
        let directory = std::env::temp_dir().join("virtax-services-seen");
        let name = assets.join("+").replace('/', "_");
        let file = directory.join(format!("{name}.assets"));
        std::fs::create_dir_all(&directory).map_err(|error| Status::internal(error.to_string()))?;
        std::fs::write(&file, format!("the assets {}\n", assets.join(" ")))
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(vmm::Seen {
            file: file.display().to_string(),
            assets: name,
        }))
    }

    async fn save(&self, _: Request<vmm::SaveRequest>) -> Result<Response<vmm::Saved>, Status> {
        let slow = self.0.lock().unwrap().slow.lock().unwrap().save;
        if let Some(slow) = slow {
            tokio::time::sleep(slow).await;
        }
        Ok(Response::new(vmm::Saved {
            bytes: vec![7, 7, 7],
        }))
    }

    async fn gain(
        &self,
        request: Request<vmm::GainRequest>,
    ) -> Result<Response<vmm::Busy>, Status> {
        self.0.lock().unwrap().gained.push(request.into_inner().at);
        self.busy()
    }

    async fn call(
        &self,
        request: Request<Streaming<vmm::CallRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
        let said = request
            .into_inner()
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("init is asked nothing"))?;
        let bytes = said.said.unwrap_or_default().bytes;
        let (machine, phase) = self.0.lock().unwrap().holding.clone().unwrap_or_default();
        let (refuses_paused, slow_which) = {
            let seen = self.0.lock().unwrap();
            let slow = seen.slow.lock().unwrap();
            (slow.refuses_paused, slow.which)
        };
        if refuses_paused && phase == i32::from(machine::Phase::Paused) {
            return Err(virtax_program::failure(
                tonic::Code::FailedPrecondition,
                "the machine is paused",
                "virtax.machine.WrongPhase",
                &machine::WrongPhase {
                    phase: machine::Phase::Paused.into(),
                    toward: None,
                },
            ));
        }
        if said.method == "/virtax.init.Root/Which"
            && let Some(slow) = slow_which
        {
            tokio::time::sleep(slow).await;
        }
        if self.0.lock().unwrap().before {
            if said.method == "/virtax.init.Root/Replace"
                && std::mem::take(&mut self.0.lock().unwrap().replace_fails_once)
            {
                return Err(Status::unavailable("the library could not be put in place"));
            }
            return self.as_before(&said.method, &bytes, machine);
        }
        {
            let mut seen = self.0.lock().unwrap();
            let library = seen.library.clone().unwrap_or_default();
            let first = seen.after_replace.as_ref().is_some_and(Vec::is_empty);
            let cut = seen.cuts && first;
            if let Some(after) = &mut seen.after_replace {
                let method = said.method.rsplit('/').next().unwrap_or_default();
                after.push(match (cut, method) {
                    (true, _) => format!("cut {method}"),
                    (false, "Which") => format!("Which {library}"),
                    (false, _) => method.to_owned(),
                });
            }
            if cut {
                return Err(Status::cancelled("The operation was cancelled"));
            }
        }
        match said.method.as_str() {
            "/virtax.init.Init/Begin" => {
                let begun = init::BeginRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let answer = init::BeginAnswer {
                    began: begun.machine.clone(),
                    unset: Vec::new(),
                };
                {
                    let mut seen = self.0.lock().unwrap();
                    let under = seen
                        .library
                        .clone()
                        .unwrap_or_else(|| "init-old".to_owned());
                    seen.begun_under.push(under);
                }
                self.1.lock().unwrap().push(begun);
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Init/Told" => {
                let asked = init::ToldRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let told = Arc::clone(&self.0.lock().unwrap().told);
                let moment = asked.moment();
                let slow = {
                    let mut told = told.lock().unwrap();
                    told.said.push(format!("asked {}", moment.as_str_name()));
                    told.slow.filter(|(slow, _)| *slow == moment)
                };
                if let Some((_, after)) = slow {
                    tokio::time::sleep(after).await;
                }
                told.lock()
                    .unwrap()
                    .said
                    .push(format!("answered {}", moment.as_str_name()));
                self.2.lock().unwrap().push((machine, moment));
                let answer = init::ToldAnswer {
                    answered: vec!["try-echo".to_owned()],
                };
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Root/Which" => {
                let mut seen = self.0.lock().unwrap();
                seen.asked_which += 1;
                let library = seen
                    .library
                    .clone()
                    .unwrap_or_else(|| "init-old".to_owned());
                Ok(Self::answer(init::WhichAnswer { library }.encode_to_vec()))
            }
            "/virtax.init.Root/Replace" => {
                let asked = init::ReplaceRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let mut seen = self.0.lock().unwrap();
                seen.replaced.push(asked.library.clone());
                seen.library = Some(asked.library.clone());
                seen.after_replace = Some(Vec::new());
                Ok(Self::answer(
                    init::ReplaceAnswer {
                        library: asked.library,
                    }
                    .encode_to_vec(),
                ))
            }
            "/virtax.init.Init/Stop" => Ok(Self::answer(
                init::StopAnswer { stopped: true }.encode_to_vec(),
            )),
            "/virtax.init.Init/Ended" => {
                let asked = init::EndedRequest::decode(bytes.as_slice())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let ends = self.0.lock().unwrap().ends.clone();
                let end = ends.into_iter().find(|end| end.number > asked.after);
                if end.is_none() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok(Self::answer(init::EndedAnswer { end }.encode_to_vec()))
            }
            _ => Err(Status::invalid_argument("init is asked nothing it knows")),
        }
    }
}

impl ServicesVmm {
    /// What an init of the build before answers `method` with `bytes`, in
    /// that build's proto.
    fn as_before(
        &self,
        method: &str,
        bytes: &[u8],
        machine: String,
    ) -> Result<Response<tonic::codegen::BoxStream<vmm::Characters>>, Status> {
        if !BEFORE_METHODS.contains(&method) {
            if method == "/virtax.init.Init/Ended" {
                self.0.lock().unwrap().refused_ended = true;
            }
            return Err(Status::unimplemented(format!(
                "the init of the build before has no {method}"
            )));
        }
        let bad = |error: prost::DecodeError| Status::invalid_argument(error.to_string());
        match method {
            "/virtax.init.Init/Begin" => {
                let begun = before::BeginRequest::decode(bytes).map_err(bad)?;
                let answer = before::BeginAnswer {
                    began: begun.machine.clone(),
                    unset: Vec::new(),
                };
                let now =
                    init::BeginRequest::decode(begun.encode_to_vec().as_slice()).map_err(bad)?;
                self.1.lock().unwrap().push(now);
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Init/Told" => {
                let asked = before::ToldRequest::decode(bytes).map_err(bad)?;
                let moment = init::ToldRequest::decode(asked.encode_to_vec().as_slice())
                    .map_err(bad)?
                    .moment();
                self.2.lock().unwrap().push((machine, moment));
                let answer = before::ToldAnswer {
                    answered: vec!["try-echo".to_owned()],
                };
                Ok(Self::answer(answer.encode_to_vec()))
            }
            "/virtax.init.Root/Which" => {
                let mut seen = self.0.lock().unwrap();
                seen.asked_which += 1;
                let library = seen
                    .library
                    .clone()
                    .unwrap_or_else(|| "init-before".to_owned());
                Ok(Self::answer(
                    before::WhichAnswer { library }.encode_to_vec(),
                ))
            }
            "/virtax.init.Root/Replace" => {
                let asked = before::ReplaceRequest::decode(bytes).map_err(bad)?;
                let mut seen = self.0.lock().unwrap();
                seen.replaced.push(asked.library.clone());
                seen.library = Some(asked.library.clone());
                // This worker's library in its place: from now on the
                // machine's init is this build's.
                seen.before = false;
                Ok(Self::answer(
                    before::ReplaceAnswer {
                        library: asked.library,
                    }
                    .encode_to_vec(),
                ))
            }
            "/virtax.init.Init/Stop" => Ok(Self::answer(
                before::StopAnswer { stopped: true }.encode_to_vec(),
            )),
            _ => Err(Status::invalid_argument("init is asked nothing it knows")),
        }
    }
}

#[derive(Clone, Default)]
struct ServicesProcesses {
    running: Arc<Mutex<BTreeMap<PathBuf, (CancellationToken, ServicesVmm)>>>,
    begun: Begun,
    heard: Heard,
    /// Every machine's init is the build before's.
    before: bool,
    told: Telltale,
    /// The ends of the command every machine's init has.
    ends: Vec<init::End>,
    /// The first replacement of init's library fails.
    replace_fails_once: bool,
    /// The first call after a replacement of init's library is cut.
    cuts: bool,
    slow: Slowed,
}

impl ServicesProcesses {
    fn seen(&self, machine: &str) -> Option<(Vec<String>, Vec<String>)> {
        self.running.lock().unwrap().values().find_map(|(_, vmm)| {
            let seen = vmm.0.lock().unwrap();
            seen.holding
                .as_ref()
                .filter(|(id, _)| id == machine)
                .map(|_| (seen.assets.clone(), seen.gained.clone()))
        })
    }

    fn heard(&self, machine: &str) -> Vec<init::Hook> {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .filter(|(by, _)| by == machine)
            .map(|(_, moment)| *moment)
            .collect()
    }

    async fn until_heard(&self, machine: &str, times: usize) -> Vec<init::Hook> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let heard = self.heard(machine);
                if heard.len() >= times {
                    return heard;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the guest services of {machine} are told {times} times"))
    }
}

impl ServicesProcesses {
    fn said(&self) -> Vec<String> {
        self.told.lock().unwrap().said.clone()
    }

    async fn until_said(&self, what: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.said().iter().any(|said| said == what) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("init is never {what}"));
    }
}

impl Processes for ServicesProcesses {
    fn make_tap(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_tap(&self, _: &str) {}

    fn spawn(&self, socket: &Path) -> anyhow::Result<()> {
        let stop = CancellationToken::new();
        let vmm = ServicesVmm(
            Arc::new(Mutex::new(Seen {
                before: self.before,
                told: Arc::clone(&self.told),
                ends: self.ends.clone(),
                replace_fails_once: self.replace_fails_once,
                cuts: self.cuts,
                slow: Arc::clone(&self.slow),
                ..Seen::default()
            })),
            self.begun.clone(),
            self.heard.clone(),
        );
        self.running
            .lock()
            .unwrap()
            .insert(socket.to_owned(), (stop.clone(), vmm.clone()));
        let at = socket.to_owned();
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(VmmServer::new(vmm)),
                &at,
                stop,
            )
            .await
        });
        Ok(())
    }

    async fn end(&self, socket: &Path, _: Duration) -> anyhow::Result<()> {
        let ended = self.running.lock().unwrap().remove(socket);
        if let Some((stop, _)) = ended {
            stop.cancel();
            while socket.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok(())
    }
}

fn begin_with(machine: &str, services: &[&str]) -> Vec<u8> {
    let mut begun = init::BeginRequest::decode(begin_of(machine, &[]).as_slice()).unwrap();
    begun.services = services
        .iter()
        .map(|service| init::UsesService {
            service: (*service).to_owned(),
            config: None,
        })
        .collect();
    begun.encode_to_vec()
}

fn begin(local: &Local, machine: &str, services: &[&str]) {
    local
        .change(|state| {
            if let Some(found) = state.machines.get_mut(&MachineId::from(machine)) {
                found.begin = Some(begin_with(machine, services));
            }
        })
        .unwrap();
}

fn service_part(root: &Path, service: &str) -> PathBuf {
    let part = root.join(service);
    std::fs::create_dir_all(part.join("services").join(service).join("bin")).unwrap();
    std::fs::write(part.join("services").join(format!("{service}.json")), "{}").unwrap();
    std::fs::write(
        part.join("services").join(service).join("bin/service"),
        "program",
    )
    .unwrap();
    part
}

struct Trial {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    stop: CancellationToken,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
    link_at: PathBuf,
    sockets: Sockets,
}

impl Trial {
    fn new(stretches: Vec<Stretch>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, stretches.clone()),
            )
            .unwrap(),
        );
        let stop = CancellationToken::new();
        let link_at = directory.path().join("link.sock");
        let serving = {
            let (at, stop, storage) = (
                link_at.clone(),
                stop.clone(),
                FakeStorage {
                    cluster: local.clone(),
                    kept: Arc::default(),
                    here: Arc::default(),
                    lives: Arc::default(),
                },
            );
            tokio::spawn(async move {
                virtax_program::serve_unix(
                    tonic::transport::Server::builder()
                        .add_service(StorageLinkServer::new(storage)),
                    &at,
                    stop,
                )
                .await
            })
        };
        Self {
            directory,
            local,
            stop,
            serving,
            link_at,
            sockets: Sockets::default(),
        }
    }

    fn worker(
        &self,
        processes: &Arc<ServicesProcesses>,
        memory: FakeMemory,
        maker: Option<Arc<dyn Maker>>,
        guests: crate::services::Guests,
    ) -> Worker<Local, ServicesProcesses> {
        Worker::new(Parts {
            cluster: self.local.clone(),
            link: Link::open(self.link_at.clone(), self.local.clone()),
            memory: Arc::new(memory),
            processes: processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: self.directory.path().join("vmm"),
                blocks: self.directory.path().join("blocks.sock"),
                held: self.directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets: self.sockets.clone(),
            maker,
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_guests(guests)
    }

    async fn create(&self, machine: &str, volume: &str, assets: Option<PathBuf>) {
        want(
            &self.local,
            Want::Create {
                machine: machine.into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: eth0("10.64.0.3"),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: volume.into(),
                }],
                begin: None,
            },
        )
        .await;
    }

    async fn end(self, working: tokio::task::JoinHandle<anyhow::Result<()>>) {
        self.stop.cancel();
        working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

#[tokio::test]
async fn a_machine_gets_its_guest_services_files_when_it_starts_and_gains_the_ones_it_is_given_later()
 {
    let trial = Trial::new(Vec::new());
    let parts = trial.directory.path().join("services");
    let echo = service_part(&parts, "echo");
    let later = service_part(&parts, "later");
    let guests = crate::services::Guests::default();
    guests.put("echo", echo.clone());
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &["echo"]);
    let worker = trial.worker(&processes, FakeMemory::default(), None, guests.clone());
    let working = tokio::spawn(worker.work(trial.stop.clone()));

    want(&trial.local, phase_of("m", Phase::Running)).await;
    let (assets, gained) = processes.seen("m").unwrap();
    assert_eq!(assets, ["/assets".to_owned(), echo.display().to_string()]);
    assert!(gained.is_empty(), "{gained:?}");

    guests.put("later", later.clone());
    begin(&trial.local, "m", &["echo", "later"]);
    let told = told_times(&processes.begun, "m", 2).await;
    assert_eq!(told[1].services.len(), 2);
    let (_, gained) = processes.seen("m").unwrap();
    assert_eq!(gained, ["services"]);

    trial.end(working).await;
}

#[tokio::test]
async fn guest_services_are_told_before_a_capture_and_after_a_start_from_a_point_or_a_wake() {
    let trial = Trial::new(vec![Stretch {
        on: "pool".into(),
        from: 0,
        to: 1 << 30,
    }]);
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", None).await;
    begin(&trial.local, "m", &[]);
    let worker = trial.worker(
        &processes,
        FakeMemory::default(),
        Some(Arc::new(FakeMaker)),
        crate::services::Guests::default(),
    );
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(processes.heard("m").is_empty());

    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    assert_eq!(processes.heard("m"), [init::Hook::BeforeCapture]);

    want(
        &trial.local,
        Want::CarryOn {
            point: "p".into(),
            machine: "n".into(),
        },
    )
    .await;
    begin(&trial.local, "n", &[]);
    want(&trial.local, phase_of("n", Phase::Running)).await;
    assert_eq!(
        processes.until_heard("n", 1).await,
        [init::Hook::AfterStartFromPoint]
    );

    for phase in [Phase::Hibernated, Phase::Running] {
        want(
            &trial.local,
            Want::Want {
                machine: "m".into(),
                phase,
            },
        )
        .await;
        want(&trial.local, phase_of("m", phase)).await;
    }
    assert_eq!(
        processes.until_heard("m", 3).await,
        [
            init::Hook::BeforeCapture,
            init::Hook::BeforeCapture,
            init::Hook::AfterWake
        ]
    );
    trial.end(working).await;
}

/// A machine with a guest service, running, then hibernated, with init
/// answering after-wake only after `slow`.
async fn hibernated_with_a_slow_wake(
    slow: Duration,
    hooks: &[virtax_cluster::configuration::Hook],
) -> (
    Trial,
    Arc<ServicesProcesses>,
    crate::services::Guests,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let trial = Trial::new(vec![Stretch {
        on: "pool".into(),
        from: 0,
        to: 1 << 30,
    }]);
    let parts = trial.directory.path().join("services");
    let guests = crate::services::Guests::default();
    guests.put("echo", service_part(&parts, "echo"));
    guests.hears_of("echo", hooks);
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &["echo"]);
    let worker = trial.worker(
        &processes,
        FakeMemory::default(),
        Some(Arc::new(FakeMaker)),
        guests.clone(),
    );
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    want(
        &trial.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(&trial.local, phase_of("m", Phase::Hibernated)).await;
    processes.told.lock().unwrap().slow = Some((init::Hook::AfterWake, slow));
    (trial, processes, guests, working)
}

async fn wake(trial: &Trial) {
    want(
        &trial.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
}

#[tokio::test]
async fn a_begin_task_replaced_while_a_wake_is_told_tells_it_once_and_before_the_machine_runs() {
    let (trial, processes, guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(1500), &[Hook::AfterWake]).await;
    let before = processes.said().len();
    wake(&trial).await;
    processes.until_said("asked HOOK_AFTER_WAKE").await;

    let parts = trial.directory.path().join("services");
    guests.put("later", service_part(&parts, "later"));
    begin(&trial.local, "m", &["echo", "later"]);
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(
        processes
            .said()
            .iter()
            .any(|said| said == "answered HOOK_AFTER_WAKE"),
        "the machine shows running before its services heard of the wake: {:?}",
        processes.said()
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    let wakes: Vec<String> = processes.said()[before..]
        .iter()
        .filter(|said| said.ends_with("HOOK_AFTER_WAKE"))
        .cloned()
        .collect();
    assert_eq!(wakes, ["asked HOOK_AFTER_WAKE", "answered HOOK_AFTER_WAKE"]);
    trial.end(working).await;
}

#[tokio::test]
async fn a_machine_whose_services_asked_for_no_wake_runs_without_waiting_for_one() {
    let (trial, processes, _guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(3000), &[Hook::BeforeCapture]).await;
    let since = Instant::now();
    wake(&trial).await;
    want(&trial.local, phase_of("m", Phase::Running)).await;
    assert!(
        since.elapsed() < Duration::from_millis(2500),
        "it waited {:?} for a moment none of its services asked for",
        since.elapsed()
    );
    assert!(
        !processes
            .said()
            .iter()
            .any(|said| said == "answered HOOK_AFTER_WAKE"),
        "{:?}",
        processes.said()
    );
    trial.end(working).await;
}

#[tokio::test]
async fn a_capture_asked_while_a_wake_is_told_waits_for_it() {
    let (trial, processes, _guests, working) =
        hibernated_with_a_slow_wake(Duration::from_millis(1000), &[Hook::AfterWake]).await;
    let before = processes.said().len();
    wake(&trial).await;
    processes.until_said("asked HOOK_AFTER_WAKE").await;

    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    assert_eq!(
        processes.said()[before..],
        [
            "asked HOOK_AFTER_WAKE",
            "answered HOOK_AFTER_WAKE",
            "asked HOOK_BEFORE_CAPTURE",
            "answered HOOK_BEFORE_CAPTURE",
        ]
    );
    trial.end(working).await;
}

#[tokio::test]
async fn a_running_machine_whose_init_is_another_version_gains_this_workers_library_and_uses_it() {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            None,
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;

    let seen = |processes: &ServicesProcesses| {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                let seen = vmm.0.lock().unwrap();
                seen.holding
                    .is_some()
                    .then(|| (seen.gained.clone(), seen.replaced.clone(), seen.asked_which))
            })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while seen(&processes).is_none_or(|(_, replaced, asked)| replaced.is_empty() || asked < 2) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the root is told to use this worker's library");
    let (gained, replaced, asked) = seen(&processes).unwrap();
    assert_eq!(gained, ["init/init-new"]);
    assert_eq!(replaced, ["init-new"]);
    assert_eq!(
        asked, 2,
        "once before the replace, once of the next library"
    );

    begin(&trial.local, "m", &["nothing-new"]);
    told_times(&processes.begun, "m", 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_, replaced, asked) = seen(&processes).unwrap();
    assert_eq!((replaced.len(), asked), (1, 2));
    trial.end(working).await;
}

/// Issue 2454: a machine carried on from a point whose init is another
/// version has its library replaced before it is told to begin, so that its
/// nets' new addresses are set by this worker's library; a machine booted is
/// begun first and its library checked after, as before.
#[tokio::test]
async fn a_machine_carried_on_has_its_library_replaced_before_it_is_begun() {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            Some(Arc::new(FakeMaker)),
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    want(
        &trial.local,
        Want::CarryOn {
            point: "p".into(),
            machine: "n".into(),
        },
    )
    .await;
    begin(&trial.local, "n", &[]);
    want(&trial.local, phase_of("n", Phase::Running)).await;
    let begun_under = |machine: &str| {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                let seen = vmm.0.lock().unwrap();
                seen.holding
                    .as_ref()
                    .filter(|(id, _)| id == machine)
                    .map(|_| seen.begun_under.clone())
            })
            .unwrap_or_default()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while begun_under("n").is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the carried machine is begun");
    assert_eq!(
        begun_under("n").first().map(String::as_str),
        Some("init-new"),
        "the carried machine is begun by this worker's library"
    );
    assert_eq!(
        begun_under("m").first().map(String::as_str),
        Some("init-old"),
        "a booted machine is begun first, as before"
    );
    trial.end(working).await;
}

impl ServicesProcesses {
    /// What the vmm of `machine` was asked since its library was replaced,
    /// the asks of how its command ended left out.
    fn after_replace(&self, machine: &str) -> Option<Vec<String>> {
        self.running.lock().unwrap().values().find_map(|(_, vmm)| {
            let seen = vmm.0.lock().unwrap();
            seen.holding
                .as_ref()
                .filter(|(id, _)| id == machine)
                .and(seen.after_replace.as_ref())
                .map(|after| {
                    after
                        .iter()
                        .filter(|said| !said.ends_with("Ended"))
                        .cloned()
                        .collect()
                })
        })
    }

    fn socket_of(&self, machine: &str) -> Option<PathBuf> {
        self.running
            .lock()
            .unwrap()
            .iter()
            .find(|(_, (_, vmm))| {
                vmm.0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .is_some_and(|(id, _)| id == machine)
            })
            .map(|(socket, _)| socket.clone())
    }
}

/// What init answers `method` asked through the vmm at `socket`.
async fn asked_through(socket: &Path, method: &str) -> Result<Vec<u8>, Status> {
    let mut orders = crate::vmm::orders(socket);
    let said = tokio_stream::iter([vmm::CallRequest {
        method: method.to_owned(),
        said: Some(vmm::Characters { bytes: Vec::new() }),
    }]);
    let mut answers = orders.call(said).await?.into_inner();
    let mut bytes = Vec::new();
    while let Some(answer) = answers.message().await? {
        bytes.extend(answer.bytes);
    }
    Ok(bytes)
}

/// A machine carried on from another's point whose init is another version:
/// the first call after its library's replacement is cut, as the old
/// library's connection is. Nothing is told before the next library has
/// answered, the after-start hook is heard once, the machine is said to run
/// only then, and a call made at once is answered.
#[tokio::test]
async fn a_machine_carried_on_is_told_nothing_until_its_next_library_answered() {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses {
        cuts: true,
        ..ServicesProcesses::default()
    });
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            Some(Arc::new(FakeMaker)),
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    want(
        &trial.local,
        Want::CarryOn {
            point: "p".into(),
            machine: "n".into(),
        },
    )
    .await;
    begin(&trial.local, "n", &[]);
    want(&trial.local, phase_of("n", Phase::Running)).await;
    let when_running = processes.after_replace("n").unwrap_or_default();
    let socket = processes.socket_of("n").expect("n has a vmm");
    let at_once = asked_through(&socket, "/virtax.init.Root/Which").await;

    assert!(
        when_running.iter().any(|said| said == "Which init-new"),
        "n is said to run only once its next library answered: {when_running:?}"
    );
    assert_eq!(
        processes.until_heard("n", 1).await,
        [init::Hook::AfterStartFromPoint]
    );
    let after = processes.after_replace("n").unwrap_or_default();
    let answered = after
        .iter()
        .position(|said| said == "Which init-new")
        .expect("the next library is asked which it is");
    assert!(
        after[..answered]
            .iter()
            .all(|said| said.ends_with("Which") || said.ends_with("Which init-old")),
        "nothing but which is asked before the next library answered: {after:?}"
    );
    assert!(
        !after
            .iter()
            .any(|said| said == "cut Told" || said == "cut Begin"),
        "{after:?}"
    );
    assert!(at_once.is_ok(), "a call at once is answered: {at_once:?}");
    trial.end(working).await;
}

/// A stand-in vmm of its own, holding machine m running, whose next call is
/// cut when `cut`, as the first after a replace is.
async fn a_vmm_alone(cut: bool) -> (tempfile::TempDir, PathBuf, ServicesProcesses) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("vmm.sock");
    let processes = ServicesProcesses {
        cuts: cut,
        ..ServicesProcesses::default()
    };
    processes.spawn(&socket).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the vmm listens");
    {
        let running = processes.running.lock().unwrap();
        let mut seen = running[&socket].1.0.lock().unwrap();
        seen.holding = Some(("m".to_owned(), machine::Phase::Running.into()));
        seen.after_replace = Some(Vec::new());
    }
    (directory, socket, processes)
}

/// The guest services are told again of a moment whose call was cut before
/// it reached init, and hear it once.
#[tokio::test]
async fn a_moment_whose_call_was_cut_is_told_again_and_heard_once() {
    let (_directory, socket, processes) = a_vmm_alone(true).await;
    let mut orders = crate::vmm::orders(&socket);
    crate::services::hooks::tell(
        &MachineId::from("m"),
        &mut orders,
        init::Hook::AfterStartFromPoint,
    )
    .await;
    assert_eq!(
        processes.after_replace("m").unwrap_or_default(),
        ["cut Told", "Told"]
    );
    assert_eq!(processes.heard("m"), [init::Hook::AfterStartFromPoint]);
}

/// A call cut as the first after a replace is answered when made again a
/// second later.
#[tokio::test]
async fn a_call_cut_as_the_first_after_a_replace_is_answered_a_second_later() {
    let (_directory, socket, _processes) = a_vmm_alone(true).await;
    let first = asked_through(&socket, "/virtax.init.Root/Which").await;
    assert_eq!(
        first.as_ref().map_err(Status::code).err(),
        Some(tonic::Code::Cancelled),
        "{first:?}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let again = asked_through(&socket, "/virtax.init.Root/Which").await;
    assert!(again.is_ok(), "{again:?}");
}

/// A call into a machine waits while its library is checked, and goes on
/// once the check is over; into a machine its vmm holds paused, it waits for
/// no check, so that the vmm refuses it as soon as before.
#[tokio::test]
async fn a_call_waits_for_its_machines_library_check_only_while_the_machine_runs() {
    use crate::services::library::{Checking, passed};
    let (_directory, socket, processes) = a_vmm_alone(false).await;
    let held = |phase: machine::Phase| {
        let running = processes.running.lock().unwrap();
        let (_, vmm) = &running[&socket];
        vmm.0.lock().unwrap().holding = Some(("m".to_owned(), phase.into()));
    };
    held(machine::Phase::Running);

    tokio::time::timeout(Duration::from_millis(100), passed(&socket))
        .await
        .expect("nothing checked: a call goes on at once");

    let checking = Checking::begin(&socket);
    let waiting = tokio::spawn({
        let socket = socket.clone();
        async move { passed(&socket).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiting.is_finished(),
        "a call waits while the check goes on"
    );
    drop(checking);
    tokio::time::timeout(Duration::from_millis(500), waiting)
        .await
        .expect("a call goes on once the check is over")
        .unwrap();

    held(machine::Phase::Paused);
    let _checking = Checking::begin(&socket);
    tokio::time::timeout(Duration::from_millis(300), passed(&socket))
        .await
        .expect("a call into a paused machine waits for no check");
}

/// The worker's reach, as its program serves it, on a socket of its own.
async fn reach_of(
    trial: &Trial,
) -> crate::proto::reach_client::ReachClient<
    tonic::service::interceptor::InterceptedService<
        tonic::transport::Channel,
        virtax_cluster::proof::Carry,
    >,
> {
    let proof = virtax_cluster::proof::NodeProof::new(None).unwrap();
    let at = trial.directory.path().join("reach.sock");
    let served = tonic::transport::Server::builder().add_service(crate::reach::reach(
        trial.sockets.clone(),
        crate::work::Landing::default(),
        crate::work::runs::Runs::default(),
        proof.check(),
    ));
    let (serving, stop) = (at.clone(), trial.stop.clone());
    tokio::spawn(async move { virtax_program::serve_unix(served, &serving, stop).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !at.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the reach listens");
    crate::proto::reach_client::ReachClient::with_interceptor(
        virtax_program::unix_channel(&at),
        proof.carry(),
    )
}

/// What a call into `machine` through `reach` came to.
async fn called_through(
    reach: &mut crate::proto::reach_client::ReachClient<
        tonic::service::interceptor::InterceptedService<
            tonic::transport::Channel,
            virtax_cluster::proof::Carry,
        >,
    >,
    machine: &str,
    method: &str,
) -> Result<(), Status> {
    use crate::proto::{CallRequest, CallStart, call_request};
    let said = tokio_stream::iter([CallRequest {
        request: Some(call_request::Request::Start(CallStart {
            machine: machine.to_owned(),
            method: method.to_owned(),
        })),
    }]);
    let mut answers = reach.call(said).await?.into_inner();
    while answers.message().await?.is_some() {}
    Ok(())
}

/// A call into a machine held still for a capture while its library is
/// checked is refused as fast as before: the hold is the vmm's pause, which
/// the gate sees and lets the call through to the vmm's own refusal.
#[tokio::test]
async fn a_call_into_a_machine_held_still_for_a_capture_while_its_library_is_checked_is_refused_at_once()
 {
    let trial = Trial::new(vec![Stretch {
        on: "pool".into(),
        from: 0,
        to: 1 << 30,
    }]);
    let processes = Arc::new(ServicesProcesses::default());
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            Some(Arc::new(FakeMaker)),
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    let mut reach = reach_of(&trial).await;
    want(&trial.local, phase_of("m", Phase::Running)).await;
    for phase in [Phase::Hibernated, Phase::Running] {
        if phase == Phase::Running {
            *processes.slow.lock().unwrap() = Slow {
                which: Some(Duration::from_secs(4)),
                save: Some(Duration::from_secs(2)),
                refuses_paused: true,
            };
        }
        want(
            &trial.local,
            Want::Want {
                machine: "m".into(),
                phase,
            },
        )
        .await;
        want(&trial.local, phase_of("m", phase)).await;
    }
    let socket = processes.socket_of("m").expect("m has a vmm");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !crate::services::library::checking(&socket) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the woken machine's library is checked");

    want(
        &trial.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    let paused = || {
        processes.running.lock().unwrap()[&socket]
            .1
            .0
            .lock()
            .unwrap()
            .holding
            .as_ref()
            .is_some_and(|(_, phase)| *phase == i32::from(machine::Phase::Paused))
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !paused() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the capture holds the machine still");
    assert!(
        crate::services::library::checking(&socket),
        "the check is still in flight during the hold"
    );

    let since = Instant::now();
    let called = called_through(&mut reach, "m", "/virtax.init.Root/Which").await;
    let took = since.elapsed();
    assert!(paused(), "the call was made during the hold");
    assert_eq!(
        called.as_ref().map_err(Status::code).err(),
        Some(tonic::Code::FailedPrecondition),
        "{called:?}"
    );
    assert!(
        took < Duration::from_millis(500),
        "a call into a machine held still waited {took:?}"
    );
    want(&trial.local, until(Awaited::Ready { point: "p".into() })).await;
    trial.end(working).await;
}

/// A machine whose init is the build before's (its proto as release/before has
/// it) is begun by this worker, asked which library it uses, given this
/// worker's and told to use it, all in that older proto.
#[tokio::test]
async fn a_machine_whose_init_is_the_build_befores_is_begun_and_replaced_up_to_this_workers_library()
 {
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses {
        before: true,
        ..ServicesProcesses::default()
    });
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            None,
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    told_times(&processes.begun, "m", 1).await;
    let seen = |processes: &ServicesProcesses| {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .find_map(|(_, vmm)| {
                let seen = vmm.0.lock().unwrap();
                seen.holding
                    .is_some()
                    .then(|| (seen.replaced.clone(), seen.asked_which))
            })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while seen(&processes).is_none_or(|(replaced, asked)| replaced.is_empty() || asked < 2) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the init of the build before is told to use this worker's library");
    assert_eq!(seen(&processes).unwrap(), (vec!["init-new".to_owned()], 2));
    trial.end(working).await;
}

/// A machine whose init is the build before's, which does not know how its
/// command ended, is asked again once its library is this worker's: its
/// first replacement fails, so its init has begun with the library before,
/// is asked and refuses; once a change of what it runs has the library
/// replaced, it is asked again, and the end after which it goes off is
/// reported.
#[tokio::test]
async fn a_machine_whose_init_learns_the_question_by_a_new_library_is_asked_how_its_command_ended()
{
    let trial = Trial::new(Vec::new());
    let processes = Arc::new(ServicesProcesses {
        before: true,
        ends: vec![init::End {
            number: 1,
            how: Some(init::end::How::Code(7)),
            goes_off: true,
        }],
        replace_fails_once: true,
        ..ServicesProcesses::default()
    });
    want(
        &trial.local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    trial.create("m", "m.root", Some("/assets".into())).await;
    begin(&trial.local, "m", &[]);
    let library = crate::services::library::Library::in_assets(Path::new("/assets"), "init-new");
    let worker = trial
        .worker(
            &processes,
            FakeMemory::default(),
            None,
            crate::services::Guests::default(),
        )
        .with_library(Some(library));
    let working = tokio::spawn(worker.work(trial.stop.clone()));
    want(&trial.local, phase_of("m", Phase::Running)).await;
    let refused = || {
        processes
            .running
            .lock()
            .unwrap()
            .values()
            .any(|(_, vmm)| vmm.0.lock().unwrap().refused_ended)
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        while !refused() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the init of the build before is asked how the command ended, and refuses");
    assert_eq!(
        trial.local.state().machines[&MachineId::from("m")].ended,
        None
    );
    begin(&trial.local, "m", &["again"]);
    let ended = tokio::time::timeout(Duration::from_secs(20), async {
        while trial.local.state().machines[&MachineId::from("m")]
            .ended
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "the end is reported once the library is replaced: {:?}",
        trial.local.state().machines[&MachineId::from("m")].ended
    );
    assert_eq!(
        trial.local.state().machines[&MachineId::from("m")].ended,
        Some(crate::state::Ended::Code(7))
    );
    trial.end(working).await;
}

/// tests/init-before is init's proto as release/before has it. Where git and
/// that commit are at hand (a checkout), a copy that differs fails with the
/// command that refreshes it; elsewhere (a source tarball) this says it is
/// skipped.
#[test]
fn init_before_is_the_proto_of_release_before() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = manifest.join("../..");
    let copy = manifest.join("tests/init-before");
    let Ok(commit) = std::fs::read_to_string(root.join("release/before")) else {
        println!("init-before: no release/before here; skipped");
        return;
    };
    let commit = commit.trim();
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(args)
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| out.stdout)
    };
    let Some(listed) = git(&["ls-tree", "-r", "--name-only", commit, "guest/init/proto"]) else {
        println!("init-before: git or {commit} is not at hand; skipped");
        return;
    };
    let refresh = "worker/bin/tests/init-before/refresh";
    let mut wanted: Vec<String> = String::from_utf8_lossy(&listed)
        .lines()
        .filter(|file| file.ends_with(".proto"))
        .map(|file| file.trim_start_matches("guest/init/proto/").to_owned())
        .collect();
    wanted.sort();
    let mut have = Vec::new();
    let mut stack = vec![copy.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("the copy is readable") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "proto") {
                have.push(
                    path.strip_prefix(&copy)
                        .expect("under the copy")
                        .display()
                        .to_string(),
                );
            }
        }
    }
    have.sort();
    assert_eq!(
        have, wanted,
        "tests/init-before does not hold the protos of {commit}: run {refresh}"
    );
    for file in &wanted {
        let theirs = git(&["show", &format!("{commit}:guest/init/proto/{file}")])
            .expect("a file git listed is shown");
        let ours = std::fs::read(copy.join(file)).expect("the copy's file is readable");
        assert!(
            ours == theirs,
            "tests/init-before/{file} is not as {commit} has it: run {refresh}"
        );
    }
}

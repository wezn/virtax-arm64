use super::*;
use crate::cluster::{Placement, Unswitched};
use crate::state::{AnyLayer, Change, Placed, Refused, Switch};

/// The cluster as worker-1 sees it, with worker-0 reached at a socket of its
/// own.
struct Sourced {
    local: Arc<Local>,
    source: PathBuf,
}

impl Cluster for Sourced {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<State> {
        self.local.state()
    }

    fn held(&self) -> Option<String> {
        self.local.held()
    }

    fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn decide_placing(
        &self,
        change: Change,
        machine: &MachineId,
    ) -> (Result<(), String>, Option<Placement>) {
        self.local.decide_placing(change, machine).await
    }

    async fn switch(&self, switch: Switch, by: std::time::Instant) -> Result<u64, Unswitched> {
        self.local.switch(switch, by).await
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<Placed, Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }

    async fn room(&self) -> Result<(), String> {
        self.local.room().await
    }

    async fn give_back(&self, piece: Stretch) -> Result<(), String> {
        self.local.give_back(piece).await
    }

    fn peer(&self, _worker: &NodeName) -> Option<crate::peers::Client> {
        Some(
            crate::proto::workers_client::WorkersClient::with_interceptor(
                virtax_program::telemetry::grpc::traced_channel(
                    virtax_program::unix_channel(self.source.clone()),
                    crate::proto::METHODS,
                    virtax_program::telemetry::grpc::always_traced,
                ),
                virtax_cluster::proof::NodeProof::default().carry(),
            ),
        )
    }
}

/// A worker of the build before: it serves none of what came after it.
struct Before;

/// A worker that says the assets are far larger than any image is.
struct Boasting;

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for Boasting {
    async fn assets(
        &self,
        _: tonic::Request<crate::proto::AssetsRequest>,
    ) -> Result<tonic::Response<tonic::codegen::BoxStream<crate::proto::AssetsChunk>>, Status> {
        let chunk = crate::proto::AssetsChunk {
            size: 1 << 40,
            at: 0,
            data: bytes::Bytes::from_static(b"virtax-a"),
        };
        Ok(tonic::Response::new(Box::pin(tokio_stream::iter([Ok(
            chunk,
        )]))))
    }
}

/// A worker that sends the first mebibyte of the assets' file, then nothing
/// for `stall`, then the rest.
struct Stalling {
    file: PathBuf,
    stall: Duration,
}

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for Stalling {
    async fn assets(
        &self,
        _: tonic::Request<crate::proto::AssetsRequest>,
    ) -> Result<tonic::Response<tonic::codegen::BoxStream<crate::proto::AssetsChunk>>, Status> {
        let bytes = std::fs::read(&self.file).unwrap();
        let (send, chunks) = mpsc::channel(4);
        let stall = self.stall;
        tokio::spawn(async move {
            let size = bytes.len() as u64;
            for (index, piece) in bytes.chunks(1 << 20).enumerate() {
                if index == 1 {
                    tokio::time::sleep(stall).await;
                }
                let chunk = crate::proto::AssetsChunk {
                    size,
                    at: (index << 20) as u64,
                    data: bytes::Bytes::copy_from_slice(piece),
                };
                if send.send(Ok(chunk)).await.is_err() {
                    return;
                }
            }
        });
        Ok(tonic::Response::new(Box::pin(ReceiverStream::new(chunks))))
    }
}

#[tonic::async_trait]
impl crate::proto::workers_server::Workers for Before {}

/// What the machine's assets became where it runs: its build's files with a
/// newer library of init added, or with a guest service's files added.
#[derive(Clone, Copy)]
enum Gain {
    Library,
    Service,
}

/// A machine's assets after a gain, as the vmm where it runs keeps them.
struct Gained {
    name: String,
    file: PathBuf,
    _directory: tempfile::TempDir,
}

fn gained(gain: Gain) -> Gained {
    let directory = tempfile::tempdir().unwrap();
    let files = directory.path().join("files");
    std::fs::create_dir_all(files.join("init")).unwrap();
    std::fs::write(files.join("init/root"), b"the root of init").unwrap();
    std::fs::write(
        files.join("init").join("1".repeat(64)),
        b"the library of the build the machine started under",
    )
    .unwrap();
    let cache = directory.path().join("cache");
    let mut shown = virtax_vmm::assets::Assets {
        from: vec![files.clone()],
    }
    .shown(&cache)
    .unwrap();
    let (before, _) = shown.seen(&cache).unwrap();
    match gain {
        Gain::Library => {
            let library = directory.path().join("library");
            std::fs::write(&library, vec![0x5a; 3 << 20]).unwrap();
            shown
                .gain(
                    &library,
                    &format!("init/{}", "2".repeat(64)).parse().unwrap(),
                )
                .unwrap();
        }
        Gain::Service => {
            let part = directory.path().join("part");
            std::fs::create_dir_all(part.join("bin")).unwrap();
            std::fs::write(part.join("bin/fake"), b"a guest service").unwrap();
            shown
                .gain(&part, &"services/fake".parse().unwrap())
                .unwrap();
        }
    }
    let (name, file) = shown.seen(&cache).unwrap();
    assert_ne!(name, before, "a gain makes other assets");
    Gained {
        name: name.to_string(),
        file,
        _directory: directory,
    }
}

/// How worker-0, which the machine moves from, answers for its assets.
enum Source {
    /// It shows the assets from this file.
    Shows(PathBuf),
    /// It says it answers for assets, and has none of that name.
    ShowsNothing,
    /// A worker of the build before.
    Before,
    /// It sends part of the assets from this file, then stalls for a while.
    Stalls(PathBuf, Duration),
    /// It says the assets are a terabyte.
    Boasts,
}

/// worker-1, to which a machine that sees `seen` moves, with a vmm cache of
/// its own that never saw them.
struct Arriving {
    _directory: tempfile::TempDir,
    cache: PathBuf,
    processes: Arc<FakeProcesses>,
    client: crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    shared: Arc<crate::work::Shared<Sourced, FakeProcesses>>,
    _shows: Option<crate::peers::Shows>,
    _asked: Option<mpsc::Receiver<crate::peers::Asking>>,
}

fn built(seen: &str) -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        assets: Some(seen.to_owned()),
        ..Default::default()
    }
}

/// Longer than any fetch of the tests' assets takes, however loaded the
/// machine: for the tests about what follows a fetch, not about its bound.
const AT_LEISURE: Duration = Duration::from_secs(600);

/// The longest a test waits for what follows a whole fetch of its assets:
/// copying and checking 66 MiB in a test build takes about 2 s on an idle
/// machine and over 5 s under the suite's own load.
const WHOLE_FETCH: Duration = Duration::from_secs(60);

async fn arriving(seen: &str, source: Source) -> Arriving {
    arriving_within(seen, source, AT_LEISURE).await
}

/// `arriving`, whose worker gives the machine's assets `within` to come.
async fn arriving_within(seen: &str, source: Source, within: Duration) -> Arriving {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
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
                volume: "m.root".into(),
            }],
            begin: None,
        },
    )
    .await;
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    let stop = CancellationToken::new();
    let storage = FakeStorage {
        cluster: local.clone(),
        kept: Arc::default(),
        here: Arc::default(),
        lives: Arc::default(),
    };
    let link_at = directory.path().join("link.sock");
    tokio::spawn({
        let (at, stop) = (link_at.clone(), stop.clone());
        async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        }
    });
    let source_at = directory.path().join("worker-0.sock");
    let (shows, says, source_asked) = match source {
        Source::Shows(file) => {
            let (peers, asked) = crate::peers::peers();
            let shows = peers.showing().show(seen, file);
            serve_source(&source_at, peers, &stop);
            (Some(shows), true, Some(asked))
        }
        Source::ShowsNothing => {
            let (peers, asked) = crate::peers::peers();
            serve_source(&source_at, peers, &stop);
            (None, true, Some(asked))
        }
        Source::Before => {
            serve_source(&source_at, Before, &stop);
            (None, false, None)
        }
        Source::Stalls(file, stall) => {
            serve_source(&source_at, Stalling { file, stall }, &stop);
            (None, true, None)
        }
        Source::Boasts => {
            serve_source(&source_at, Boasting, &stop);
            (None, true, None)
        }
    };
    let cache = directory.path().join("vmm-assets");
    let processes = Arc::new(FakeProcesses::default());
    *processes.assets.cache.lock().unwrap() = Some(cache.clone());
    let memory = FakeMemory::default();
    memory
        .0
        .lock()
        .unwrap()
        .layers
        .insert(MemoryLayerName::from("m.base"));
    let (peers, asked) = crate::peers::peers();
    let workers_at = directory.path().join("workers.sock");
    tokio::spawn({
        let (at, stop) = (workers_at.clone(), stop.clone());
        async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                &at,
                stop,
            )
            .await
        }
    });
    let worker = Worker::new(Parts {
        cluster: Arc::new(Sourced {
            local: local.clone(),
            source: source_at,
        }),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked)
    .with_fetching_assets(within);
    let shared = worker.shared();
    let working = tokio::spawn(worker.work(stop.clone()));
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.regions = vec![Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec!["m.base".into(), "m.own".into()],
                }];
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while std::os::unix::net::UnixStream::connect(&workers_at).is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the workers' socket listens");
    let mut client =
        crate::proto::workers_client::WorkersClient::new(virtax_program::unix_channel(workers_at));
    client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: says,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: Some(built(seen)),
        })
        .await
        .expect("a machine moving here is expected");
    Arriving {
        _directory: directory,
        cache,
        processes,
        client,
        stop,
        working,
        shared,
        _shows: shows,
        _asked: source_asked,
    }
}

fn serve_source<S: crate::proto::workers_server::Workers>(
    at: &Path,
    source: S,
    stop: &CancellationToken,
) {
    let (at, stop) = (at.to_path_buf(), stop.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder()
                .add_service(crate::proto::workers_server::WorkersServer::new(source)),
            &at,
            stop,
        )
        .await
    });
}

impl Arriving {
    /// Round 0 of the machine's pages, then what this worker made of the vmm
    /// kept for it, once that is settled, and what the next round's answer
    /// tells the worker it moves from.
    async fn prepared(&mut self) -> (Prepared, bool) {
        let chunk = |byte: u8| crate::proto::PageChunk {
            machine: "m".into(),
            round: 0,
            at: 0,
            data: vec![byte; 4096].into(),
            ..Default::default()
        };
        self.client
            .pages(tokio_stream::iter(vec![chunk(0xab)]))
            .await
            .expect("the pages are held");
        let prepared = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let told = self
                    .shared
                    .receiving
                    .lock()
                    .await
                    .get(&MachineId::from("m"))
                    .and_then(|receiving| receiving.prepared.borrow().said.clone());
                match told {
                    Some(Prepared::Not(why)) if why.contains("being brought") => {}
                    Some(prepared) => return prepared,
                    None => {}
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("what became of the vmm kept for the machine is settled");
        let told = self
            .client
            .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
                round: 1,
                ..chunk(0xcd)
            }]))
            .await
            .expect("the pages are held")
            .into_inner()
            .prepared;
        (prepared, told)
    }

    /// Round 0 of the machine's pages, and what this worker first says of
    /// the vmm kept for it.
    async fn first_said(&mut self) -> Prepared {
        self.client
            .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
                machine: "m".into(),
                round: 0,
                at: 0,
                data: vec![0xab; 4096].into(),
                ..Default::default()
            }]))
            .await
            .expect("the pages are held");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let told = self
                    .shared
                    .receiving
                    .lock()
                    .await
                    .get(&MachineId::from("m"))
                    .and_then(|receiving| receiving.prepared.borrow().said.clone());
                if let Some(prepared) = told {
                    return prepared;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("this worker says at once what became of the vmm kept for the machine")
    }

    /// The machine's last, as the worker it moves from sends it while it
    /// holds the machine still, and how long this worker then takes to
    /// decide what its carry-on does with the vmm kept for it.
    async fn last_decided(&mut self) -> (Prepared, Duration) {
        self.client
            .last(tokio_stream::iter(vec![
                crate::proto::LastChunk {
                    machine: "m".into(),
                    state: vec![9, 9],
                    ..Default::default()
                },
                crate::proto::LastChunk {
                    machine: "m".into(),
                    at: 4096,
                    data: vec![0xcd; 4096].into(),
                    ..Default::default()
                },
            ]))
            .await
            .expect("the last is taken");
        let started = Instant::now();
        let (_, _, prepared, _, _) = self
            .shared
            .last_here(&MachineId::from("m"))
            .await
            .expect("its last is here");
        (prepared, started.elapsed())
    }

    fn kept(&self, seen: &str) -> PathBuf {
        self.cache.join("seen").join(format!("{seen}.assets"))
    }

    fn built_ahead(&self) -> bool {
        self.processes
            .running
            .lock()
            .unwrap()
            .values()
            .any(|(_, vmm)| vmm.0.lock().unwrap().prepared.is_some())
    }

    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
    }
}

async fn moves_straight_after(gain: Gain) {
    let gained = gained(gain);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    assert!(
        !arriving.kept(&gained.name).exists(),
        "this worker never saw the machine's assets"
    );
    let (prepared, told) = arriving.prepared().await;
    assert_eq!(prepared, Prepared::Ready);
    assert!(
        told,
        "the worker it moves from is told the vmm is built ahead"
    );
    assert!(arriving.built_ahead());
    let kept = arriving.kept(&gained.name);
    assert_eq!(
        std::fs::read(&kept).unwrap(),
        std::fs::read(&gained.file).unwrap(),
        "the assets are kept under their name, byte for byte as the vmm where it runs has them"
    );
    let holes = |path: &Path| {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).unwrap();
        (metadata.blocks() * 512, metadata.len())
    };
    let (stored, size) = holes(&kept);
    assert!(
        stored < size,
        "the copy keeps the file's holes: {stored} bytes stored of {size}"
    );
    arriving.end().await;
}

/// A machine that was given a newer library of init where it runs moves to
/// a worker that never saw its assets as shortly as any other: that worker
/// asks the worker it moves from for them while it gets ready, keeps them
/// under their name, and builds its vmm ahead over them.
#[tokio::test]
async fn a_machine_that_gained_a_library_moves_by_a_switch_to_a_worker_that_never_saw_its_assets() {
    moves_straight_after(Gain::Library).await;
}

/// The same for a machine that was given a guest service where it runs.
#[tokio::test]
async fn a_machine_that_gained_a_guest_service_moves_by_a_switch_to_a_worker_that_never_saw_its_assets()
 {
    moves_straight_after(Gain::Service).await;
}

async fn goes_the_longer_way(gained: &Gained, source: Source) -> Arriving {
    let mut arriving = arriving(&gained.name, source).await;
    let (prepared, told) = arriving.prepared().await;
    assert!(
        matches!(prepared, Prepared::Not(_)),
        "no vmm is built ahead, and the one kept is left untouched: {prepared:?}"
    );
    assert!(
        !told,
        "the worker it moves from is not told the vmm is built ahead, so it switches through a point"
    );
    assert!(!arriving.built_ahead());
    assert!(
        !arriving.kept(&gained.name).exists(),
        "nothing is kept under the assets' name"
    );
    arriving
}

/// A copy of the assets that came out otherwise than its name says is never
/// taken: nothing is kept under that name, no vmm is built ahead, and the
/// machine moves the longer way, through a point.
#[tokio::test]
async fn a_damaged_copy_of_the_assets_is_refused_and_the_move_goes_through_a_point() {
    let gained = gained(Gain::Library);
    let damaged = gained._directory.path().join("damaged.assets");
    let mut bytes = std::fs::read(&gained.file).unwrap();
    let at = bytes.len() / 2;
    bytes[at] ^= 0xff;
    std::fs::write(&damaged, bytes).unwrap();
    let arriving = goes_the_longer_way(&gained, Source::Shows(damaged)).await;
    let leftovers: Vec<_> = std::fs::read_dir(arriving.cache.join("seen"))
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name())
                .collect()
        })
        .unwrap_or_default();
    assert!(
        leftovers.is_empty(),
        "nothing of the copy is left: {leftovers:?}"
    );
    arriving.end().await;
}

/// A worker the machine moves from that has no assets of that name refuses
/// to send them, and the machine moves through a point.
#[tokio::test]
async fn assets_the_worker_it_moves_from_does_not_have_send_the_move_through_a_point() {
    let gained = gained(Gain::Library);
    goes_the_longer_way(&gained, Source::ShowsNothing)
        .await
        .end()
        .await;
}

/// A worker of the build before does not say it answers for its machines'
/// assets: it is not asked, and the machine moves through a point, as
/// between two workers of the build before.
#[tokio::test]
async fn a_machine_moving_from_a_worker_of_the_build_before_is_not_asked_for_assets_and_goes_through_a_point()
 {
    let gained = gained(Gain::Library);
    goes_the_longer_way(&gained, Source::Before)
        .await
        .end()
        .await;
}

/// A worker the machine moves from that stalls in the middle of sending its
/// assets never holds the machine still for longer: this worker says at once
/// that the vmm is not built ahead, and the carry-on, which decides while the
/// machine is held still, does not wait for the assets.
#[tokio::test]
async fn assets_that_stall_on_the_way_hold_neither_the_switch_nor_the_carry_on_back() {
    let gained = gained(Gain::Library);
    let stall = Duration::from_secs(30);
    let mut arriving = arriving(&gained.name, Source::Stalls(gained.file.clone(), stall)).await;
    arriving
        .client
        .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
            machine: "m".into(),
            round: 0,
            at: 0,
            data: vec![0xab; 4096].into(),
            ..Default::default()
        }]))
        .await
        .expect("the pages are held");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (prepared, took) = arriving.last_decided().await;
    assert!(
        took < Duration::from_secs(1),
        "the carry-on is decided in {took:?}, without waiting for assets that stall for {stall:?}"
    );
    assert!(
        matches!(&prepared, Prepared::Not(why) if why.contains("being brought")),
        "{prepared:?}"
    );
    assert!(!arriving.built_ahead());
    arriving.end().await;
}

/// Assets whose sender stops in their middle and never goes on are given up
/// once the bound of a fetch has passed: no vmm is built ahead, nothing is
/// kept, and the machine moves the longer way, through a point.
#[tokio::test]
async fn assets_that_stop_coming_are_given_up_at_the_bound_of_a_fetch() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving_within(
        &gained.name,
        Source::Stalls(gained.file.clone(), AT_LEISURE),
        Duration::from_secs(1),
    )
    .await;
    let (prepared, told) = arriving.prepared().await;
    assert!(
        matches!(&prepared, Prepared::Not(why) if why.contains("they did not come within 1 s")),
        "{prepared:?}"
    );
    assert!(!told);
    assert!(!arriving.built_ahead());
    assert!(!arriving.kept(&gained.name).exists());
    arriving.end().await;
}

/// Assets that come after the carry-on was decided are kept, but the vmm the
/// carry-on uses as it was is not built ahead behind its back.
#[tokio::test]
async fn assets_that_come_after_the_carry_on_is_decided_do_not_build_its_vmm_ahead() {
    let gained = gained(Gain::Library);
    let stall = Duration::from_millis(1500);
    let mut arriving = arriving(&gained.name, Source::Stalls(gained.file.clone(), stall)).await;
    assert!(matches!(arriving.first_said().await, Prepared::Not(_)));
    let (prepared, _) = arriving.last_decided().await;
    assert!(matches!(prepared, Prepared::Not(_)), "{prepared:?}");
    let kept = arriving.kept(&gained.name);
    tokio::time::timeout(WHOLE_FETCH, async {
        while !kept.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the assets come once the stall is over, and are kept");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !arriving.built_ahead(),
        "the vmm kept for the machine is left as the carry-on found it"
    );
    arriving.end().await;
}

/// Assets said to be larger than any image is are not written: nothing is
/// kept, and the move goes through a point.
#[tokio::test]
async fn assets_said_to_be_larger_than_any_image_are_refused() {
    let gained = gained(Gain::Library);
    let arriving = goes_the_longer_way(&gained, Source::Boasts).await;
    let left: Vec<_> = std::fs::read_dir(arriving.cache.join("seen"))
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name())
                .collect()
        })
        .unwrap_or_default();
    assert!(left.is_empty(), "nothing is left: {left:?}");
    arriving.end().await;
}

/// What a fetch of assets left when the worker ended in its middle is
/// removed when the worker starts again; what this run fetches is not.
#[test]
fn what_a_fetch_left_when_the_worker_ended_is_removed_when_it_starts_again() {
    let cache = tempfile::tempdir().unwrap();
    let seen = cache.path().join("seen");
    std::fs::create_dir_all(&seen).unwrap();
    let earlier = seen.join(".fetched.1.0");
    let own = seen.join(format!(".fetched.{}.0", std::process::id()));
    let kept = seen.join(format!("{}.assets", "a".repeat(64)));
    for file in [&earlier, &own, &kept] {
        std::fs::write(file, b"assets").unwrap();
    }
    crate::work::sweep_fetching(cache.path());
    assert!(!earlier.exists());
    assert!(own.exists(), "a fetch of this run is its own");
    assert!(kept.exists(), "kept assets stay");
}

/// A vmm that never answers the build ahead that follows a fetch does not
/// hold the carry-on back: it is decided at once, as failed, so that the
/// vmm being built is ended and another takes the machine.
#[tokio::test]
async fn a_build_ahead_after_the_fetch_that_never_answers_holds_nothing_back() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    *arriving.processes.starts.gate.at.lock().unwrap() = Some(super::overtaken::Step::Prepare);
    arriving.first_said().await;
    tokio::time::timeout(
        WHOLE_FETCH,
        arriving.processes.starts.gate.reached.cancelled(),
    )
    .await
    .expect("the build ahead after the fetch reaches the vmm");
    let (prepared, took) = tokio::time::timeout(Duration::from_secs(5), arriving.last_decided())
        .await
        .expect("the carry-on is decided");
    assert!(
        took < Duration::from_secs(1),
        "decided in {took:?}, without waiting for the build"
    );
    assert!(
        matches!(&prepared, Prepared::Failed(why) if why.contains("being built ahead")),
        "{prepared:?}"
    );
    arriving.processes.starts.gate.released.cancel();
    arriving.end().await;
}

/// A first build ahead that the vmm answers only after the carry-on was
/// decided never leaves a vmm built ahead behind that decision: the carry-on
/// is decided within the bound of its wait for the first word, as failed,
/// and the vmm that was being built is ended, as a failed one is.
#[tokio::test]
async fn a_first_build_ahead_answered_after_the_decision_leaves_nothing_built_ahead() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    let kept = arriving.kept(&gained.name);
    std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
    std::fs::copy(&gained.file, &kept).unwrap();
    *arriving.processes.starts.gate.at.lock().unwrap() = Some(super::overtaken::Step::Prepare);
    arriving
        .client
        .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
            machine: "m".into(),
            round: 0,
            at: 0,
            data: vec![0xab; 4096].into(),
            ..Default::default()
        }]))
        .await
        .expect("the pages are held");
    tokio::time::timeout(
        WHOLE_FETCH,
        arriving.processes.starts.gate.reached.cancelled(),
    )
    .await
    .expect("the first build ahead reaches the vmm");
    let (prepared, took) = arriving.last_decided().await;
    assert!(
        took <= crate::work::FIRST_WORD + Duration::from_millis(500),
        "decided in {took:?}"
    );
    assert!(matches!(prepared, Prepared::Failed(_)), "{prepared:?}");
    arriving
        .shared
        .end_kept(&MachineId::from("m"))
        .await
        .expect("the vmm being built is ended");
    arriving.processes.starts.gate.released.cancel();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !arriving.built_ahead(),
        "no vmm is left built ahead behind the decision"
    );
    arriving.end().await;
}

/// A build ahead that takes longer than a carry-on would wait for, and ends
/// before the switch, is used: the machine is restored into the vmm built
/// ahead, as shortly as any other.
#[tokio::test]
async fn a_build_ahead_that_takes_seconds_and_ends_before_the_switch_is_used() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    let kept = arriving.kept(&gained.name);
    std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
    std::fs::copy(&gained.file, &kept).unwrap();
    *arriving.processes.starts.gate.at.lock().unwrap() = Some(super::overtaken::Step::Prepare);
    arriving
        .client
        .pages(tokio_stream::iter(vec![crate::proto::PageChunk {
            machine: "m".into(),
            round: 0,
            at: 0,
            data: vec![0xab; 4096].into(),
            ..Default::default()
        }]))
        .await
        .expect("the pages are held");
    tokio::time::timeout(
        Duration::from_secs(10),
        arriving.processes.starts.gate.reached.cancelled(),
    )
    .await
    .expect("the build ahead reaches the vmm");
    let building = crate::work::FIRST_WORD + Duration::from_secs(1);
    tokio::time::sleep(building).await;
    arriving.processes.starts.gate.released.cancel();
    let said = arriving.first_said().await;
    assert_eq!(
        said,
        Prepared::Ready,
        "a build that takes {building:?} is not cut short"
    );
    let (prepared, took) = arriving.last_decided().await;
    assert_eq!(prepared, Prepared::Ready);
    assert!(took < Duration::from_millis(500), "decided in {took:?}");
    assert!(arriving.built_ahead());
    arriving.end().await;
}

/// A vmm built ahead for a coming machine that does not end stays its
/// machine's: its socket is kept, what was made for the machine's pages is
/// not let go, and the stop fails, to be tried again. Once it ends, all of
/// it goes.
#[tokio::test]
async fn a_vmm_built_ahead_that_does_not_end_keeps_what_was_made_for_its_machine() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    let (prepared, _) = arriving.prepared().await;
    assert_eq!(prepared, Prepared::Ready);
    assert!(arriving.built_ahead());
    let id = MachineId::from("m");
    let kept = || {
        crate::work::lock(&arriving.shared.expecting)
            .get(&id)
            .and_then(|expected| expected.vmm.clone())
    };
    let socket = kept().expect("a vmm is kept for the coming machine");
    arriving.processes.ends_fail.store(true, Ordering::SeqCst);
    arriving
        .shared
        .stop_receiving(&id)
        .await
        .expect_err("its vmm does not end: the stop fails");
    assert_eq!(
        kept(),
        Some(socket.clone()),
        "the vmm is still the coming machine's"
    );
    assert!(
        arriving.shared.receiving.lock().await.contains_key(&id),
        "what was made for its pages is kept"
    );
    assert!(arriving.built_ahead(), "the vmm is there");
    arriving.processes.ends_fail.store(false, Ordering::SeqCst);
    arriving
        .shared
        .stop_receiving(&id)
        .await
        .expect("tried again, it ends");
    assert_eq!(kept(), None);
    assert!(!arriving.shared.receiving.lock().await.contains_key(&id));
    assert!(!arriving.built_ahead(), "no vmm is left built ahead");
    arriving.end().await;
}

/// A Forget whose vmm does not end keeps the machine expected, with its
/// vmm; a new attempt of the move is refused while that vmm does not end,
/// and once it ends the new attempt is expected, and stays so.
#[tokio::test]
async fn a_new_attempt_is_refused_while_the_earlier_s_vmm_does_not_end() {
    let gained = gained(Gain::Library);
    let mut arriving = arriving(&gained.name, Source::Shows(gained.file.clone())).await;
    let (prepared, _) = arriving.prepared().await;
    assert_eq!(prepared, Prepared::Ready);
    let id = MachineId::from("m");
    let expected = || {
        crate::work::lock(&arriving.shared.expecting)
            .get(&id)
            .map(|expected| (expected.attempt.clone(), expected.vmm.clone()))
    };
    let (first, old) = expected().expect("expected under its first attempt");
    let old = old.expect("with a vmm built ahead");
    arriving.processes.ends_fail.store(true, Ordering::SeqCst);
    let forgot = arriving
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: first.clone(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await;
    assert!(forgot.is_err(), "its vmm does not end: the forget fails");
    assert_eq!(
        expected(),
        Some((first.clone(), Some(old.clone()))),
        "the machine is still expected, with its vmm"
    );
    let refused = arriving
        .client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::from("second"),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await;
    assert!(
        refused.is_err(),
        "a new attempt over a vmm that does not end is refused"
    );
    assert_eq!(expected(), Some((first.clone(), Some(old.clone()))));
    arriving.processes.ends_fail.store(false, Ordering::SeqCst);
    arriving
        .client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::from("second"),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("once the earlier vmm ends, the new attempt is expected");
    let (attempt, new) = expected().expect("expected under the new attempt");
    assert_eq!(attempt, "second");
    let new = new.expect("with a vmm of its own");
    assert_ne!(new, old);
    // A pass or two later, whatever forget of the first attempt was still
    // to be asked again has been.
    tokio::time::sleep(crate::work::TICK + Duration::from_secs(1)).await;
    assert_eq!(
        expected(),
        Some((String::from("second"), Some(new.clone()))),
        "the forget asked again leaves the new attempt as it is"
    );
    assert!(
        arriving
            .processes
            .running
            .lock()
            .unwrap()
            .contains_key(&new),
        "and its vmm runs"
    );
    arriving.end().await;
}

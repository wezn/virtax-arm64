//! Two workers on one host, each with its real program and its real storage
//! server, sharing one file pool, under one real control node: the record
//! is the cluster's own, so grants, switches and their hand-overs,
//! bring-backs, give-backs, Locals and removals are applied as the cluster
//! applies them. Machines move between the two while their disks are
//! written, and what the record holds is checked against the pool after
//! every step.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use virtax_cluster::proto as cluster;
use virtax_cluster::{Cluster as Nodes, Common, Learner, Node, NodeAddress, NodeName, ports};
use virtax_machine::proto as model;

use super::hibernation::{
    Memories, PATIENCE, Running, Serving, change, learns, logs, serve_cluster, serve_storage,
};
use super::*;
use crate::real::{Fitted, Real};

mod guest;
mod record;
use guest::Guest;
use record::Journal;

/// The pool both storage servers share.
const POOL: u64 = 16 << 30;
/// A disk's size.
const DISK: u64 = 1 << 30;
/// How long a move a test asks may hold its machine still, when the test is
/// about the record and not about how long the machine is held still: what
/// a caller asks with `--held-still-at-most`, so that a loaded host's slow
/// agreement does not call the switch off.
const GENEROUS_HOLD: Duration = Duration::from_secs(30);
/// How much longer than the hold's bound a guest may be without its disk:
/// what the bench takes to give it back, on the worker it moved to or the
/// one it was held on, once the hold ends.
const GIVEN_BACK_WITHIN: Duration = Duration::from_secs(1);

/// The bound a test's moves are asked with.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// [`GENEROUS_HOLD`]: the test is about the record.
    Generous,
    /// The cluster's own, a second: the test is about it.
    Bound,
}

/// The writes of a leg between two moves: 80 MiB of log, past a
/// segment's end.
const LEG: u64 = 20_000;
/// The rules a test of a point's own hold runs at, one after the other on
/// its bench's place: the tenth, as a bench starts on this branch, then the
/// ninth, as a cluster not raised yet.
const AT_BOTH_RULES: [Option<cluster::Applies>; 2] =
    [None, Some(cluster::Applies { from: 5, to: 9 })];
/// How long each pass of a worker is held after it takes the state it
/// decides from: a busy worker's pass, inside which a switch may land.
const SLOW_PASS: Duration = Duration::from_millis(20);
/// How fast a guest writes between moves: 4 KiB blocks a second, 16 MiB/s.
const WRITES_PER_SECOND: u64 = 4000;
/// How fast it writes while it moves: 64 blocks a second, each of which
/// grows the disk's log by up to about 21 KiB, so about 1.3 MiB/s of log,
/// which the rule for a disk's tail (`DISK_TAIL`, 4 MiB) follows while the
/// worker it moves to answers within about three seconds, however loaded the
/// host. The limit itself is pinned by a test of its own.
const WRITES_PER_SECOND_MOVING: u64 = 64;
/// The most writes a guest that fell behind its rate hands over at once:
/// it does not make up what it did not write while it was held still.
const WRITES_AHEAD: u64 = 64;
/// How long the held pass of the worker a machine moves to is kept past its
/// switch's answer.
const HELD_PAST_THE_SWITCH: Duration = Duration::from_millis(10);

/// Where a side keeps what its program shares, once it has started.
type SharedSlot = Arc<Mutex<Option<Arc<crate::work::Shared<slowed::Slowed, FakeProcesses>>>>>;

/// One worker: its program, its storage server, its vmms.
struct Side {
    name: String,
    at: Ipv4Addr,
    directory: PathBuf,
    real: Arc<Real>,
    memories: Memories,
    processes: Arc<FakeProcesses>,
    storage: Option<Serving>,
    worker: Option<Running>,
    /// What its program shares between its tasks, once it has started: for
    /// a test that sets what a missed step would have left.
    shared: SharedSlot,
    /// Holds one pass of its program when a switch to it arms it.
    hold: Arc<slowed::Hold>,
    /// Every worker's hold, by name: what a switch from this worker arms.
    holds: Arc<slowed::Holds>,
}

/// The control node and two workers.
struct Bench {
    _directory: tempfile::TempDir,
    /// The pool file both storage servers share.
    pool: PathBuf,
    /// Every change the record applied.
    journal: Journal,
    common: Common,
    control: Arc<Nodes>,
    /// Where the control node keeps its state and is reached, and what
    /// serves it: it can be started again on another build.
    control_keep: PathBuf,
    control_at: Ipv4Addr,
    control_serving: ControlServing,
    /// Every worker's hold of one pass, armed by a switch.
    holds: Arc<slowed::Holds>,
    sides: [Side; 2],
    stop: CancellationToken,
    _logs: tracing::dispatcher::DefaultGuard,
}

/// The loopback addresses of bench `place`: its control node's, then each
/// worker's.
fn addresses(place: u8) -> [Ipv4Addr; 3] {
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    [0, 1, 2].map(|n| Ipv4Addr::new(127, b, c, 200 + 3 * place + n))
}

/// What serves the control node: it ends once `served` returns.
/// A control node's services, on a runtime of their own: ended, the
/// runtime goes with every connection they took, as a control node's do
/// when its process ends, so no caller is left answered by an instance that
/// stopped.
struct ControlServing {
    stop: CancellationToken,
    served: Vec<(&'static str, SocketAddr, ServedPort)>,
    runtime: Option<tokio::runtime::Runtime>,
}

type ServedPort = tokio::task::JoinHandle<Result<(), virtax_program::Error>>;

impl ControlServing {
    /// Waits until each port of it takes connections, failing the test
    /// with why when one is not served: a listener that did not bind says
    /// so here, never as a caller's wait run out later.
    async fn listening(&mut self) {
        let listens = tokio::time::timeout(PATIENCE, async {
            loop {
                let mut all = true;
                for (name, at, served) in &mut self.served {
                    if served.is_finished() {
                        let ended = served.await;
                        panic!("the control node's {name} port {at} is not served: {ended:?}");
                    }
                    all &= tokio::net::TcpStream::connect(*at).await.is_ok();
                }
                if all {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(listens.is_ok(), "the control node's ports take connections");
    }

    /// Ends the services and every connection they took.
    async fn end(mut self) {
        self.stop.cancel();
        for (_, _, served) in self.served.drain(..) {
            let _ = tokio::time::timeout(PATIENCE, served).await;
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for ControlServing {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Serves control node `control` at `at` until `stop`.
fn serve_control(control: &Nodes, at: Ipv4Addr, stop: CancellationToken) -> ControlServing {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime for the control node's services");
    let mut served = Vec::new();
    for (name, port, router) in [
        (
            "replica",
            ports::REPLICA,
            tonic::transport::Server::builder().add_service(control.replica()),
        ),
        (
            "nodes",
            ports::NODES,
            tonic::transport::Server::builder().add_service(control.nodes()),
        ),
    ] {
        let at = SocketAddr::new(IpAddr::V4(at), port);
        served.push((
            name,
            at,
            runtime.spawn(virtax_program::serve_tcp(router, at, stop.clone())),
        ));
    }
    ControlServing {
        stop,
        served,
        runtime: Some(runtime),
    }
}

/// Starts the control node on `keep`, as a node of a build that applies
/// `applies` (this build's when none), and waits until it leads.
async fn start_control(
    common: &Common,
    keep: &Path,
    at: Ipv4Addr,
    applies: Option<cluster::Applies>,
    stop: &CancellationToken,
) -> (Arc<Nodes>, ControlServing) {
    let node = Node::Control(common.controls[0].clone());
    let control = Arc::new(match applies {
        Some(applies) => Nodes::start_applying(node, common.clone(), keep, applies)
            .await
            .unwrap(),
        None => Nodes::start(node, common.clone(), keep).await.unwrap(),
    });
    let mut serving = serve_control(&control, at, stop.child_token());
    serving.listening().await;
    tokio::time::timeout(PATIENCE, async {
        while control.leader().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the control node leads");
    (control, serving)
}

/// Waits until the stores on `keep` are let go: a node stopped in this
/// process lets its stores go only as the tasks that hold them end, after its
/// stop returns, and a store still held cannot be opened again. A node of the
/// product opens its keep once and lets it go as its process ends.
async fn until_keep_let_go(keep: &Path) {
    fn locks(at: &Path, found: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(at) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                locks(&path, found);
            } else if path.file_name().is_some_and(|name| name == "lock") {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    locks(keep, &mut found);
    let free = || {
        found
            .iter()
            .all(|lock| std::fs::File::open(lock).is_ok_and(|file| file.try_lock().is_ok()))
    };
    let began = std::time::Instant::now();
    if !free() {
        tracing::info!(keep = %keep.display(), "the stopped control node still holds its stores: waited for");
    }
    let let_go = tokio::time::timeout(PATIENCE, async {
        while !free() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        let_go.is_ok(),
        "the stopped control node lets its stores on {} go",
        keep.display()
    );
    tracing::info!(
        waited_ms = began.elapsed().as_millis(),
        "the stopped control node's stores are let go"
    );
}

impl Bench {
    /// The bench at `place`, its control node of a build that applies
    /// `applies` (this build's when none): a new cluster is raised to the
    /// newest it applies.
    async fn up(place: u8, applies: Option<cluster::Applies>) -> Self {
        let logs = tracing::dispatcher::set_default(logs());
        // The bench's local stores share a host whose disk may be smaller
        // than a worker's usual reserve.
        virtax_storage::reserve_for_tests(1 << 30);
        let directory = tempfile::tempdir().unwrap();
        let [control_at, w0, w1] = addresses(place);
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .unwrap();
        let stop = CancellationToken::new();
        let control_keep = directory.path().join("ctl-0");
        let (control, control_serving) =
            start_control(&common, &control_keep, control_at, applies, &stop).await;
        let pool = directory.path().join("pool");
        // One host: what a vmm of either worker saves, a vmm of the other
        // takes.
        let states = Arc::new(States::default());
        let holds = Arc::<slowed::Holds>::default();
        let mut sides = Vec::new();
        for (index, at) in [w0, w1].into_iter().enumerate() {
            sides.push(
                Side::up(
                    &format!("worker-{index}"),
                    at,
                    &directory.path().join(format!("worker-{index}")),
                    Around {
                        pool: &pool,
                        states: &states,
                        common: &common,
                        control: &control,
                        holds: &holds,
                        stop: &stop,
                    },
                )
                .await,
            );
        }
        let sides: [Side; 2] = sides.try_into().map_err(|_| ()).unwrap();
        let journal = Journal::keep(&control, &pool, &stop);
        let bench = Self {
            _directory: directory,
            pool,
            journal,
            common,
            control,
            control_keep,
            control_at,
            control_serving,
            holds,
            sides,
            stop,
            _logs: logs,
        };
        for side in &bench.sides {
            bench
                .propose(cluster::change::Change::Join(cluster::JoinNode {
                    name: side.name.clone(),
                    at: side.at.to_string(),
                    kind: cluster::NodeKind::Worker as i32,
                    // The workers are of this build: only the control
                    // node's may be older.
                    applies: Some(virtax_cluster::APPLIES),
                    has: Some(virtax_machine::proto::Has {
                        architecture: virtax_machine::proto::Architecture::X8664 as i32,
                        interrupt_controllers: Vec::new(),
                    }),
                }))
                .await;
        }
        // Each worker says its build, as its program does when it starts: a
        // raise waits for every member to have said that it can apply it.
        for side in &bench.sides {
            bench
                .propose(cluster::change::Change::Built(cluster::Built {
                    node: side.name.clone(),
                    build: virtax_cluster::BUILD.to_owned(),
                    applies: Some(virtax_cluster::APPLIES),
                    size: None,
                    of_itself: false,
                }))
                .await;
        }
        bench
            .propose(cluster::change::Change::CreateNetwork(
                cluster::CreateNetwork {
                    extern_: None,
                    own: None,
                    id: "net-0".into(),
                    made: None,
                    described: None,
                    range: None,
                },
            ))
            .await;
        bench
    }

    /// Proposes `proposed` on the control node until it is agreed: its
    /// answer, or why it was refused.
    async fn try_propose(&self, proposed: cluster::change::Change) -> Result<Vec<u8>, String> {
        let proposed = change(proposed);
        tokio::time::timeout(PATIENCE, async {
            loop {
                match self.control.proposer().propose(proposed.clone()).await {
                    Ok((_, Some(virtax_cluster::apply::Outcome::Done(answer)))) => {
                        return Ok(answer.bytes);
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal))))
                        if refusal.detail_type == "virtax.machine.DiskNotLetGo" =>
                    {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => {
                        return Err(refusal.reason);
                    }
                    Ok((_, None)) => return Ok(Vec::new()),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        })
        .await
        .expect("a change is agreed or refused in time")
    }

    async fn propose(&self, proposed: cluster::change::Change) -> Vec<u8> {
        let shown = format!("{proposed:?}");
        self.try_propose(proposed)
            .await
            .unwrap_or_else(|why| panic!("the cluster refused {shown}: {why}"))
    }

    fn agreed(&self) -> Arc<virtax_cluster::state::State> {
        self.control.repository().agreed().1
    }

    fn placed(&self, machine: &str) -> Option<cluster::Placed> {
        self.agreed()
            .table::<virtax_cluster::state::Machines>()
            .get(&String::from(machine))
            .cloned()
    }

    /// Waits until `machine` is `phase` on `on`, and not moving.
    async fn until_on(&self, machine: &str, on: &str, phase: model::Phase) {
        let reached = tokio::time::timeout(PATIENCE, async {
            loop {
                if self.placed(machine).is_some_and(|placed| {
                    placed.phase() == phase
                        && placed.on.as_deref() == Some(on)
                        && placed.moving.is_none()
                        && placed.arriving.is_none()
                }) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if reached.is_err() {
            self.fail(&format!(
                "{machine} is not {phase:?} on {on} after {PATIENCE:?}: {:?}; its worker says {:?}",
                self.placed(machine),
                crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Worker),
            ));
        }
    }

    /// Makes disk `id` of `size` bytes and waits until it is made.
    async fn disk(&self, id: &str, size: u64) {
        self.propose(cluster::change::Change::CreateDisk(cluster::CreateDisk {
            id: id.into(),
            made: None,
            size,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        }))
        .await;
        let made = tokio::time::timeout(PATIENCE, async {
            while self
                .agreed()
                .table::<virtax_cluster::state::Makings>()
                .get(&String::from(id))
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(made.is_ok(), "the disk {id} is made in time");
    }

    /// Makes machine `id` on worker `on`, booting from a disk of its own,
    /// and waits for it to run.
    async fn machine(&self, id: &str, on: &str) {
        let disk = format!("dsk-{id}");
        self.disk(&disk, DISK).await;
        self.propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: id.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        architecture: None,
                        disk,
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 64 << 20,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: on.into(),
            },
        ))
        .await;
        self.until_on(id, on, model::Phase::Running).await;
    }

    /// Asks `machine` to move to `to`: whether the cluster took the move.
    async fn move_to(&self, machine: &str, to: &str, hold: Hold) -> Result<(), String> {
        self.try_propose(cluster::change::Change::MoveMachine(cluster::MoveMachine {
            machine: machine.into(),
            to: to.into(),
            held_still_at_most: match hold {
                Hold::Generous => Some(GENEROUS_HOLD.as_millis() as u64),
                Hold::Bound => None,
            },
            draining: String::new(),
        }))
        .await
        .map(drop)
    }

    /// Waits until `machine` runs on `to`, and is neither moving nor
    /// arriving, asking its move again, with `hold`, each time it is found
    /// settled on another worker: a move called off ends so, whether its
    /// worker called it off (said with a time) or it was brought back
    /// because `to` could not say it ran it (the record's apply has no
    /// clock: said with none). The record shows the machine on `to` from the
    /// switch on, while it still arrives there, so that alone is not moved.
    async fn until_moved_asking_again(&self, machine: &str, to: &str, hold: Hold) {
        let mut asked = std::time::Instant::now();
        let moved = tokio::time::timeout(PATIENCE * 3, async {
            loop {
                let Some(placed) = self.placed(machine) else {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                };
                let settled = placed.moving.is_none() && placed.arriving.is_none();
                if settled
                    && placed.on.as_deref() == Some(to)
                    && placed.phase() == model::Phase::Running
                {
                    return;
                }
                if settled
                    && placed.on.as_deref() != Some(to)
                    && asked.elapsed() > Duration::from_secs(1)
                {
                    tracing::info!(
                        machine,
                        to,
                        why = placed.called_off.map(|off| off.why),
                        "a move is called off: it is asked again"
                    );
                    asked = std::time::Instant::now();
                    if let Err(why) = self.move_to(machine, to, hold).await {
                        tracing::info!(machine, to, %why, "the move is not asked again yet");
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if moved.is_err() {
            self.fail(&format!(
                "{machine} is not moved to {to}, asked again each time it was called off: {:?}",
                self.placed(machine)
            ));
        }
    }

    /// Stops the control node and starts it again on its keep, of this
    /// build, as a roll of the control nodes does before a raise: the
    /// workers reach it again where they did.
    async fn restart_control(&mut self) {
        self.control.stop().await;
        let serving = std::mem::replace(
            &mut self.control_serving,
            ControlServing {
                stop: CancellationToken::new(),
                served: Vec::new(),
                runtime: None,
            },
        );
        serving.end().await;
        until_keep_let_go(&self.control_keep).await;
        let (control, serving) = start_control(
            &self.common,
            &self.control_keep,
            self.control_at,
            None,
            &self.stop,
        )
        .await;
        self.journal.follow(&control, &self.pool, &self.stop);
        self.control = control;
        self.control_serving = serving;
    }

    /// Raises the cluster's rules to `to` and waits until they are agreed.
    async fn raise(&self, to: u32) {
        if let Err(why) = self
            .try_propose(cluster::change::Change::RaiseRules(cluster::RaiseRules {
                controls: Vec::new(),
                to,
                judged: Vec::new(),
            }))
            .await
        {
            let members: Vec<String> = self
                .agreed()
                .table::<virtax_cluster::state::Members>()
                .in_order()
                .map(|member| {
                    format!(
                        "{:?}: {:?} applies {:?}",
                        member.node,
                        member.health(),
                        member.applies
                    )
                })
                .collect();
            panic!("the raise to {to} is refused: {why}; the members: {members:?}");
        }
        let raised = tokio::time::timeout(PATIENCE, async {
            while virtax_cluster::rules_of(&self.agreed()) < to {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(raised.is_ok(), "the rules are raised to {to}");
    }

    /// Stops side `side`'s worker program and starts it again, as a restart
    /// of its process does: its vmms and its storage server go on.
    async fn restart_worker(&mut self, side: usize) {
        let side = &mut self.sides[side];
        if let Some(running) = side.worker.take() {
            running.stop.cancel();
            let _ = running.working.await;
            running.runtime.shutdown_background();
        }
        side.start_worker(&self.common, &self.stop);
    }

    async fn down(mut self) {
        for side in &mut self.sides {
            if let Some(running) = side.worker.take() {
                running.stop.cancel();
                let _ = running.working.await;
                running.runtime.shutdown_background();
            }
            if let Some(serving) = side.storage.take() {
                serving.stop.cancel();
                let _ = serving.served.await;
            }
        }
        self.stop.cancel();
    }
}

/// What both workers of a bench share as they come up.
#[derive(Clone, Copy)]
struct Around<'a> {
    pool: &'a Path,
    states: &'a Arc<States>,
    common: &'a Common,
    control: &'a Nodes,
    holds: &'a Arc<slowed::Holds>,
    stop: &'a CancellationToken,
}

impl Side {
    async fn up(name: &str, at: Ipv4Addr, directory: &Path, around: Around<'_>) -> Self {
        let Around {
            pool,
            states,
            common,
            control,
            holds,
            stop,
        } = around;
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(
            directory.join("storage.toml"),
            format!(
                "node = \"{name}\"\nlocal = \"{}\"\nqueues = 2\npush_before_stop_seconds = 1\n\n[pools.p0]\nfile = \"{}\"\nsize = {POOL}\n",
                directory.join("local").display(),
                pool.display(),
            ),
        )
        .unwrap();
        let memories = Memories::default();
        let storage = serve_storage(directory, &memories, stop);
        let learner = Learner::Worker(virtax_cluster::Worker {
            name: NodeName::from(name.to_owned()),
            at: NodeAddress::from(at.to_string()),
        });
        let real = Real::start(
            Node::Learner(learner.clone()),
            common.clone(),
            &directory.join("worker"),
            vec![crate::state::Stretch {
                on: "p0".into(),
                from: 0,
                to: POOL,
            }],
            Fitted {
                kernel: directory.join("no-kernel"),
                command_line: String::new(),
                firmware: Some(directory.join("no-firmware")),
                inside: None,
                kek: None,
            },
        )
        .await
        .unwrap();
        serve_cluster(real.cluster(), at, false, stop);
        learns(control, &learner).await;
        let processes = Arc::new(FakeProcesses {
            states: Some(Arc::clone(states)),
            serving: Some(tokio::runtime::Handle::current()),
            says_built: Some(built()),
            ..FakeProcesses::default()
        });
        let mut side = Self {
            name: name.to_owned(),
            at,
            directory: directory.to_owned(),
            real,
            memories,
            processes,
            storage: Some(storage),
            worker: None,
            shared: Arc::default(),
            hold: holds.of(name),
            holds: Arc::clone(holds),
        };
        side.start_worker(common, stop);
        side
    }

    /// Starts the worker's program, with its peers served at its address.
    fn start_worker(&mut self, common: &Common, bench_stop: &CancellationToken) {
        // The program's own stop: its peers are served until it ends.
        let stop = bench_stop.child_token();
        let (peers, asked) = crate::peers::peers();
        let proof = virtax_cluster::proof::NodeProof::new(Some(&common.node_key))
            .expect("a key a call can carry");
        // Its peers and its reach, as its program serves them: the worker a
        // machine moved from asks this one whether it runs it.
        let (sockets, landing, runs) = (
            Sockets::default(),
            crate::work::Landing::default(),
            crate::work::runs::Runs::default(),
        );
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder()
                .add_service(
                    crate::proto::workers_server::WorkersServer::with_interceptor(
                        peers,
                        proof.check(),
                    ),
                )
                .add_service(crate::reach::reach(
                    sockets.clone(),
                    landing.clone(),
                    runs.clone(),
                    proof.check(),
                )),
            SocketAddr::new(IpAddr::V4(self.at), ports::WORKERS),
            stop.clone(),
        ));
        let program_stop = stop;
        let directory = self.directory.clone();
        let (hold, holds) = (Arc::clone(&self.hold), Arc::clone(&self.holds));
        let shared_slot = Arc::clone(&self.shared);
        let (real, memories, processes, name) = (
            Arc::clone(&self.real),
            self.memories.clone(),
            Arc::clone(&self.processes),
            self.name.clone(),
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .on_thread_start(|| std::mem::forget(tracing::dispatcher::set_default(logs())))
            .enable_all()
            .build()
            .unwrap();
        let stop = program_stop;
        let working = runtime.spawn({
            let stop = stop.clone();
            async move {
                let pools = virtax_storage::Config::load(&directory.join("storage.toml"))?.pools;
                let slowed = Arc::new(slowed::Slowed(real, SLOW_PASS, hold, holds));
                let worker = Worker::new(Parts {
                    cluster: Arc::clone(&slowed),
                    link: Link::open(directory.join("link.sock"), slowed),
                    memory: Arc::new(memories),
                    processes,
                    paths: Paths {
                        vmm: "virtax-vmm".into(),
                        vmms: directory.join("vmm"),
                        blocks: directory.join("blocks.sock"),
                        held: directory.join("held.json"),
                        taps: "vx".into(),
                    },
                    spare: 1,
                    sockets,
                    maker: Some(Arc::new(crate::maker::Images {
                        room: Arc::new(crate::maker::Plenty),
                        node: name.as_str().into(),
                        pools: virtax_images::open_pools(&pools)?,
                        scratch: directory.join("scratch"),
                        reach: Arc::new(virtax_images::Public::default),
                    })),
                    network: None,
                    nets: nets(),
                })?
                .answering(asked)
                .with_landing(landing)
                .with_runs(runs)?;
                *shared_slot.lock().unwrap() = Some(Arc::clone(&worker.shared));
                worker.work(stop).await
            }
        });
        self.worker = Some(Running {
            stop,
            working,
            runtime,
        });
    }
}

/// How the vmms say a bench machine is built: its memory, one processor,
/// its boot disk.
fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 << 20,
        room_cpus: 1,
        room_memory: 64 << 20,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "boot".into(),
            queues: 1,
        }],
        ..Default::default()
    }
}

/// What the test asks of a guest that writes on.
#[derive(Default)]
struct Asked {
    /// Read back every slot at the next chance, and say what is wrong.
    read_back: bool,
    /// Write nothing until told to write again.
    paused: bool,
    /// Write at [`WRITES_PER_SECOND_MOVING`]: the machine moves.
    moving: bool,
    /// End.
    end: bool,
}

/// A read back: the worker it was read from, and each slot that did not
/// hold its last write (slot, written, held).
type ReadBack = (String, Vec<(u64, u64, u64)>);

/// What a guest says back.
#[derive(Default)]
struct Said {
    /// Each read back: the worker it was read from and the slots that did
    /// not hold their last write (slot, written, held).
    read_back: Vec<ReadBack>,
    /// The writes answered so far.
    answered: u64,
    /// Every session in order: the worker, and the writes answered when it
    /// ended.
    sessions: Vec<(String, u64)>,
    /// The requests answered as failed: through which worker, the write
    /// (none for a read), its status. The guest writes no more after one.
    failed: Vec<(String, Option<u64>, u8)>,
    /// How long it was without its disk each time its machine was held
    /// still, from the session's end to the next one's start.
    gaps: Vec<Duration>,
}

/// A guest writing on machine `machine`'s disk `volume` through whichever
/// worker runs the machine, on a thread of its own.
struct Writing {
    asked: Arc<Mutex<Asked>>,
    said: Arc<Mutex<Said>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Where a side serves its disks: its storage server's socket and the
/// directory of its vhost-user sockets.
#[derive(Clone)]
struct Serves {
    name: String,
    blocks: PathBuf,
    runs: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// The machines whose ring the guest has started there and not stopped:
    /// a vmm's pause there answers once its machine's is stopped.
    starts: Starts,
}

impl Writing {
    fn start(machine: &str, volume: &str, sides: &[Serves]) -> Self {
        let asked: Arc<Mutex<Asked>> = Arc::default();
        let said: Arc<Mutex<Said>> = Arc::default();
        let runtime = tokio::runtime::Handle::current();
        let thread = std::thread::spawn({
            let (asked, said, sides) = (asked.clone(), said.clone(), sides.to_vec());
            let (machine, volume) = (machine.to_owned(), volume.to_owned());
            move || {
                let _entered = runtime.enter();
                let mut guest = Guest::new();
                let mut allowed = 0.0_f64;
                let mut paced = std::time::Instant::now();
                let mut ended: Option<std::time::Instant> = None;
                // The side whose session is open, its attachment, and the
                // session.
                let mut open: Option<(usize, u64, guest::Session)> = None;
                loop {
                    if asked.lock().unwrap().end {
                        if let Some((side, number, session)) = open.take() {
                            guest.disconnect(session);
                            sides[side].starts.rings.lock().unwrap().remove(&machine);
                            detach(&runtime, &sides[side], &volume, number);
                        }
                        return;
                    }
                    let running = sides.iter().position(|side| (side.runs)(&machine));
                    match (&open, running) {
                        (Some((side, _, _)), Some(now)) if *side == now => {}
                        (Some(_), _) => {
                            // Its vmm there no longer runs it: held still for
                            // a move, or gone. The device stops as a vmm's
                            // does, every request answered.
                            let (side, number, session) = open.take().expect("open");
                            guest.disconnect(session);
                            sides[side].starts.rings.lock().unwrap().remove(&machine);
                            detach(&runtime, &sides[side], &volume, number);
                            ended = Some(std::time::Instant::now());
                            said.lock()
                                .unwrap()
                                .sessions
                                .push((sides[side].name.clone(), guest.answered));
                            continue;
                        }
                        (None, Some(now)) => {
                            // Said started before it is, and asked again: a
                            // pause between the two waits for this ring, or
                            // the ring is not started on a machine paused.
                            sides[now]
                                .starts
                                .rings
                                .lock()
                                .unwrap()
                                .insert(machine.clone());
                            if !(sides[now].runs)(&machine) {
                                sides[now].starts.rings.lock().unwrap().remove(&machine);
                                continue;
                            }
                            let number = attach(&runtime, &sides[now], &volume);
                            let socket = virtax_storage::vhost_socket(
                                &sides[now].blocks,
                                &volume.as_str().into(),
                            );
                            open = Some((now, number, guest.connect(&socket)));
                            if let Some(ended) = ended.take() {
                                said.lock().unwrap().gaps.push(ended.elapsed());
                            }
                        }
                        (None, None) => {
                            std::thread::sleep(Duration::from_millis(1));
                            continue;
                        }
                    }
                    let (side, _, session) = open.as_ref().expect("open");
                    if !guest.failed.is_empty() {
                        let mut said = said.lock().unwrap();
                        if said.failed.is_empty() {
                            said.failed = guest
                                .failed
                                .iter()
                                .map(|(write, status)| (sides[*side].name.clone(), *write, *status))
                                .collect();
                        }
                        drop(said);
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    if std::mem::take(&mut asked.lock().unwrap().read_back) {
                        let wrong = guest.read_back(session);
                        said.lock()
                            .unwrap()
                            .read_back
                            .push((sides[*side].name.clone(), wrong));
                    }
                    if asked.lock().unwrap().paused {
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    let moving = asked.lock().unwrap().moving;
                    let rate = match moving {
                        true => WRITES_PER_SECOND_MOVING,
                        false => WRITES_PER_SECOND,
                    };
                    let now = std::time::Instant::now();
                    allowed = (allowed + rate as f64 * now.duration_since(paced).as_secs_f64())
                        .min((guest.handed() + WRITES_AHEAD) as f64);
                    paced = now;
                    guest.write_on(session, allowed as u64);
                    said.lock().unwrap().answered = guest.answered;
                    std::thread::sleep(Duration::from_micros(200));
                }
            }
        });
        Self {
            asked,
            said,
            thread: Some(thread),
        }
    }

    /// Writes nothing more, or writes again, as `paused`.
    fn pause(&self, paused: bool) {
        self.asked.lock().unwrap().paused = paused;
    }

    /// Has the guest write at [`WRITES_PER_SECOND_MOVING`] while `moving`.
    fn moving(&self, moving: bool) {
        self.asked.lock().unwrap().moving = moving;
    }

    /// The writes answered so far.
    fn answered(&self) -> u64 {
        self.said.lock().unwrap().answered
    }

    /// What failed of the guest's requests, if any did.
    fn failed(&self) -> Result<(), String> {
        let said = self.said.lock().unwrap();
        match said.failed.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "requests of the guest were answered as failed (through, write, status): {:?}",
                &said.failed[..said.failed.len().min(10)]
            )),
        }
    }

    /// Waits until at least `more` writes past now are answered.
    async fn until_written(&self, more: u64) -> Result<(), String> {
        let target = self.answered() + more;
        let reached = tokio::time::timeout(PATIENCE, async {
            while self.answered() < target && self.failed().is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        self.failed()?;
        match reached {
            Ok(()) => Ok(()),
            Err(_) => Err(format!(
                "the guest writes {more} blocks: {} of {target} answered",
                self.answered()
            )),
        }
    }

    /// Reads back every slot written, through the worker that runs the
    /// machine now: whether each holds its last write.
    async fn read_back(&self) -> Result<(), String> {
        self.failed()?;
        let before = self.said.lock().unwrap().read_back.len();
        self.asked.lock().unwrap().read_back = true;
        let read = tokio::time::timeout(PATIENCE, async {
            loop {
                let done = self.said.lock().unwrap().read_back.get(before).cloned();
                if let Some(done) = done {
                    return Some(done);
                }
                if self.failed().is_err() {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        self.failed()?;
        let Ok(Some((through, wrong))) = read else {
            return Err(String::from("the guest did not read its disk back in time"));
        };
        match wrong.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "read back through {through}: {} slots do not hold their last write (slot, written, held): {:?}",
                wrong.len(),
                &wrong[..wrong.len().min(20)]
            )),
        }
    }

    fn end(mut self) -> Said {
        self.asked.lock().unwrap().end = true;
        if let Some(thread) = self.thread.take() {
            thread.join().expect("the guest ended");
        }
        std::mem::take(&mut *self.said.lock().unwrap())
    }

    /// Ends the guest of a machine whose disk is lost: its requests are never
    /// answered, so its thread may have given up on them already.
    fn end_with_its_disk_lost(mut self) {
        self.asked.lock().unwrap().end = true;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn attach(runtime: &tokio::runtime::Handle, side: &Serves, volume: &str) -> u64 {
    let since = std::time::Instant::now();
    loop {
        let attached = runtime.block_on(
            virtax_storage::storage_client::StorageClient::new(virtax_program::unix_channel(
                side.blocks.clone(),
            ))
            .attach(virtax_storage::AttachRequest {
                volume: volume.to_owned(),
                r#as: "boot".to_owned(),
                machine: String::new(),
            }),
        );
        match attached {
            Ok(answer) => return answer.into_inner().attachment,
            Err(status) => {
                assert!(
                    since.elapsed() < PATIENCE,
                    "{} serves {volume}: {status}",
                    side.name
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn detach(runtime: &tokio::runtime::Handle, side: &Serves, volume: &str, attachment: u64) {
    let _ = runtime.block_on(
        virtax_storage::storage_client::StorageClient::new(virtax_program::unix_channel(
            side.blocks.clone(),
        ))
        .detach(virtax_storage::DetachRequest {
            volume: volume.to_owned(),
            attachment,
        }),
    );
}

impl Bench {
    /// Where each side serves disks, for a guest.
    fn serves(&self) -> Vec<Serves> {
        self.sides
            .iter()
            .map(|side| {
                let processes = Arc::clone(&side.processes);
                Serves {
                    name: side.name.clone(),
                    starts: Arc::clone(&side.processes.starts),
                    blocks: side.directory.join("blocks.sock"),
                    runs: Arc::new(move |machine: &str| {
                        processes.running.lock().unwrap().values().any(|(_, vmm)| {
                            vmm.0
                                .lock()
                                .unwrap()
                                .holding
                                .as_ref()
                                .is_some_and(|(held, phase)| {
                                    held.id == machine
                                        && *phase == i32::from(machine::Phase::Running)
                                })
                        })
                    }),
                }
            })
            .collect()
    }
}

/// How a scenario runs.
struct Scenario {
    /// Its own addresses, sockets, pool and directories.
    place: u8,
    /// A name of its own for its machines and disks.
    tag: &'static str,
    /// How many times the machine moves, from worker-0 to worker-1 and back.
    moves: usize,
    /// The move that is undone: worker-1 cannot run the machine, and it is
    /// brought back to worker-0, which writes on.
    undone: Option<usize>,
    /// The move before which the cluster's rules are raised: it starts at
    /// rules 8, its control node of a build that applies no newer, and that
    /// node is started again on this build just before the raise.
    raised: Option<usize>,
    /// Whether, at each move, a pass of the worker it moves to is held
    /// after it took its state until the switch is agreed: that pass then
    /// decides from a state from before the switch, every time.
    held: bool,
    /// The bound its moves are asked with. With [`Hold::Bound`] a move
    /// called off is asked again, and the guest is never without its disk
    /// past the bound and [`GIVEN_BACK_WITHIN`].
    hold: Hold,
}

/// Runs `scenario`: a machine whose disk is written all along moves between
/// the two workers while a second machine's disk on worker-0 is written all
/// along too, so that what is freed is soon granted again. After every step
/// the record is checked against the pool and the disks read back; at the
/// end the moved machine and its disk are removed, both workers' programs
/// start again (each asks its storage server what it keeps), and no place
/// stays held for the removed disk's layers.
async fn run(scenario: Scenario) {
    let Scenario {
        place,
        tag,
        moves,
        undone,
        raised,
        held,
        hold,
    } = scenario;
    let older = raised.map(|_| cluster::Applies { from: 5, to: 8 });
    let mut bench = Bench::up(place, older).await;
    if let Some(older) = older {
        assert_eq!(
            virtax_cluster::rules_of(&bench.agreed()),
            older.to,
            "the cluster starts at the rules its control node's build applies"
        );
    }
    tracing::info!(
        rules = virtax_cluster::rules_of(&bench.agreed()),
        tag,
        "the bench is up"
    );
    let (moved, pressing) = (format!("mch-{tag}"), format!("prs-{tag}"));
    let (moved_disk, pressing_disk) = (format!("dsk-{moved}"), format!("dsk-{pressing}"));
    bench.machine(&moved, "worker-0").await;
    bench.machine(&pressing, "worker-0").await;
    let serves = bench.serves();
    let writing = Writing::start(&moved, &moved_disk, &serves);
    let pressure = Writing::start(&pressing, &pressing_disk, &serves);
    bench.ok("the first writes", writing.until_written(LEG).await);
    bench.ok("the first read back", writing.read_back().await);
    bench.ok("the second disk's read back", pressure.read_back().await);
    bench.check("the first writes", &[]);
    let mut on = "worker-0";
    for n in 0..moves {
        let to = if on == "worker-0" {
            "worker-1"
        } else {
            "worker-0"
        };
        if raised == Some(n) {
            bench.restart_control().await;
            bench.raise(virtax_cluster::APPLIES.to).await;
            bench.check("the raise", &[&moved_disk]);
            bench.ok("the read back after the raise", writing.read_back().await);
            tracing::info!(
                to = virtax_cluster::APPLIES.to,
                "the bench's cluster is raised"
            );
        }
        let undoes = undone == Some(n);
        if undoes {
            // Worker-1's vmm built ahead refuses the machine's state, and the
            // vmm that would take it instead refuses to start it: worker-1
            // says it does not run it, and worker-0 asks it back.
            let starts = &bench.sides[1].processes.starts;
            starts
                .unfit
                .store(true, std::sync::atomic::Ordering::SeqCst);
            starts
                .refusing
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        if held {
            bench
                .holds
                .armed
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        writing.moving(true);
        if let Err(why) = bench.move_to(&moved, to, hold).await {
            bench.fail(&format!("move {n} to {to} is refused: {why}"));
        }
        let ends_on = if undoes { on } else { to };
        if !undoes {
            // A move a loaded host calls off (an expect not said in time,
            // a hold's bound) is asked again: the test is about what the
            // record holds once the machine has moved.
            bench.until_moved_asking_again(&moved, to, hold).await;
        }
        if undoes {
            // Asked back once worker-1 cannot run it: until then it is on
            // worker-1, or still moving there.
            let back = tokio::time::timeout(PATIENCE, async {
                loop {
                    if bench.placed(&moved).is_some_and(|placed| {
                        placed.called_off.is_some() && placed.on.as_deref() == Some(on)
                    }) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if back.is_err() {
                bench.fail(&format!(
                    "move {n} is not undone: {:?}",
                    bench.placed(&moved)
                ));
            }
            let starts = &bench.sides[1].processes.starts;
            starts
                .unfit
                .store(false, std::sync::atomic::Ordering::SeqCst);
            starts
                .refusing
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
        bench.until_on(&moved, ends_on, model::Phase::Running).await;
        writing.moving(false);
        on = ends_on;
        let step = format!("move {n} to {to}{}", if undoes { ", undone" } else { "" });
        bench.check(&step, &[&moved_disk]);
        bench.ok(
            &format!("the writes after {step}"),
            writing.until_written(LEG).await,
        );
        bench.ok(
            &format!("the read back after {step}"),
            writing.read_back().await,
        );
        bench.ok(
            &format!("the second disk's read back after {step}"),
            pressure.read_back().await,
        );
        bench.check(&format!("the writes after {step}"), &[&moved_disk]);
        tracing::info!(step, answered = writing.answered(), "a bench step is done");
    }
    if held {
        let held_over = bench.holds.over.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            held_over > 0,
            "no move held a pass of the worker it moved to over its switch: the case is not tried"
        );
        tracing::info!(
            held_over,
            moves,
            "moves whose switch was agreed while the pass of the worker it moved to was held"
        );
    }
    let said = writing.end();
    if hold == Hold::Bound {
        let longest = said.gaps.iter().max().copied().unwrap_or_default();
        tracing::info!(gaps = ?said.gaps, "how long the guest was without its disk at each hold");
        assert!(
            longest <= Duration::from_secs(1) + GIVEN_BACK_WITHIN,
            "the guest was without its disk {longest:?} at a hold, past the second a move may hold it still and the bench's {GIVEN_BACK_WITHIN:?}: {:?}",
            said.gaps
        );
    }
    let pressed = pressure.end();
    tracing::info!(sessions = ?said.sessions, pressure = pressed.answered, "the bench's writes are done");
    let layers = bench.layers_of(&moved_disk);
    bench
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: moved.clone(),
            force: true,
            grace: 0,
        }))
        .await;
    let stopped = tokio::time::timeout(PATIENCE, async {
        while bench
            .placed(&moved)
            .is_none_or(|placed| placed.phase() != model::Phase::Stopped)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(stopped.is_ok(), "{moved} stops: {:?}", bench.placed(&moved));
    bench
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: moved.clone(),
            },
        ))
        .await;
    bench
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: moved_disk.clone(),
        }))
        .await;
    for side in 0..2 {
        bench.restart_worker(side).await;
    }
    let gone = tokio::time::timeout(PATIENCE, async {
        while !bench.held_for(&layers).is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        gone.is_ok(),
        "after the removal of {moved_disk} and each worker's next Local, places stay held for its layers {layers:?}: {:?}",
        bench.held_for(&layers)
    );
    bench.check("the removal", &[]);
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_written_all_along_moves_six_times_and_the_record_holds_what_it_writes() {
    run(Scenario {
        place: 2,
        tag: "a",
        moves: 6,
        undone: None,
        raised: None,
        held: false,
        hold: Hold::Generous,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_undone_takes_the_machine_back_and_its_writes_go_on_with_their_places_held() {
    run(Scenario {
        place: 4,
        tag: "c",
        moves: 5,
        undone: Some(2),
        raised: None,
        held: false,
        hold: Hold::Generous,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_written_all_along_moves_through_a_raise_of_the_rules_and_the_record_holds_what_it_writes()
 {
    run(Scenario {
        place: 6,
        tag: "b",
        moves: 6,
        undone: None,
        raised: Some(2),
        held: false,
        hold: Hold::Generous,
    })
    .await;
}

/// As the first, with a pass of the worker each move goes to held, after it
/// took its state, until the switch is agreed: the case a busy worker meets
/// by chance, every time.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_moved_while_its_destination_decides_from_before_each_switch_keeps_the_record_whole()
{
    run(Scenario {
        place: 8,
        tag: "h",
        moves: 4,
        undone: None,
        raised: None,
        held: true,
        hold: Hold::Generous,
    })
    .await;
}

/// The frozen layers the record's chain of `disk` has.
fn frozen_of(bench: &Bench, disk: &str) -> Vec<String> {
    bench
        .agreed()
        .table::<virtax_cluster::state::Volumes>()
        .get(&disk.to_owned())
        .map(|volume| {
            volume
                .chain
                .iter()
                .filter(|layer| layer.is() == cluster::chain_layer::Is::Frozen)
                .map(|layer| layer.layer.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// From the tenth rules, a move through a point freezes a machine's disk
/// that was written and leaves one that was not as it is: a machine whose
/// boot disk is written all along and whose second disk never is moves to a
/// worker that cannot have its vmm built ahead, so through a point; its
/// boot disk has one frozen layer more, its second disk the chain it had,
/// and it runs there.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_tenth_rules_a_move_through_a_point_leaves_an_unwritten_disk_as_it_is() {
    let bench = Bench::up(1, None).await;
    assert!(
        virtax_cluster::rules_of(&bench.agreed()) >= 10,
        "the bench's cluster is at the tenth rules"
    );
    let (moved, boot, idle) = ("mch-p", "dsk-mch-p", "dsk-mch-p-idle");
    bench.disk(boot, DISK).await;
    bench.disk(idle, DISK).await;
    bench
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: moved.into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        architecture: None,
                        disk: boot.into(),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 64 << 20,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: vec![cluster::NewDevice {
                    kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                        name: "idle".into(),
                        disk: idle.into(),
                        mount_at: None,
                    })),
                }],
                on: "worker-0".into(),
            },
        ))
        .await;
    bench
        .until_on(moved, "worker-0", model::Phase::Running)
        .await;
    let writing = Writing::start(moved, boot, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let (boot_before, idle_before) = (frozen_of(&bench, boot), frozen_of(&bench, idle));
    bench.sides[1]
        .processes
        .starts
        .old
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // Written at the rate a move follows, and a move a loaded host calls off
    // asked again: the test is about what each disk's chain holds after it.
    writing.moving(true);
    if let Err(why) = bench.move_to(moved, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move is refused: {why}"));
    }
    bench
        .until_moved_asking_again(moved, "worker-1", Hold::Generous)
        .await;
    writing.moving(false);
    let (boot_after, idle_after) = (frozen_of(&bench, boot), frozen_of(&bench, idle));
    assert!(
        boot_after.len() > boot_before.len(),
        "the written disk is frozen by the point, once for each try of the move: {boot_before:?} then {boot_after:?}"
    );
    assert_eq!(
        idle_after, idle_before,
        "the disk not written is left as it is"
    );
    let _ = writing.end();
    bench.down().await;
}

/// A move undone (worker-1 cannot run the machine, which is brought back to
/// worker-0) followed at once by a move of the machine to that same worker:
/// worker-1 expects it within the five seconds it has, and it runs there.
/// Before, worker-1 could hold the machine's queue for a minute waiting for
/// its disks to be let go, though the machine was worker-0's again.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_undone_is_followed_at_once_by_a_move_to_the_same_worker_that_is_expected() {
    let bench = Bench::up(14, None).await;
    let (moved, moved_disk) = (String::from("mch-u"), String::from("dsk-mch-u"));
    bench.machine(&moved, "worker-0").await;
    let writing = Writing::start(&moved, &moved_disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    // Written at the rate a move follows, so that no move here is called
    // off for its disk's tail: the test is about the marks.
    writing.moving(true);
    let starts = &bench.sides[1].processes.starts;
    starts
        .unfit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    starts
        .refusing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    if let Err(why) = bench.move_to(&moved, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move to be undone is refused: {why}"));
    }
    let back = tokio::time::timeout(PATIENCE, async {
        loop {
            if bench.placed(&moved).is_some_and(|placed| {
                placed.called_off.is_some() && placed.on.as_deref() == Some("worker-0")
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    starts
        .unfit
        .store(false, std::sync::atomic::Ordering::SeqCst);
    starts
        .refusing
        .store(false, std::sync::atomic::Ordering::SeqCst);
    if back.is_err() {
        bench.fail(&format!(
            "the move is not undone: {:?}",
            bench.placed(&moved)
        ));
    }
    bench
        .until_on(&moved, "worker-0", model::Phase::Running)
        .await;
    // Asked at once, as the record has the machine back: nothing that
    // belongs to the undone move calls this one off.
    // Only what is called off after this move is asked counts.
    let asked = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let after_ask = |at: Option<prost_types::Timestamp>| {
        at.is_some_and(|at| {
            Duration::new(
                u64::try_from(at.seconds).unwrap_or(0),
                u32::try_from(at.nanos).unwrap_or(0),
            ) >= asked
        })
    };
    if let Err(why) = bench.move_to(&moved, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move after it is refused: {why}"));
    }
    let landed = tokio::time::timeout(PATIENCE, async {
        loop {
            let placed = bench.placed(&moved);
            if let Some(off) = placed.as_ref().and_then(|placed| placed.called_off.clone())
                && after_ask(off.at)
            {
                return Err(off.why);
            }
            if placed.is_some_and(|placed| {
                placed.on.as_deref() == Some("worker-1") && placed.phase() == model::Phase::Running
            }) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    match landed {
        Ok(Ok(())) => {}
        Ok(Err(why)) => bench.fail(&format!(
            "the move after the undone one is called off: {why}"
        )),
        Err(_) => bench.fail(&format!(
            "the move after the undone one does not land: {:?}",
            bench.placed(&moved)
        )),
    }
    let _ = writing.end();
    bench.down().await;
}

/// Whether a stand-in vmm of `processes` runs `machine`.
fn runs_it(processes: &FakeProcesses, machine: &str) -> bool {
    processes.running.lock().unwrap().values().any(|(_, vmm)| {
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

/// A machine marked brought back whose mark outlived its use (as one
/// stopped before the pass that takes it back left it) is not taken back by
/// that mark from a later switch: the record has it on the worker it moved
/// to, which has not said yet that it runs it, and the worker it moved from
/// keeps the still copy, held still, with its disks let go. It never runs
/// the machine again there, and once the other worker runs it, it is that
/// worker's alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_brought_back_mark_never_takes_back_the_still_copy_of_a_later_switch() {
    let bench = Bench::up(17, None).await;
    let (moved, moved_disk) = ("mch-s", "dsk-mch-s");
    bench.machine(moved, "worker-0").await;
    let writing = Writing::start(moved, moved_disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    // Written at the rate a move follows, so that no move here is called
    // off for its disk's tail: the test is about the marks.
    writing.moving(true);
    let receiver = &bench.sides[1].processes.starts;
    *receiver.gate.at.lock().unwrap() = Some(overtaken::Step::Restore);
    let source = bench.sides[0]
        .shared
        .lock()
        .unwrap()
        .clone()
        .expect("worker-0 runs");
    let marking = tokio::spawn({
        let source = Arc::clone(&source);
        async move {
            loop {
                source
                    .brought_back
                    .lock()
                    .unwrap()
                    .insert(MachineId::from("mch-s"));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });
    if let Err(why) = bench.move_to(moved, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move is refused: {why}"));
    }
    let agreed = tokio::time::timeout(PATIENCE, async {
        while bench
            .placed(moved)
            .is_none_or(|placed| placed.on.as_deref() != Some("worker-1"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if agreed.is_err() {
        bench.fail(&format!(
            "the switch is not agreed: {:?}",
            bench.placed(moved)
        ));
    }
    // Past TELLING_RUN (10 s), and so past MOVING_ON, with worker-1 not
    // saying it runs it: worker-0 keeps the still copy, and its passes see
    // the mark. Its disk stays let go
    // there: never resumed, as taking it back would have it written by two.
    let volume = VolumeName::from(moved_disk);
    let watching = Instant::now();
    while watching.elapsed() < Duration::from_secs(16) {
        let resumed = source
            .parts
            .link
            .heard
            .read(|heard| heard.resumed.contains(&volume));
        assert!(
            !resumed,
            "worker-0 takes the disk back from a stale mark, while the record has the machine on worker-1"
        );
        assert!(
            !runs_it(&bench.sides[0].processes, moved),
            "worker-0 runs the machine again from a stale mark, while the record has it on worker-1"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    marking.abort();
    receiver.gate.released.cancel();
    bench
        .until_on(moved, "worker-1", model::Phase::Running)
        .await;
    assert!(
        !runs_it(&bench.sides[0].processes, moved),
        "worker-1 runs the machine, and worker-0 does not"
    );
    let _ = writing.end();
    bench.down().await;
}

/// The one test about how long a move may hold its machine still: its
/// moves are asked with the cluster's own bound, a second, while the disk
/// is written all along. A move the hold's bound calls off, as a loaded host
/// may, is asked again until it goes; and at no hold is the guest without
/// its disk past the bound and what the bench takes to give it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_disk_is_written_all_along_is_never_held_still_past_its_bound() {
    run(Scenario {
        place: 12,
        tag: "s",
        moves: 4,
        undone: None,
        raised: None,
        held: false,
        hold: Hold::Bound,
    })
    .await;
}

/// How far behind what it has read the worker a machine moves to says it
/// reads the disk, in the limit's test, while the rounds run: twice the
/// tail the switch allows, so that no writer on any host closes it.
const RECEIVER_READS_BEHIND: u64 = 2 * crate::work::disks::DISK_TAIL;

/// The limit of the rule for a disk's tail as it stands: a machine whose
/// disk the worker it moves to reads more than `DISK_TAIL` behind the pool,
/// as one does that is written faster than it is followed, is never switched
/// straight. The receiver here says it reads [`RECEIVER_READS_BEHIND`] less
/// than it has, so that how fast a loaded host lets the guest write does not
/// matter. The move is called off once its rounds have taken as long as
/// they may, says what the switch waited for, and the machine runs on where
/// it was. The switch's own answer is as it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_written_faster_than_the_worker_it_moves_to_follows_is_called_off_and_says_why() {
    let bench = Bench::up(10, None).await;
    let (moved, moved_disk) = (String::from("mch-l"), String::from("dsk-mch-l"));
    bench.machine(&moved, "worker-0").await;
    let writing = Writing::start(&moved, &moved_disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG).await);
    let receiver = bench.sides[1].directory.join("held.json");
    crate::work::disks::ANSWERS_PUSHED_BEHIND
        .lock()
        .unwrap()
        .insert(receiver.clone(), RECEIVER_READS_BEHIND);
    if let Err(why) = bench.move_to(&moved, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move is refused: {why}"));
    }
    let called_off = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(off) = bench.placed(&moved).and_then(|placed| placed.called_off) {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    crate::work::disks::ANSWERS_PUSHED_BEHIND
        .lock()
        .unwrap()
        .remove(&receiver);
    let Ok(called_off) = called_off else {
        bench.fail(&format!(
            "the move is not called off: {:?}",
            bench.placed(&moved)
        ));
    };
    let why = called_off.why;
    let waited = why.strip_prefix("the switch waited ").and_then(|rest| {
        rest.split_once(
            " s, as long as a move's rounds may take, and was still not ready: disk dsk-mch-l ",
        )
    });
    // What follows the disk's name is the disk's own waiting reason, in
    // whichever of its words a loaded host gives: not followed there (yet,
    // or for why), read there behind the pool, not yet in the pool.
    assert!(
        waited.is_some_and(|(seconds, disk)| seconds.parse::<u64>().is_ok()
            && (disk.starts_with("is not followed there")
                || disk.starts_with("is read there ")
                || disk.starts_with("has "))),
        "the move says what the switch waited for: {why}"
    );
    bench
        .until_on(&moved, "worker-0", model::Phase::Running)
        .await;
    let _ = writing.end();
    bench.down().await;
}

mod slowed {
    use std::future::Future;

    use tokio::sync::watch;
    use virtax_cluster::Usage;

    use crate::cluster::{Placement, Unbrought, Unswitched};
    use crate::names::{MachineId, NodeName};
    use crate::state::{AnyLayer, Change, Placed, Refused, State, Stretch, Switch};

    use super::*;

    /// A worker's real view of the cluster, whose every pass is held a while
    /// after it takes the state it decides from, as a busy worker's pass is (one
    /// with many machines, on a loaded host): a change of the record, a switch
    /// among them, can land while the pass decides from a state from before it.
    /// The worker's program sees no other difference. One pass is held
    /// until the bench lets it go, when it arms the worker's [`Hold`].
    pub(super) struct Slowed(
        pub(super) Arc<Real>,
        pub(super) Duration,
        pub(super) Arc<Hold>,
        pub(super) Arc<Holds>,
    );

    /// A hold of one pass of a worker, after it took the state it decides
    /// from: armed, the next pass waits until the bench lets it go, or
    /// [`PATIENCE`] has passed.
    #[derive(Default)]
    pub(super) struct Hold(Mutex<Option<Held>>);

    /// One armed hold: whether a pass reached it, and its release.
    #[derive(Clone, Default)]
    pub(super) struct Held {
        pub(super) reached: CancellationToken,
        pub(super) released: CancellationToken,
    }

    /// Every worker's hold, by name, and whether the next switch arms the
    /// hold of the worker it goes to: how many switches were agreed while a
    /// pass of that worker was held, after it took its state.
    #[derive(Default)]
    pub(super) struct Holds {
        by: Mutex<BTreeMap<String, Arc<Hold>>>,
        pub(super) armed: std::sync::atomic::AtomicBool,
        pub(super) over: std::sync::atomic::AtomicUsize,
    }

    impl Holds {
        /// The hold of worker `name`.
        pub(super) fn of(&self, name: &str) -> Arc<Hold> {
            Arc::clone(self.by.lock().unwrap().entry(name.to_owned()).or_default())
        }

        /// Proposes `switch` through `switching`: when armed, once a pass of
        /// the worker it goes to has taken its state and is held there, and
        /// that pass is let go only once the switch is answered.
        async fn around<T, E>(
            &self,
            switch: &Switch,
            switching: impl Future<Output = Result<T, E>>,
        ) -> Result<T, E> {
            if !self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return switching.await;
            }
            let held = self.of(&switch.to.0).arm();
            let reached = tokio::time::timeout(Duration::from_secs(2), held.reached.cancelled())
                .await
                .is_ok();
            let answered = switching.await;
            let over = reached && answered.is_ok();
            if over {
                self.over.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            // Let go once the worker it goes to has answered what it was
            // ordered for the switch, and before it is ordered to take the
            // volume up: the pass then decides with nothing of the volume
            // waiting on its storage server.
            tokio::time::sleep(HELD_PAST_THE_SWITCH).await;
            held.released.cancel();
            tracing::info!(machine = %switch.machine, to = %switch.to, reached, over, "a switch was answered while a pass of the worker it goes to was held");
            answered
        }
    }

    impl Hold {
        /// Arms the hold for the worker's next pass.
        pub(super) fn arm(&self) -> Held {
            let held = Held::default();
            *self.0.lock().unwrap() = Some(held.clone());
            held
        }

        /// Holds this pass if the hold is armed, and disarms it.
        async fn pass(&self) -> bool {
            let Some(held) = self.0.lock().unwrap().take() else {
                return false;
            };
            held.reached.cancel();
            let _ = tokio::time::timeout(PATIENCE, held.released.cancelled()).await;
            true
        }
    }

    impl crate::cluster::Cluster for Slowed {
        fn node(&self) -> &NodeName {
            self.0.node()
        }

        fn seen_agreed(&self) -> impl std::future::Future<Output = bool> + Send {
            self.0.seen_agreed()
        }

        fn cut_at_marker(
            &self,
        ) -> impl std::future::Future<Output = Option<crate::cluster::Cut>> + Send {
            self.0.cut_at_marker()
        }

        fn state(&self) -> Arc<State> {
            self.0.state()
        }

        fn granted_at(&self, on: &crate::names::PoolVolumeName, at: u64) -> Option<AnyLayer> {
            self.0.granted_at(on, at)
        }

        fn held_for_deletes(&self, held: std::sync::Arc<std::sync::Mutex<crate::state::Places>>) {
            self.0.held_for_deletes(held)
        }

        fn granted_to(&self, layer: &AnyLayer) -> Vec<crate::state::Placed> {
            self.0.granted_to(layer)
        }

        fn held_here(&self, layer: &AnyLayer) -> Vec<(crate::names::PoolVolumeName, u64)> {
            self.0.held_here(layer)
        }

        fn states_ended_here(&self) -> Vec<crate::names::PointId> {
            self.0.states_ended_here()
        }

        fn memory_ended_here(&self) -> Vec<crate::names::MemoryLayerName> {
            self.0.memory_ended_here()
        }

        fn refers_to(&self, layer: &AnyLayer) -> bool {
            self.0.refers_to(layer)
        }

        fn rules(&self) -> u32 {
            self.0.rules()
        }

        fn unnamed(
            &self,
            layer: &crate::names::LayerName,
            named: &[(crate::names::PoolVolumeName, u64)],
        ) -> Vec<(crate::names::PoolVolumeName, u64)> {
            self.0.unnamed(layer, named)
        }

        fn agreed(&self) -> Arc<State> {
            self.0.agreed()
        }

        fn caught_up(&self) -> impl Future<Output = ()> + Send {
            self.0.caught_up()
        }

        fn follows(&self) -> impl Future<Output = ()> + Send {
            self.0.follows()
        }

        fn own_report_pending(&self, thing: &AnyLayer) -> bool {
            self.0.own_report_pending(thing)
        }

        fn follows_now(&self) -> bool {
            self.0.follows_now()
        }

        fn agreed_reports(&self) -> (u64, u64) {
            self.0.agreed_reports()
        }

        async fn reports_settled(&self, by: std::time::Instant) -> bool {
            self.0.reports_settled(by).await
        }

        fn memory_layer(
            &self,
            layer: &crate::names::MemoryLayerName,
        ) -> Option<crate::cluster::MemoryFacts> {
            self.0.memory_layer(layer)
        }

        fn point_facts(&self, point: &crate::names::PointId) -> Option<crate::cluster::PointFacts> {
            self.0.point_facts(point)
        }

        fn placed_where(
            &self,
            id: &crate::names::MachineId,
        ) -> Option<(Option<NodeName>, crate::state::Phase)> {
            self.0.placed_where(id)
        }

        fn changes(&self) -> watch::Receiver<u64> {
            self.0.changes()
        }

        fn position(&self) -> u64 {
            self.0.position()
        }

        fn generation(&self) -> u64 {
            self.0.generation()
        }

        fn register(&self, change: Change) {
            self.0.register(change)
        }

        fn image_as_agreed(
            &self,
            disk: &crate::names::VolumeName,
            digest: &crate::names::ImageDigest,
        ) -> crate::cluster::ImageAgreed {
            self.0.image_as_agreed(disk, digest)
        }

        fn decide(&self, change: Change) -> impl Future<Output = Result<(), String>> + Send {
            self.0.decide(change)
        }

        fn pinned_here(&self) -> std::collections::BTreeSet<AnyLayer> {
            self.0.pinned_here()
        }

        fn held(&self) -> Option<String> {
            self.0.held()
        }

        fn decide_placing(
            &self,
            change: Change,
            machine: &MachineId,
        ) -> impl Future<Output = (Result<(), String>, Option<Placement>)> + Send {
            self.0.decide_placing(change, machine)
        }

        async fn switch(&self, switch: Switch, by: std::time::Instant) -> Result<u64, Unswitched> {
            let shown = switch.clone();
            self.3.around(&shown, self.0.switch(switch, by)).await
        }

        fn grant(&self, layer: &AnyLayer) -> impl Future<Output = Result<Placed, Refused>> + Send {
            self.0.grant(layer)
        }

        fn lend(
            &self,
            layer: &AnyLayer,
            count: u32,
            returns: u32,
        ) -> impl Future<Output = Vec<Placed>> + Send {
            self.0.lend(layer, count, returns)
        }

        fn pool_room(&self) -> impl Future<Output = Option<(u64, u64)>> + Send {
            self.0.pool_room()
        }

        fn usage(&self, usage: Usage) -> impl Future<Output = ()> + Send {
            self.0.usage(usage)
        }

        fn sizes(&self, sizes: std::collections::BTreeMap<String, u64>) {
            self.0.sizes(sizes)
        }

        fn no_piece(&self) -> Option<String> {
            self.0.no_piece()
        }

        fn room(&self) -> impl Future<Output = Result<(), String>> + Send {
            self.0.room()
        }

        fn draining(&self) -> bool {
            self.0.draining()
        }

        fn granted(&self) -> crate::state::Places {
            self.0.granted()
        }

        fn give_back(&self, piece: Stretch) -> impl Future<Output = Result<(), String>> + Send {
            self.0.give_back(piece)
        }

        fn routes(&self, tap: &dyn Fn(&str, &str) -> String) -> Option<virtax_network::Routes> {
            self.0.routes(tap)
        }

        fn connected(&self) -> crate::speaker::Told {
            self.0.connected()
        }

        fn directory(&self) -> crate::dns::Directory {
            self.0.directory()
        }

        fn placed_at(&self, address: &str) -> Option<virtax_cluster::proto::Placed> {
            self.0.placed_at(address)
        }

        fn secret(&self, store: &str, name: &str) -> Option<Vec<u8>> {
            self.0.secret(store, name)
        }

        fn worker_at(&self, worker: &NodeName) -> Option<std::net::Ipv4Addr> {
            self.0.worker_at(worker)
        }

        fn peer(&self, worker: &NodeName) -> Option<crate::peers::Client> {
            self.0.peer(worker)
        }

        fn runs_there(
            &self,
            worker: &NodeName,
            machine: &MachineId,
        ) -> impl Future<Output = Option<bool>> + Send {
            self.0.runs_there(worker, machine)
        }

        fn bring_back(
            &self,
            machine: &MachineId,
            to: &NodeName,
        ) -> impl Future<Output = Result<(), Unbrought>> + Send {
            self.0.bring_back(machine, to)
        }

        fn triggered(
            &self,
            of: &crate::triggers::Subject,
            through: u64,
        ) -> impl Future<Output = Option<crate::triggers::Triggered>> + Send {
            self.0.triggered(of, through)
        }

        async fn keep_triggers(
            &self,
            through: u64,
            relevant: &(dyn Fn(&crate::triggers::Subject) -> bool + Sync),
        ) {
            self.0.keep_triggers(through, relevant).await;
            if !self.2.pass().await {
                tokio::time::sleep(self.1).await;
            }
        }
    }
}

/// The bench's view forwards every method of a worker's view of the cluster
/// to the real one: a method it left out would take the trait's default, and
/// the worker under the bench would decide from that instead, unseen, as a
/// view on a tree whose trait has such a method would.
#[test]
fn the_bench_s_view_forwards_every_method_of_the_cluster() {
    fn methods(source: &str, from: &str, indent: &str) -> Vec<String> {
        let start = source.find(from).expect("the block is there");
        let body = &source[start..];
        let mut depth = 0usize;
        let mut end = body.len();
        for (at, character) in body.char_indices() {
            match character {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = at;
                        break;
                    }
                }
                _ => {}
            }
        }
        body[..end]
            .lines()
            .filter_map(|line| {
                let line = line.strip_prefix(indent)?;
                let line = line.strip_prefix("async ").unwrap_or(line);
                let name = line.strip_prefix("fn ")?;
                Some(name.split(['(', '<']).next()?.to_owned())
            })
            .collect()
    }
    let trait_methods = methods(
        include_str!("../../cluster.rs"),
        "pub trait Cluster",
        "    ",
    );
    let forwarded = methods(
        include_str!("two_workers.rs"),
        "impl crate::cluster::Cluster for Slowed",
        "        ",
    );
    assert!(!trait_methods.is_empty(), "the trait's methods are read");
    let missing: Vec<&String> = trait_methods
        .iter()
        .filter(|method| !forwarded.contains(method))
        .collect();
    assert!(
        missing.is_empty(),
        "the bench's view does not forward {missing:?}"
    );
}

/// From the tenth rules, with real storage servers and the cluster's own
/// record: a running machine's disk made "empty" is made over a base that
/// holds something (a made disk is formatted), so no storage server says it
/// holds nothing, and the record keeps it in the chain while the guest writes
/// and the machine moves to the other worker and back; every read is the
/// same, and the record holds what the pool does after every step.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_tenth_rules_a_running_disk_keeps_a_base_that_holds_something_as_it_moves() {
    let bench = Bench::up(3, None).await;
    assert!(
        virtax_cluster::rules_of(&bench.agreed()) >= 10,
        "the bench starts at the tenth rules"
    );
    let machine = "mch-e";
    let disk = format!("dsk-{machine}");
    let base = format!("{disk}-base");
    bench.machine(machine, "worker-0").await;
    assert!(
        bench.layers_of(&disk).contains(&base),
        "{:?}",
        bench.layers_of(&disk)
    );
    let serves = bench.serves();
    let writing = Writing::start(machine, &disk, &serves);
    bench.ok("the first writes", writing.until_written(LEG).await);
    bench.ok("the first read back", writing.read_back().await);
    bench.check("the first writes", &[]);
    let mut on = "worker-0";
    for n in 0..2 {
        let to = if on == "worker-0" {
            "worker-1"
        } else {
            "worker-0"
        };
        writing.moving(true);
        if let Err(why) = bench.move_to(machine, to, Hold::Generous).await {
            bench.fail(&format!("move {n} to {to} is refused: {why}"));
        }
        bench.until_on(machine, to, model::Phase::Running).await;
        writing.moving(false);
        on = to;
        let step = format!("move {n} to {to} at the tenth rules");
        bench.check(&step, &[&disk]);
        bench.ok(
            &format!("the writes after {step}"),
            writing.until_written(LEG).await,
        );
        bench.ok(
            &format!("the read back after {step}"),
            writing.read_back().await,
        );
        assert!(
            bench.layers_of(&disk).contains(&base),
            "a base that holds something stays in the chain after {step}: {:?}",
            bench.layers_of(&disk)
        );
    }
    let said = writing.end();
    tracing::info!(sessions = ?said.sessions, answered = said.answered, "the writes at the tenth rules are done");
    bench.down().await;
}

/// The slots of `holds`, a disk's slots as read, that hold an older write
/// than the last one each was given up to write `through`: (slot, the write
/// it was given last, the write it holds).
fn older_than(holds: &[u64], through: u64) -> Vec<(u64, u64, u64)> {
    holds
        .iter()
        .zip(0u64..)
        .filter(|(_, slot)| *slot <= through)
        .filter_map(|(held, slot)| {
            let last = slot + (through - slot) / guest::SLOTS * guest::SLOTS;
            (*held < last).then_some((slot, last, *held))
        })
        .collect()
}

impl Bench {
    /// Asks a capture of `machine`, on its boot disk, as point `point`.
    async fn capture(&self, machine: &str, point: &str) {
        self.propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: point.into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: String::from("boot"),
                    disk: format!("{point}-boot"),
                    live: format!("{point}-after"),
                }],
            },
        ))
        .await;
    }

    /// Waits until `point` is ready.
    async fn until_ready(&self, point: &str) {
        let ready = tokio::time::timeout(PATIENCE, async {
            while !self
                .agreed()
                .table::<virtax_cluster::state::Points>()
                .get(&String::from(point))
                .is_some_and(|found| found.ready)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if ready.is_err() {
            self.fail(&format!("{point} is not ready in time"));
        }
    }

    /// Checks that the bench runs at the rules `applies` gives it: the
    /// control node's newest, or this build's.
    fn at_rules(&self, applies: Option<cluster::Applies>) {
        assert_eq!(
            virtax_cluster::rules_of(&self.agreed()),
            applies.map_or(virtax_cluster::APPLIES.to, |applies| applies.to),
            "the bench is at the rules its control node applies"
        );
    }

    /// Waits until one of `points` is ready, and says which: the first ready
    /// when several are.
    async fn until_one_ready(&self, points: &[&str]) -> String {
        let ready = tokio::time::timeout(PATIENCE, async {
            loop {
                let agreed = self.agreed();
                let table = agreed.table::<virtax_cluster::state::Points>();
                if let Some(found) = points.iter().find(|point| {
                    table
                        .get(&String::from(**point))
                        .is_some_and(|found| found.ready)
                }) {
                    return String::from(*found);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        ready.unwrap_or_else(|_| self.fail(&format!("none of {points:?} is ready in time")))
    }

    /// What each slot of `point`'s boot disk holds: read through a disk
    /// copied from it, booted by a machine of its own on worker-0.
    async fn point_holds(&self, point: &str) -> Vec<u64> {
        let copy = format!("{point}-copy");
        self.propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
            id: copy.clone(),
            disk: format!("{point}-boot"),
            live: format!("{copy}-live"),
            ..Default::default()
        }))
        .await;
        let machine = format!("mch-{copy}");
        self.propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: machine.clone(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Efi(model::FromEfi {
                        architecture: None,
                        disk: copy.clone(),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 64 << 20,
                            most: None,
                        }),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: "worker-0".into(),
            },
        ))
        .await;
        self.until_on(&machine, "worker-0", model::Phase::Running)
            .await;
        let side = self.serves()[0].clone();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let _entered = runtime.enter();
            let number = attach(&runtime, &side, &copy);
            let socket = virtax_storage::vhost_socket(&side.blocks, &copy.as_str().into());
            let mut guest = Guest::new();
            let session = guest.connect(&socket);
            let holds = guest.holds(&session);
            guest.disconnect(session);
            detach(&runtime, &side, &copy, number);
            holds
        })
        .await
        .expect("the copy is read")
    }
}

/// A point's disks are frozen only while its machine is held still for it:
/// a capture refused at its hold (as the host's module refuses a freeze of a
/// region with as many layers as a region may have) and tried again leaves
/// the disk as the guest writes it between the tries, though the state names
/// its next live layer since the ask, and the point's disk holds what the
/// disk held when its machine was held still for the try that went through.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_tried_again_has_its_disk_frozen_only_while_its_machine_is_held_still() {
    for applies in AT_BOTH_RULES {
        a_capture_tried_again_has_its_disk_frozen_only_while_its_machine_is_held_still_at(applies)
            .await;
    }
}

/// [`a_capture_tried_again_has_its_disk_frozen_only_while_its_machine_is_held_still`] at the rules `applies` gives the bench.
async fn a_capture_tried_again_has_its_disk_frozen_only_while_its_machine_is_held_still_at(
    applies: Option<cluster::Applies>,
) {
    let bench = Bench::up(15, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-r", "dsk-mch-r");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let refusing = &bench.sides[0].memories.refusing_freezes;
    refusing.store(true, std::sync::atomic::Ordering::SeqCst);
    bench.capture(machine, "pnt-r").await;
    let refused = tokio::time::timeout(PATIENCE, async {
        while crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Capture)
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if refused.is_err() {
        bench.fail("the capture is not said refused");
    }
    bench.ok(
        "the writes between the tries",
        writing.until_written(LEG / 4).await,
    );
    let through = writing.answered() - u64::from(guest::DEPTH) - 1;
    refusing.store(false, std::sync::atomic::Ordering::SeqCst);
    bench.until_ready("pnt-r").await;
    let holds = bench.point_holds("pnt-r").await;
    let older = older_than(&holds, through);
    let _ = writing.end();
    if !older.is_empty() {
        bench.fail(&format!(
            "{} slots of the point's disk hold less than the disk held when its machine was held still, through write {through} (slot, written, held): {:?}",
            older.len(),
            &older[..older.len().min(10)]
        ));
    }
    bench.down().await;
}

/// A point's disks are frozen only while its machine is held still for it:
/// a machine asked to move in the same pass as a capture of it is captured
/// where it runs, held still for the point, before it moves, and no move's
/// freeze ends the point's disk first: the worker it moves to never takes
/// the point.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_moved_while_a_capture_waits_is_held_still_for_the_point_where_it_runs_first() {
    for applies in AT_BOTH_RULES {
        a_machine_moved_while_a_capture_waits_is_held_still_for_the_point_where_it_runs_first_at(
            applies,
        )
        .await;
    }
}

/// [`a_machine_moved_while_a_capture_waits_is_held_still_for_the_point_where_it_runs_first`] at the rules `applies` gives the bench.
async fn a_machine_moved_while_a_capture_waits_is_held_still_for_the_point_where_it_runs_first_at(
    applies: Option<cluster::Applies>,
) {
    let bench = Bench::up(16, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-m", "dsk-mch-m");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let held = bench.sides[0].hold.arm();
    if tokio::time::timeout(PATIENCE, held.reached.cancelled())
        .await
        .is_err()
    {
        bench.fail("no pass of worker-0 took its state");
    }
    bench.capture(machine, "pnt-m").await;
    if let Err(why) = bench.move_to(machine, "worker-1", Hold::Generous).await {
        bench.fail(&format!("the move is refused: {why}"));
    }
    let through = writing.answered() - u64::from(guest::DEPTH) - 1;
    held.released.cancel();
    bench.ok(
        "the writes after the asks",
        writing.until_written(LEG / 4).await,
    );
    bench.until_ready("pnt-m").await;
    bench
        .until_on(machine, "worker-1", model::Phase::Running)
        .await;
    let taken_by: Vec<String> = bench
        .journal
        .shown()
        .into_iter()
        .filter(|shown| shown.contains("Taken(") && shown.contains("\"pnt-m\""))
        .collect();
    if !taken_by
        .iter()
        .all(|shown| shown.contains("by: \"worker-0\""))
        || taken_by.is_empty()
    {
        bench.fail(&format!(
            "the point is taken where its machine ran when it was asked, before the move: {taken_by:?}"
        ));
    }
    let holds = bench.point_holds("pnt-m").await;
    let older = older_than(&holds, through);
    let _ = writing.end();
    if !older.is_empty() {
        bench.fail(&format!(
            "{} slots of the point's disk hold less than the disk held when its machine was held still, through write {through} (slot, written, held): {:?}",
            older.len(),
            &older[..older.len().min(10)]
        ));
    }
    bench.down().await;
}

impl Bench {
    /// Waits until `machine`'s worker says a capture of it is tried again.
    async fn until_capture_waits(&self, machine: &str) {
        let said = tokio::time::timeout(PATIENCE, async {
            while crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Capture)
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if said.is_err() {
            self.fail("the capture is not said refused");
        }
    }

    /// Fails unless every slot of `point`'s boot disk holds at least the last
    /// write each was given through write `through`.
    async fn holds_through(&self, point: &str, through: u64) {
        let older = older_than(&self.point_holds(point).await, through);
        if !older.is_empty() {
            self.fail(&format!(
                "{} slots of {point}'s disk hold less than the disk held when its machine was held still for it, through write {through} (slot, written, held): {:?}",
                older.len(),
                &older[..older.len().min(10)]
            ));
        }
    }
}

/// Nothing but a point's own hold freezes the layer it names as a disk's
/// top: two captures of one machine asked back to back, each held still on
/// its own, the second while the guest has written since the first. Each
/// point's disk holds what the disk held when its machine was held still for
/// that point.
#[tokio::test(flavor = "multi_thread")]
async fn two_points_waiting_on_one_machine_each_have_their_top_frozen_by_their_own_hold() {
    for applies in AT_BOTH_RULES {
        two_points_waiting(11, applies, "pnt-two-a", "pnt-two-b").await;
    }
}

/// As [`two_points_waiting_on_one_machine_each_have_their_top_frozen_by_their_own_hold`],
/// the point asked first named after the one asked second: each is held
/// still for in the order they were asked.
#[tokio::test(flavor = "multi_thread")]
async fn two_points_waiting_on_one_machine_are_held_still_for_in_the_order_they_were_asked() {
    for applies in AT_BOTH_RULES {
        two_points_waiting(5, applies, "pnt-two-d", "pnt-two-c").await;
    }
}

async fn two_points_waiting(
    place: u8,
    applies: Option<cluster::Applies>,
    first_point: &str,
    second_point: &str,
) {
    two_points_waiting_raised(place, applies, false, first_point, second_point).await;
}

/// [`two_points_waiting`], with the cluster raised to this build's rules
/// once both points are asked and before either is held still for, when
/// `raised`.
async fn two_points_waiting_raised(
    place: u8,
    applies: Option<cluster::Applies>,
    raised: bool,
    first_point: &str,
    second_point: &str,
) {
    let mut bench = Bench::up(place, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-two", "dsk-mch-two");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let memories = bench.sides[0].memories.clone();
    memories
        .refusing_freezes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    bench.capture(machine, first_point).await;
    bench.until_capture_waits(machine).await;
    bench.capture(machine, second_point).await;
    if raised {
        bench.restart_control().await;
        bench.raise(virtax_cluster::APPLIES.to).await;
        bench.at_rules(None);
        bench.until_capture_waits(machine).await;
    }
    bench.ok(
        "the writes before the first hold",
        writing.until_written(LEG / 4).await,
    );
    let first = writing.answered() - u64::from(guest::DEPTH) - 1;
    memories
        .let_through
        .store(1, std::sync::atomic::Ordering::SeqCst);
    // Before the tenth rules the record names each point's top as it is
    // asked, and the points are held still for in that order. From them it
    // names none until the point is taken: either may go first, and each
    // point's top is what its own hold froze.
    let taken_first = bench.until_one_ready(&[first_point, second_point]).await;
    if applies.is_some_and(|applies| applies.to < 10) && taken_first != first_point {
        bench.fail(&format!(
            "before the tenth rules {first_point}, asked first, is held still for first: {taken_first} was"
        ));
    }
    let taken_second = match taken_first == first_point {
        true => second_point,
        false => first_point,
    };
    bench.ok(
        "the writes between the two holds",
        writing.until_written(LEG / 4).await,
    );
    let second = writing.answered() - u64::from(guest::DEPTH) - 1;
    memories
        .refusing_freezes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    bench.until_ready(taken_second).await;
    let _ = writing.end();
    bench.holds_through(&taken_first, first).await;
    bench.holds_through(taken_second, second).await;
    bench.down().await;
}

/// Two points asked before the raise to the tenth rules and still waiting
/// once it is agreed: each names the top the record froze at its ask, so the
/// first point's hold, at the tenth rules, is cut at the second's top to one
/// step. That step is frozen as before, not asked whether the disk was
/// written, and the first point's top is the layer it froze. Each point's
/// disk holds what the disk held when its machine was held still for it.
#[tokio::test(flavor = "multi_thread")]
async fn two_points_asked_before_the_raise_are_each_held_still_for_after_it() {
    two_points_waiting_raised(
        0,
        Some(cluster::Applies { from: 5, to: 9 }),
        true,
        "pnt-raise-a",
        "pnt-raise-b",
    )
    .await;
}

/// Nothing but a point's own hold freezes the layer it names as a disk's
/// top: two captures waiting on one machine, the first refused at its hold
/// (its disk left as it was) and the second let through in the same pass,
/// are held still for in turn: the second never freezes the first's top
/// before the first's own hold. Each point's disk holds what the disk held
/// when its machine was held still for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_refused_at_its_hold_has_its_top_frozen_by_its_own_hold_and_no_later_one() {
    for applies in AT_BOTH_RULES {
        a_point_refused_at_its_hold_has_its_top_frozen_by_its_own_hold_and_no_later_one_at(applies)
            .await;
    }
}

/// [`a_point_refused_at_its_hold_has_its_top_frozen_by_its_own_hold_and_no_later_one`] at the rules `applies` gives the bench.
async fn a_point_refused_at_its_hold_has_its_top_frozen_by_its_own_hold_and_no_later_one_at(
    applies: Option<cluster::Applies>,
) {
    let bench = Bench::up(9, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-turn", "dsk-mch-turn");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let memories = &bench.sides[0].memories;
    memories
        .refusing_freezes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    bench.capture(machine, "pnt-turn-a").await;
    bench.until_capture_waits(machine).await;
    bench.capture(machine, "pnt-turn-b").await;
    let real = Arc::clone(&bench.sides[0].real);
    let seen = tokio::time::timeout(PATIENCE, async {
        while !real
            .state()
            .points
            .contains_key(&PointId::from("pnt-turn-b"))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if seen.is_err() {
        bench.fail("worker-0's view does not have the second capture");
    }
    let before_the_first = writing.answered() - u64::from(guest::DEPTH) - 1;
    // The next pass's two holds: the first refused, the second let through.
    memories.next_freezes.lock().unwrap().extend([false, true]);
    let drained = tokio::time::timeout(PATIENCE, async {
        while !memories.next_freezes.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if drained.is_err() {
        bench.fail("the two holds are not tried");
    }
    bench.ok(
        "the writes before the second point's own hold",
        writing.until_written(LEG / 4).await,
    );
    let before_the_second = writing.answered() - u64::from(guest::DEPTH) - 1;
    memories
        .refusing_freezes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    bench.until_ready("pnt-turn-a").await;
    bench.until_ready("pnt-turn-b").await;
    let _ = writing.end();
    let taken: Vec<String> = bench
        .journal
        .shown()
        .into_iter()
        .filter(|shown| shown.contains("Taken("))
        .filter_map(|shown| {
            ["pnt-turn-a", "pnt-turn-b"]
                .into_iter()
                .find(|point| shown.contains(&format!("\"{point}\"")))
                .map(String::from)
        })
        .collect();
    if taken.first().map(String::as_str) != Some("pnt-turn-a") {
        bench.fail(&format!(
            "the point asked first is held still for first: taken in the order {taken:?}"
        ));
    }
    bench.holds_through("pnt-turn-a", before_the_first).await;
    bench.holds_through("pnt-turn-b", before_the_second).await;
    bench.down().await;
}

/// A point's disks are frozen only while its machine is held still for it:
/// a capture asked while a pass of the worker is under way, after the pass
/// took its state and while nothing else of the machine is under way (its
/// last reconcile changed nothing, and the pass hands it no work), leaves
/// the disk as the guest writes it at that pass's end, though the newer
/// state names its next live layer. The point's disk holds what the disk
/// held when its machine was held still for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_capture_asked_during_a_quiet_pass_has_its_disk_frozen_only_while_its_machine_is_held_still()
 {
    for applies in AT_BOTH_RULES {
        a_capture_asked_during_a_quiet_pass_has_its_disk_frozen_only_while_its_machine_is_held_still_at(applies).await;
    }
}

/// [`a_capture_asked_during_a_quiet_pass_has_its_disk_frozen_only_while_its_machine_is_held_still`] at the rules `applies` gives the bench.
async fn a_capture_asked_during_a_quiet_pass_has_its_disk_frozen_only_while_its_machine_is_held_still_at(
    applies: Option<cluster::Applies>,
) {
    let bench = Bench::up(13, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-q", "dsk-mch-q");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    // Nothing of the machine changes the view while it is quiet: no write,
    // so no push of its live layer is told.
    writing.pause(true);
    let real = Arc::clone(&bench.sides[0].real);
    let still = tokio::time::timeout(PATIENCE, async {
        let mut seen = real.generation();
        let mut since = std::time::Instant::now();
        while since.elapsed() < Duration::from_millis(500) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let now = real.generation();
            if now != seen {
                (seen, since) = (now, std::time::Instant::now());
            }
        }
    })
    .await;
    if still.is_err() {
        bench.fail("worker-0's view does not stand still");
    }
    let hold = Arc::clone(&bench.sides[0].hold);
    let reached = |held: &slowed::Held| {
        let reached = held.reached.clone();
        async move {
            tokio::time::timeout(PATIENCE, reached.cancelled())
                .await
                .is_ok()
        }
    };
    // A change of the machine: the pass after it hands the machine a
    // reconcile, which changes nothing, so the machine is quiet in the pass
    // that follows.
    let changed = hold.arm();
    bench
        .propose(cluster::change::Change::UpdateMachine(
            cluster::UpdateMachine {
                machine: machine.into(),
                described: Some(model::Described {
                    name: Some(String::from("quiet")),
                    ..Default::default()
                }),
            },
        ))
        .await;
    if !reached(&changed).await {
        bench.fail("no pass of worker-0 took the change");
    }
    let quiet = hold.arm();
    changed.released.cancel();
    if !reached(&quiet).await {
        bench.fail("no next pass of worker-0 took its state");
    }
    bench.capture(machine, "pnt-q").await;
    let seen = tokio::time::timeout(PATIENCE, async {
        while !real.state().points.contains_key(&PointId::from("pnt-q")) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if seen.is_err() {
        bench.fail("worker-0's view does not have the capture");
    }
    let before_the_hold = hold.arm();
    quiet.released.cancel();
    if !reached(&before_the_hold).await {
        bench.fail("no pass of worker-0 took the capture");
    }
    writing.pause(false);
    bench.ok(
        "the writes before the capture's hold",
        writing.until_written(LEG / 4).await,
    );
    let through = writing.answered() - u64::from(guest::DEPTH) - 1;
    before_the_hold.released.cancel();
    bench.until_ready("pnt-q").await;
    let holds = bench.point_holds("pnt-q").await;
    let older = older_than(&holds, through);
    let _ = writing.end();
    if !older.is_empty() {
        bench.fail(&format!(
            "{} slots of the point's disk hold less than the disk held when its machine was held still, through write {through} (slot, written, held): {:?}",
            older.len(),
            &older[..older.len().min(10)]
        ));
    }
    bench.down().await;
}

/// A capture held back as a point asked before it is held still for first
/// is not a failure: when the two are tried in the wrong order, the later
/// one is not tried, the earlier one is held still for in the same pass, and
/// the later one in the next. Both are taken, each disk holding what it held
/// when its machine was held still for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_tried_before_one_asked_before_it_waits_for_it_and_both_are_taken() {
    let bench = Bench::up(7, None).await;
    let (machine, disk) = ("mch-mis", "dsk-mch-mis");
    bench.machine(machine, "worker-0").await;
    super::super::lock(&super::super::MISORDERED).insert(MachineId::from(machine));
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    let memories = &bench.sides[0].memories;
    memories
        .refusing_freezes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    bench.capture(machine, "pnt-mis-a").await;
    bench.until_capture_waits(machine).await;
    bench.capture(machine, "pnt-mis-b").await;
    bench.ok(
        "the writes before the holds",
        writing.until_written(LEG / 4).await,
    );
    let through = writing.answered() - u64::from(guest::DEPTH) - 1;
    memories
        .refusing_freezes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    bench.until_ready("pnt-mis-a").await;
    bench.until_ready("pnt-mis-b").await;
    let _ = writing.end();
    bench.holds_through("pnt-mis-a", through).await;
    bench.holds_through("pnt-mis-b", through).await;
    super::super::lock(&super::super::MISORDERED).remove(&MachineId::from(machine));
    bench.down().await;
}

impl Bench {
    /// Stops side `side`'s storage server, as a crash or a restart takes it
    /// away: every conversation with it ends.
    async fn stop_storage(&mut self, side: usize) {
        if let Some(serving) = self.sides[side].storage.take() {
            serving.stop.cancel();
            let _ = serving.served.await;
        }
    }

    /// Takes away side `side`'s own copy of disk layer `layer`, as a lost
    /// local disk does: what of it was pushed is in the pool still.
    fn lose_copy(&self, side: usize, layer: &str) {
        let copy = self.sides[side]
            .directory
            .join("local")
            .join("layers")
            .join(layer);
        std::fs::remove_dir_all(&copy)
            .unwrap_or_else(|why| panic!("the copy {} is taken away: {why}", copy.display()));
    }

    /// Starts side `side`'s storage server again, on what it kept.
    fn start_storage(&mut self, side: usize) {
        let side = &mut self.sides[side];
        side.storage = Some(serve_storage(&side.directory, &side.memories, &self.stop));
    }
}

/// A running machine whose disk its storage server cannot open once it
/// started again (as in issue 2017: two captures asked while it was away,
/// and the copy of the layer it was writing gone, so it cannot go on in it;
/// the captures are refused, "volume ... is not warm here") is never stuck:
/// a stop by force lets its disk go as it is (the storage server makes whole
/// what it wrote and does not ask for a layer no server made), the machine
/// is said stopped once it has, as every stopped machine is, the record has
/// the disk let go, and the points asked of it fail, as points of a machine
/// that stopped before their state was kept. Then the operator's order:
/// below the tenth rules, where the record froze the disk ahead of the
/// worker for the captures, the list of layers not whole names the one no
/// server made and it is recorded empty; from the tenth, where a capture
/// waits for the worker's word, none is named. Either way the machine
/// started again opens its disk, and writes and reads it.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_disk_cannot_be_had_back_is_ended_by_a_stop_by_force_and_its_points_fail() {
    for applies in AT_BOTH_RULES {
        a_machine_whose_disk_cannot_be_had_back_is_ended_by_a_stop_by_force_and_its_points_fail_at(
            applies,
        )
        .await;
    }
}

/// [`a_machine_whose_disk_cannot_be_had_back_is_ended_by_a_stop_by_force_and_its_points_fail`] at the rules `applies` gives the bench.
async fn a_machine_whose_disk_cannot_be_had_back_is_ended_by_a_stop_by_force_and_its_points_fail_at(
    applies: Option<cluster::Applies>,
) {
    let mut bench = Bench::up(0, applies).await;
    bench.at_rules(applies);
    let (machine, disk) = ("mch-lost", "dsk-mch-lost");
    bench.machine(machine, "worker-0").await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok("the first writes", writing.until_written(LEG / 4).await);
    bench.stop_storage(0).await;
    bench.lose_copy(0, &format!("{disk}-live"));
    bench.capture(machine, "pnt-lost-a").await;
    bench.capture(machine, "pnt-lost-b").await;
    bench.start_storage(0);
    let stuck = tokio::time::timeout(PATIENCE, async {
        loop {
            let waits =
                crate::waiting::reason(&MachineId::from(machine), crate::waiting::Source::Capture)
                    .unwrap_or_default();
            // Its captures do not go through for its disk, the machine running
            // on: refused by the storage server ("is not warm here") when a
            // capture's first try still has what the server said before it
            // went away; else waiting for the server started again to say
            // what it writes the disk to, which it never does for a disk it
            // cannot open. Which of the two comes first is a matter of time.
            if waits.contains("is not warm here") || waits.contains("has not said what it writes") {
                return waits;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let Ok(stuck) = stuck else {
        bench.fail(&format!(
            "the machine's captures are not refused for its disk, so the case is not tried: {:?}",
            bench.placed(machine)
        ));
    };
    tracing::info!(stuck, "the machine waits for its disk");
    bench
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: machine.into(),
            force: true,
            grace: 0,
        }))
        .await;
    let stopped = tokio::time::timeout(PATIENCE, async {
        while !bench
            .placed(machine)
            .is_some_and(|placed| placed.phase() == model::Phase::Stopped)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if stopped.is_err() {
        bench.fail(&format!(
            "a stop by force does not end the machine whose disk cannot be had back: {:?}",
            bench.placed(machine)
        ));
    }
    let volume = bench
        .agreed()
        .table::<virtax_cluster::state::Volumes>()
        .get(&String::from(disk))
        .cloned();
    assert!(
        volume
            .as_ref()
            .is_some_and(|volume| volume.open.is_none() && volume.held.is_none()),
        "the disk is let go in the record once the machine is stopped: {volume:?}"
    );
    let failed = tokio::time::timeout(PATIENCE, async {
        loop {
            let agreed = bench.agreed();
            let table = agreed.table::<virtax_cluster::state::Points>();
            let why: Vec<Option<String>> = ["pnt-lost-a", "pnt-lost-b"]
                .iter()
                .map(|point| {
                    table
                        .get(&String::from(*point))
                        .and_then(|found| found.failed.clone())
                })
                .collect();
            if why.iter().all(Option::is_some) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let Ok(failed) = failed else {
        bench.fail("the points of the machine stopped are not failed");
    };
    tracing::info!(?failed, "the points failed");
    writing.end_with_its_disk_lost();
    let not_whole = || {
        virtax_cluster::apply::volumes_looked(
            &bench.agreed(),
            Some(&cluster::volumes_request::Of::Disk(disk.into())),
        )
        .into_iter()
        .flat_map(|volume| volume.chain)
        .filter(|layer| !layer.live && !layer.whole && layer.segments == 0)
        .map(|layer| layer.layer)
        .collect::<Vec<String>>()
    };
    let named = not_whole();
    let looked = || {
        virtax_cluster::apply::volumes_looked(
            &bench.agreed(),
            Some(&cluster::volumes_request::Of::Disk(disk.into())),
        )
    };
    if virtax_cluster::rules_of(&bench.agreed()) >= 10 {
        if !named.is_empty() {
            bench.fail(&format!(
                "from the tenth rules a capture waits for the worker's word, so no layer is named that no server made: {:?}",
                looked()
            ));
        }
    } else {
        let [layer] = named.as_slice() else {
            bench.fail(&format!(
                "the operator's list of layers not whole names the one layer no server made: {named:?}; the disk: {:?}",
                looked()
            ));
        };
        tracing::info!(layer, "the layer no server made");
        bench
            .propose(cluster::change::Change::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Empty(layer.clone())),
                ..Default::default()
            }))
            .await;
        assert_eq!(
            not_whole(),
            Vec::<String>::new(),
            "once recorded empty, no layer of the disk is listed as not whole"
        );
    }
    bench
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: machine.into(),
                on: String::new(),
            },
        ))
        .await;
    bench
        .until_on(machine, "worker-0", model::Phase::Running)
        .await;
    let writing = Writing::start(machine, disk, &bench.serves());
    bench.ok(
        "the disk opened again is written",
        writing.until_written(LEG / 4).await,
    );
    bench.ok(
        "the disk opened again holds its writes",
        writing.read_back().await,
    );
    let said = writing.end();
    assert!(
        said.failed.is_empty(),
        "no request on the disk opened again fails"
    );
    bench.down().await;
}

/// Who the record names as `disk`'s holder, and where it has it open.
fn holder_of(bench: &Bench, disk: &str) -> (Option<String>, Option<String>) {
    bench
        .agreed()
        .table::<virtax_cluster::state::Volumes>()
        .get(&disk.to_owned())
        .map(|volume| (volume.held.clone(), volume.open.clone()))
        .unwrap_or_default()
}

/// A machine running here whose disk the record has open here and held by
/// no worker, as a build before left it when the machine's vmm answered late
/// after a restart: the worker started again names itself its holder once,
/// by reporting the phase the machine is in.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_left_held_by_none_is_held_again_by_the_worker_that_finds_its_machine() {
    // A cluster of the tenth rules, whose worker's word that it let a disk go
    // clears the hold of one it still has open, as a build before left it;
    // from the eleventh such a word is not taken while the machine runs there.
    let mut bench = Bench::up(1, Some(cluster::Applies { from: 5, to: 10 })).await;
    let (machine, disk) = ("mch-rh", "dsk-mch-rh");
    bench.machine(machine, "worker-0").await;
    assert_eq!(
        holder_of(&bench, disk),
        (Some("worker-0".to_owned()), Some("worker-0".to_owned())),
        "held and open where it runs"
    );
    let worker = bench.sides[0]
        .shared
        .lock()
        .unwrap()
        .clone()
        .expect("worker-0 runs");
    worker.parts.cluster.register(Change::Dropped {
        volumes: vec![VolumeName::from(disk)],
        by: crate::names::NodeName::from("worker-0"),
    });
    tokio::time::timeout(PATIENCE, async {
        while holder_of(&bench, disk).0.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the record names no holder, as a build before left it");
    drop(worker);
    bench.restart_worker(0).await;
    let held = tokio::time::timeout(PATIENCE, async {
        while holder_of(&bench, disk).0.as_deref() != Some("worker-0") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        held.is_ok(),
        "the worker that finds the machine is named its disk's holder again: {:?}",
        holder_of(&bench, disk)
    );
    assert_eq!(
        bench.placed(machine).map(|placed| placed.phase()),
        Some(model::Phase::Running)
    );
    bench.down().await;
}

/// Plugs `disk` into `machine` as its block `name`.
fn plugging(machine: &str, name: &str, disk: &str) -> cluster::change::Change {
    cluster::change::Change::PlugDevice(cluster::PlugDevice {
        machine: machine.into(),
        device: Some(cluster::NewDevice {
            kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                name: name.into(),
                disk: disk.into(),
                mount_at: None,
            })),
        }),
    })
}

fn unplugging(machine: &str, name: &str) -> cluster::change::Change {
    cluster::change::Change::UnplugDevice(cluster::UnplugDevice {
        machine: machine.into(),
        name: name.into(),
    })
}

/// Waits until `disk` is open on `worker`.
async fn until_open_on(bench: &Bench, disk: &str, worker: &str) {
    let open = tokio::time::timeout(PATIENCE, async {
        while holder_of(bench, disk).1.as_deref() != Some(worker) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        open.is_ok(),
        "{disk} is open on {worker}: {:?}",
        holder_of(bench, disk)
    );
}

/// Waits until worker `side`'s storage server serves `disk`: its worker
/// has taken up the plug, not only the record.
async fn until_served_on(bench: &Bench, side: usize, disk: &str) {
    let volume = VolumeName::from(disk);
    let served = tokio::time::timeout(PATIENCE, async {
        loop {
            let shared = bench.sides[side].shared.lock().unwrap().clone();
            if shared.is_some_and(|shared| {
                shared
                    .parts
                    .link
                    .heard
                    .read(|heard| heard.warm.contains(&volume))
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(served.is_ok(), "{disk} is served on worker-{side}");
}

/// Waits until control's own look lets `disk` go to another machine or be
/// removed: no worker holds it any more.
async fn until_let_go(bench: &Bench, disk: &str, after: &str) {
    let let_go = tokio::time::timeout(PATIENCE, async {
        while virtax_cluster::apply::held_for_another(&bench.agreed(), disk).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        let_go.is_ok(),
        "{disk} is let go after {after}: control's look still finds it held: {:?}",
        virtax_cluster::apply::held_for_another(&bench.agreed(), disk)
    );
}

/// A disk unplugged from a running machine and plugged straight back into
/// it waits for its worker's let-go, and is held there again; unplugged a
/// second time, it is let go again, so that a machine on the other worker
/// is given it and, unplugged from that one, it is removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_unplugged_again_after_it_was_plugged_back_is_let_go_again() {
    let bench = Bench::up(11, None).await;
    bench.machine("mch-a", "worker-0").await;
    bench.machine("mch-c", "worker-1").await;
    bench.disk("dsk-x", DISK).await;
    bench.propose(plugging("mch-a", "data", "dsk-x")).await;
    until_open_on(&bench, "dsk-x", "worker-0").await;
    until_served_on(&bench, 0, "dsk-x").await;
    bench.propose(unplugging("mch-a", "data")).await;
    // Straight back: refused DiskNotLetGo, and tried again, until the
    // worker's let-go is applied.
    bench.propose(plugging("mch-a", "data", "dsk-x")).await;
    until_open_on(&bench, "dsk-x", "worker-0").await;
    until_served_on(&bench, 0, "dsk-x").await;
    assert_eq!(
        holder_of(&bench, "dsk-x").0.as_deref(),
        Some("worker-0"),
        "plugged back, worker-0 holds it again"
    );
    bench.propose(unplugging("mch-a", "data")).await;
    until_let_go(&bench, "dsk-x", "its second unplug").await;
    bench.propose(plugging("mch-c", "data", "dsk-x")).await;
    until_open_on(&bench, "dsk-x", "worker-1").await;
    until_served_on(&bench, 1, "dsk-x").await;
    bench.propose(unplugging("mch-c", "data")).await;
    until_let_go(&bench, "dsk-x", "its unplug from mch-c").await;
    bench
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-x".into(),
        }))
        .await;
    assert!(
        bench
            .agreed()
            .table::<virtax_cluster::state::Disks>()
            .get(&String::from("dsk-x"))
            .is_none(),
        "the disk is removed"
    );
    bench.down().await;
}

/// A disk plugged into a running machine and unplugged before its worker took
/// the plug up was never served there: its worker lets it go all the same,
/// so that a machine on the other worker is given it, and another such disk
/// is removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_unplugged_before_its_worker_served_it_is_let_go() {
    let bench = Bench::up(12, None).await;
    bench.machine("mch-q", "worker-0").await;
    bench.machine("mch-r", "worker-1").await;
    bench.disk("dsk-q", DISK).await;
    bench.disk("dsk-s", DISK).await;
    bench.propose(plugging("mch-q", "data", "dsk-q")).await;
    bench.propose(unplugging("mch-q", "data")).await;
    until_let_go(&bench, "dsk-q", "a plug and an unplug at once").await;
    bench.propose(plugging("mch-r", "data", "dsk-q")).await;
    until_open_on(&bench, "dsk-q", "worker-1").await;
    until_served_on(&bench, 1, "dsk-q").await;
    bench.propose(plugging("mch-q", "more", "dsk-s")).await;
    bench.propose(unplugging("mch-q", "more")).await;
    until_let_go(&bench, "dsk-s", "a plug and an unplug at once").await;
    bench
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-s".into(),
        }))
        .await;
    assert!(
        bench
            .agreed()
            .table::<virtax_cluster::state::Disks>()
            .get(&String::from("dsk-s"))
            .is_none(),
        "the other disk is removed"
    );
    bench.down().await;
}

/// A disk plugged while its worker's storage server is away, so that no
/// warm of it is answered, and unplugged before that server is back: once
/// it is back and has said it has nothing of the disk, the disk is let go.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_whose_warm_was_never_answered_is_let_go_once_unplugged() {
    let mut bench = Bench::up(2, None).await;
    bench.machine("mch-w", "worker-0").await;
    bench.disk("dsk-w", DISK).await;
    bench.stop_storage(0).await;
    bench.propose(plugging("mch-w", "data", "dsk-w")).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    bench.propose(unplugging("mch-w", "data")).await;
    bench.start_storage(0);
    until_let_go(&bench, "dsk-w", "an unplug of a disk never warmed").await;
    bench.down().await;
}

/// RemoveDisk of `disk`, and the record has it no more.
async fn removed(bench: &Bench, disk: &str) {
    bench
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: disk.into(),
        }))
        .await;
    assert!(
        bench
            .agreed()
            .table::<virtax_cluster::state::Disks>()
            .get(&String::from(disk))
            .is_none(),
        "{disk} is removed"
    );
}

/// A disk let go once, then plugged into its machine again and unplugged
/// while its worker's pass is held, so that the worker never takes the
/// plug up: the record has it held by that worker again, and the worker,
/// which let it go before, lets it go again.
async fn plugged_again_while_its_worker_is_busy(applies: Option<cluster::Applies>, place: u8) {
    let bench = Bench::up(place, applies).await;
    bench.machine("mch-p", "worker-1").await;
    bench.disk("dsk-p", DISK).await;
    bench.propose(plugging("mch-p", "spare", "dsk-p")).await;
    bench.propose(unplugging("mch-p", "spare")).await;
    until_let_go(&bench, "dsk-p", "its first unplug").await;
    let held = bench.sides[1].hold.arm();
    tokio::time::timeout(PATIENCE, held.reached.cancelled())
        .await
        .expect("a pass of worker-1 is held");
    bench.propose(plugging("mch-p", "spare", "dsk-p")).await;
    bench.propose(unplugging("mch-p", "spare")).await;
    assert_eq!(
        holder_of(&bench, "dsk-p"),
        (Some("worker-1".to_owned()), None),
        "held by worker-1 again, open nowhere"
    );
    held.released.cancel();
    until_let_go(&bench, "dsk-p", "its second unplug, never taken up").await;
    removed(&bench, "dsk-p").await;
    // A disk worker-1 holds and never served, plugged into a stopped
    // machine, which no worker serves: it is let go all the same (from the
    // eleventh rules the plug waits for that), and the machine then starts on
    // the other worker.
    bench.machine("mch-z", "worker-1").await;
    bench
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-z".into(),
            force: true,
            grace: 0,
        }))
        .await;
    let stopped = tokio::time::timeout(PATIENCE, async {
        while bench
            .placed("mch-z")
            .is_none_or(|placed| placed.phase() != model::Phase::Stopped || placed.on.is_some())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(stopped.is_ok(), "mch-z is stopped");
    bench.disk("dsk-z", DISK).await;
    let held = bench.sides[1].hold.arm();
    tokio::time::timeout(PATIENCE, held.reached.cancelled())
        .await
        .expect("a pass of worker-1 is held");
    bench.propose(plugging("mch-p", "spare", "dsk-z")).await;
    bench.propose(unplugging("mch-p", "spare")).await;
    held.released.cancel();
    // Below the eleventh rules the plug is taken at once; from them it is
    // refused while worker-1 holds the disk, and taken once it lets it go.
    bench.propose(plugging("mch-z", "data", "dsk-z")).await;
    bench
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-z".into(),
                on: "worker-0".into(),
            },
        ))
        .await;
    bench
        .until_on("mch-z", "worker-0", model::Phase::Running)
        .await;
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_plugged_again_while_its_worker_is_busy_is_let_go_again() {
    plugged_again_while_its_worker_is_busy(None, 4).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn below_the_eleventh_rules_a_disk_plugged_again_while_its_worker_is_busy_is_let_go_again() {
    plugged_again_while_its_worker_is_busy(Some(cluster::Applies { from: 5, to: 10 }), 5).await;
}

/// The SDKs' stage, as each of their programs orders it: a spare disk made,
/// plugged into a running machine and taken out a second after, another a
/// millisecond after, and a third plugged again two minutes after it was
/// taken out; each is let go and removed.
async fn the_sdk_stage(applies: Option<cluster::Applies>, place: u8) {
    let bench = Bench::up(place, applies).await;
    bench.machine("mch-s", "worker-1").await;
    for (disk, after) in [("dsk-second", 1000), ("dsk-milli", 1)] {
        bench.disk(disk, DISK).await;
        bench.propose(plugging("mch-s", "spare", disk)).await;
        tokio::time::sleep(Duration::from_millis(after)).await;
        bench.propose(unplugging("mch-s", "spare")).await;
        until_let_go(&bench, disk, "its unplug").await;
        removed(&bench, disk).await;
    }
    // Plugged and taken out, and plugged again two minutes later: served
    // there, and once taken out again let go and removed.
    bench.disk("dsk-minutes", DISK).await;
    bench
        .propose(plugging("mch-s", "spare", "dsk-minutes"))
        .await;
    bench.propose(unplugging("mch-s", "spare")).await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    bench
        .propose(plugging("mch-s", "spare", "dsk-minutes"))
        .await;
    until_served_on(&bench, 1, "dsk-minutes").await;
    bench.propose(unplugging("mch-s", "spare")).await;
    until_let_go(&bench, "dsk-minutes", "its unplug after it was served").await;
    removed(&bench, "dsk-minutes").await;
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spare_plugged_and_taken_out_at_once_is_let_go_and_removed() {
    the_sdk_stage(None, 6).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn below_the_eleventh_rules_a_spare_plugged_and_taken_out_at_once_is_let_go_and_removed() {
    the_sdk_stage(Some(cluster::Applies { from: 5, to: 10 }), 8).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_to_a_worker_with_too_little_memory_for_the_machine_is_called_off_saying_so_and_it_runs_on()
 {
    let bench = Bench::up(4, None).await;
    bench.machine("mch-fit-move", "worker-0").await;
    *bench.sides[1].memories.available.lock().unwrap() = Some(32 << 20);
    if let Err(why) = bench
        .move_to("mch-fit-move", "worker-1", Hold::Generous)
        .await
    {
        panic!("the move is refused: {why}");
    }
    let off = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(off) = bench
                .placed("mch-fit-move")
                .and_then(|placed| placed.called_off)
            {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the move is called off");
    assert_eq!(off.doing(), cluster::Doing::Move);
    assert!(
        off.why.starts_with(
            "worker-1 does not expect the machine: the host has too little memory for it: it may take 0.06 GiB, 0.06 GiB of its own and "
        ) && off.why.ends_with(", and the host has 0.03 GiB available"),
        "the machine says why, and the figures: {}",
        off.why
    );
    bench
        .until_on("mch-fit-move", "worker-0", model::Phase::Running)
        .await;
    bench.down().await;
}

/// A move asked of a machine whose process on the worker it moves from is
/// gone, as after that worker started again: the machine runs again from
/// its disks where it was, and that run is moved.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_asked_of_a_run_that_ended_unseen_moves_the_run_started_again_from_its_disks() {
    let mut bench = Bench::up(5, None).await;
    let machine = "mch-move-ended";
    bench.machine(machine, "worker-0").await;
    {
        let side = &mut bench.sides[0];
        if let Some(running) = side.worker.take() {
            running.stop.cancel();
            let _ = running.working.await;
            running.runtime.shutdown_background();
        }
        let socket = {
            let mut running = side.processes.running.lock().unwrap();
            let socket = running
                .iter()
                .find(|(_, (_, vmm))| {
                    vmm.0
                        .lock()
                        .unwrap()
                        .holding
                        .as_ref()
                        .is_some_and(|(held, _)| held.id == machine)
                })
                .map(|(socket, _)| socket.clone())
                .expect("its vmm");
            let (stop, _) = running.remove(&socket).expect("there");
            stop.cancel();
            socket
        };
        while socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    bench
        .move_to(machine, "worker-1", Hold::Generous)
        .await
        .expect("the move is asked");
    // worker-0's own node holds the move before the worker starts again: one
    // that applies it only later starts the machine again from its disks
    // first: the late case, which these tests are not of.
    tokio::time::timeout(PATIENCE, async {
        while crate::cluster::Cluster::state(&*bench.sides[0].real)
            .machines
            .get(&MachineId::from(machine))
            .is_none_or(|placed| placed.moving.is_none())
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker-0's node holds the move");
    let side = &mut bench.sides[0];
    side.start_worker(&bench.common, &bench.stop);
    let settled = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(placed) = bench.placed(machine).filter(|placed| {
                placed.moving.is_none()
                    && placed.arriving.is_none()
                    && placed.phase() == model::Phase::Running
            }) {
                return placed;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the move ends and the machine runs");
    assert_eq!(settled.on.as_deref(), Some("worker-1"), "{settled:?}");
    assert_eq!(settled.wanted(), model::Phase::Running, "{settled:?}");
    bench.down().await;
}

/// A point left untaken at the twelfth rules, its run having ended unseen,
/// is failed once the cluster is raised to the thirteenth: the worker names
/// it, and the cluster fails it in its own words, so that a wait on it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_left_untaken_at_the_twelfth_rules_is_failed_after_the_raise_by_its_name() {
    let mut bench = Bench::up(6, Some(cluster::Applies { from: 5, to: 12 })).await;
    let machine = "mch-named";
    // And a second machine whose point is left untaken the same way, then
    // stopped and started on the other worker before the raise.
    let moved = "mch-named-away";
    bench.machine(machine, "worker-0").await;
    bench.machine(moved, "worker-0").await;
    for machine in [machine, moved] {
        let side = &mut bench.sides[0];
        if let Some(running) = side.worker.take() {
            running.stop.cancel();
            let _ = running.working.await;
            running.runtime.shutdown_background();
        }
        let socket = {
            let mut running = side.processes.running.lock().unwrap();
            let socket = running
                .iter()
                .find(|(_, (_, vmm))| {
                    vmm.0
                        .lock()
                        .unwrap()
                        .holding
                        .as_ref()
                        .is_some_and(|(held, _)| held.id == machine)
                })
                .map(|(socket, _)| socket.clone())
                .expect("its vmm");
            let (stop, _) = running.remove(&socket).expect("there");
            stop.cancel();
            socket
        };
        while socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    bench
        .try_propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: "pnt-named".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-pnt-named".into(),
                    live: "lyr-pnt-named".into(),
                }],
            },
        ))
        .await
        .expect("the capture is asked");
    bench
        .try_propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: moved.into(),
                point: "pnt-named-away".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-pnt-named-away".into(),
                    live: "lyr-pnt-named-away".into(),
                }],
            },
        ))
        .await
        .expect("the second capture is asked");
    let side = &mut bench.sides[0];
    side.start_worker(&bench.common, &bench.stop);
    let point_named = |bench: &Bench, id: &str| {
        bench
            .agreed()
            .table::<virtax_cluster::state::Points>()
            .get(&String::from(id))
            .cloned()
    };
    let point = |bench: &Bench| point_named(bench, "pnt-named");
    tokio::time::timeout(PATIENCE, async {
        while bench
            .placed(machine)
            .is_none_or(|placed| placed.phase() != model::Phase::Running)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the machine runs again");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let untaken = point(&bench).expect("the point is there");
    assert!(
        !untaken.ready && untaken.failed.is_none(),
        "untaken at the twelfth: {untaken:?}"
    );
    // The second machine is stopped, which fails its open point in the
    // stop's words, and started on worker-1: its point is let go here, never
    // named, and never taken there.
    bench
        .until_on(moved, "worker-0", model::Phase::Running)
        .await;
    bench
        .try_propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: moved.into(),
            force: true,
            grace: 0,
        }))
        .await
        .expect("the stop is asked");
    tokio::time::timeout(PATIENCE, async {
        while bench
            .placed(moved)
            .is_none_or(|placed| placed.phase() != model::Phase::Stopped)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the second machine stops");
    let away = point_named(&bench, "pnt-named-away").expect("there");
    assert_eq!(
        away.failed.as_deref(),
        Some("its machine stopped before the point's state was kept"),
        "a stop fails the point left open: {away:?}"
    );
    bench
        .try_propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: moved.into(),
                on: "worker-1".into(),
            },
        ))
        .await
        .expect("the start elsewhere is asked");
    bench
        .until_on(moved, "worker-1", model::Phase::Running)
        .await;
    bench.restart_control().await;
    bench.raise(virtax_cluster::APPLIES.to).await;
    let failed = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = point(&bench).and_then(|point| point.failed) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        // Worker-0 names the point within a pass of seeing the raise, and the
        // record fails it at once: a wait that runs out is a report of it
        // held on its way, and says where.
        panic!(
            "the point is failed after the raise: Elapsed; worker-0's reports: {}",
            bench.sides[0].real.reports_said()
        )
    });
    assert_eq!(
        failed,
        "its worker never takes it: it was asked of its machine's run that ended, or agreed before the worker had seen the run that followed"
    );
    let away = point_named(&bench, "pnt-named-away").expect("there");
    assert_eq!(
        away.failed.as_deref(),
        Some("its machine stopped before the point's state was kept"),
        "the point of the machine now elsewhere keeps the stop's words, never named: {away:?}"
    );
    assert!(!away.ready);
    assert_eq!(
        bench
            .placed(machine)
            .map(|placed| (placed.phase(), placed.wanted())),
        Some((model::Phase::Running, model::Phase::Running))
    );
    bench.down().await;
}

/// The points a worker of 0.1.24 kept as never to be taken, in its
/// untaken.json as that release writes it (the points' names, sorted, as one
/// list of strings), are read unchanged by this build: once the cluster is
/// raised to the thirteenth, each one the record still has open is failed
/// by its name, and one it no longer has is let go.
#[tokio::test(flavor = "multi_thread")]
async fn the_points_a_worker_of_0_1_24_kept_untaken_are_failed_by_their_names_after_the_raise() {
    let mut bench = Bench::up(6, Some(cluster::Applies { from: 5, to: 12 })).await;
    let machine = "mch-kept-untaken";
    bench.machine(machine, "worker-0").await;
    let side = &mut bench.sides[0];
    if let Some(running) = side.worker.take() {
        running.stop.cancel();
        let _ = running.working.await;
        running.runtime.shutdown_background();
    }
    bench
        .try_propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: machine.into(),
                point: "pnt-kept-untaken".into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: "dsk-pnt-kept-untaken".into(),
                    live: "lyr-pnt-kept-untaken".into(),
                }],
            },
        ))
        .await
        .expect("the capture is asked");
    // The old worker could only have saved a point it had already seen.
    // Agreement on the control node can precede the worker's local view.
    let point = PointId::from("pnt-kept-untaken");
    tokio::time::timeout(PATIENCE, async {
        while !bench.sides[0].real.state().points.contains_key(&point) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker-0 sees the capture before writing its 0.1.24 record");
    // As 0.1.24 (17d82d22) writes it: `serde_json::to_vec` of the names.
    std::fs::write(
        bench.sides[0].directory.join("untaken.json"),
        br#"["pnt-gone-long-ago","pnt-kept-untaken"]"#,
    )
    .expect("written");
    let side = &mut bench.sides[0];
    side.start_worker(&bench.common, &bench.stop);
    let point = |bench: &Bench| {
        bench
            .agreed()
            .table::<virtax_cluster::state::Points>()
            .get(&String::from("pnt-kept-untaken"))
            .cloned()
            .expect("the point is there")
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    let open = point(&bench);
    assert!(
        !open.ready && open.failed.is_none(),
        "kept untaken at the twelfth: {open:?}"
    );
    bench.restart_control().await;
    bench.raise(virtax_cluster::APPLIES.to).await;
    let failed = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = point(&bench).failed {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the point is failed after the raise");
    assert_eq!(
        failed,
        "its worker never takes it: it was asked of its machine's run that ended, or agreed before the worker had seen the run that followed"
    );
    assert!(!point(&bench).ready);
    let kept =
        std::fs::read_to_string(bench.sides[0].directory.join("untaken.json")).expect("still kept");
    assert!(
        !kept.contains("pnt-gone-long-ago"),
        "a point the record no longer has is let go: {kept}"
    );
    bench.down().await;
}

/// Leaves `point` of `machine`, on worker-0, never to be taken there: the
/// machine's vmm ends while worker-0 is down, the capture is asked then, and
/// worker-0 starts the machine again from its disks.
async fn left_untaken(bench: &mut Bench, machine: &str, point: &str) {
    let side = &mut bench.sides[0];
    if let Some(running) = side.worker.take() {
        running.stop.cancel();
        let _ = running.working.await;
        running.runtime.shutdown_background();
    }
    let socket = {
        let mut running = side.processes.running.lock().unwrap();
        let socket = running
            .iter()
            .find(|(_, (_, vmm))| {
                vmm.0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .is_some_and(|(held, _)| held.id == machine)
            })
            .map(|(socket, _)| socket.clone())
            .expect("its vmm");
        let (stop, _) = running.remove(&socket).expect("there");
        stop.cancel();
        socket
    };
    while socket.exists() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    bench
        .try_propose(cluster::change::Change::CaptureMachine(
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
        .await
        .expect("the capture is asked");
    // worker-0's own view holds the capture before it starts again: one that
    // applies it only after it has started the machine again cannot tell it
    // from a capture of the run that follows.
    tokio::time::timeout(PATIENCE, async {
        while !crate::cluster::Cluster::state(&*bench.sides[0].real)
            .points
            .contains_key(&PointId::from(point))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker-0 applies the capture");
    let side = &mut bench.sides[0];
    side.start_worker(&bench.common, &bench.stop);
    bench
        .until_on(machine, "worker-0", model::Phase::Running)
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let open = bench
        .agreed()
        .table::<virtax_cluster::state::Points>()
        .get(&String::from(point))
        .cloned()
        .expect("the point is there");
    assert!(
        !open.ready && open.failed.is_none(),
        "the point is left open, never taken of the run after: {open:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn below_the_thirteenth_a_move_waits_for_a_point_never_taken_says_so_and_goes_once_it_is_removed()
 {
    let mut bench = Bench::up(6, Some(cluster::Applies { from: 5, to: 12 })).await;
    let machine = "mch-move-untaken";
    bench.machine(machine, "worker-0").await;
    left_untaken(&mut bench, machine, "pnt-move-untaken").await;
    bench
        .move_to(machine, "worker-1", Hold::Generous)
        .await
        .expect("the move is asked");
    let said = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = crate::waiting::reason(
                &MachineId::from(machine),
                crate::waiting::Source::PointFirst,
            ) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the move says what it waits for");
    assert_eq!(
        said,
        "its move to worker-1 waits for as long as point pnt-move-untaken is open: the point is never taken, as the run it was asked of ended before it; removing the point lets the machine move"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    let placed = bench.placed(machine).expect("there");
    assert_eq!(
        (placed.on.as_deref(), placed.moving.as_deref()),
        (Some("worker-0"), Some("worker-1")),
        "the move waits: the point is taken on no worker"
    );
    bench
        .try_propose(cluster::change::Change::RemovePoint(cluster::RemovePoint {
            point: "pnt-move-untaken".into(),
        }))
        .await
        .expect("the point is removed");
    bench
        .until_on(machine, "worker-1", model::Phase::Running)
        .await;
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn below_the_thirteenth_a_capture_asked_after_a_point_never_taken_is_taken() {
    let mut bench = Bench::up(6, Some(cluster::Applies { from: 5, to: 12 })).await;
    let machine = "mch-later";
    bench.machine(machine, "worker-0").await;
    left_untaken(&mut bench, machine, "pnt-later-untaken").await;
    bench.capture(machine, "pnt-later").await;
    bench.until_ready("pnt-later").await;
    bench.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_from_a_point_taken_elsewhere_the_host_has_too_little_memory_for_brings_nothing_of_it()
 {
    let bench = Bench::up(5, None).await;
    bench.machine("mch-fit-far", "worker-0").await;
    bench.capture("mch-fit-far", "pnt-fit-far").await;
    bench.until_ready("pnt-fit-far").await;
    bench
        .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
            id: "dsk-fit-far-new".into(),
            made: None,
            disk: "pnt-fit-far-boot".into(),
            described: None,
            live: "dsk-fit-far-new-live".into(),
            source_live: String::new(),
        }))
        .await;
    *bench.sides[1].memories.available.lock().unwrap() = Some(32 << 20);
    bench
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: "mch-fit-far-new".into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Point(model::FromPoint {
                        point: "pnt-fit-far".into(),
                        disk: "dsk-fit-far-new".into(),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: "worker-1".into(),
            },
        ))
        .await;
    let off = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(off) = bench
                .placed("mch-fit-far-new")
                .and_then(|placed| placed.called_off)
            {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is called off");
    assert_eq!(off.doing(), cluster::Doing::Start);
    assert!(
        off.why
            .starts_with("the host has too little memory for it: it may take ")
            && off.why.ends_with(", and the host has 0.03 GiB available"),
        "the machine says why: {}",
        off.why
    );
    let fetched = bench.sides[1]
        .shared
        .lock()
        .unwrap()
        .as_ref()
        .expect("worker-1 runs")
        .parts
        .link
        .heard
        .read(|heard| heard.fetched.contains_key(&PointId::from("pnt-fit-far")));
    assert!(!fetched, "nothing of the point was brought to worker-1");
    bench.down().await;
}

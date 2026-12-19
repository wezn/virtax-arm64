use super::*;

/// A worker a machine moves to, its view with the machine on worker-0 and not
/// moving, answering the workers' calls, and what stops it.
struct Destination {
    local: Arc<Local>,
    peers: Arc<crate::peers::Peers>,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
    _directory: tempfile::TempDir,
}

async fn destination() -> Destination {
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
    let here: Arc<Mutex<Here>> = Arc::default();
    let kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
    let serving = {
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: kept.clone(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.path().join("link.sock"), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let processes = Arc::new(FakeProcesses::default());
    let (peers, asked) = crate::peers::peers();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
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
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    let _ = processes;
    Destination {
        local,
        peers: Arc::new(peers),
        stop,
        working,
        serving,
        _directory: directory,
    }
}

impl Destination {
    fn asked(&self, position: u64) -> tonic::Request<crate::proto::ExpectRequest> {
        tonic::Request::new(crate::proto::ExpectRequest {
            position,
            assets: false,
            attempt: String::from("m-1"),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
    }

    async fn stopped(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

/// A worker asked to expect a machine before it has applied the position at
/// which the worker it moves from saw the move waits until it has, and then
/// expects it: being behind is not a refusal.
#[tokio::test]
async fn a_worker_behind_the_move_waits_to_apply_it_and_then_expects_the_machine() {
    use crate::proto::workers_server::Workers;
    let here = destination().await;
    let seen_at = here.local.position() + 1;
    let asking = {
        let (peers, asked) = (Arc::clone(&here.peers), here.asked(seen_at));
        tokio::spawn(async move { peers.expect(asked).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !asking.is_finished(),
        "a worker that has not applied the move does not answer yet"
    );
    here.local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    assert_eq!(here.local.position(), seen_at);
    tokio::time::timeout(Duration::from_secs(5), asking)
        .await
        .expect("it answers once it has applied the move")
        .unwrap()
        .expect("the machine is expected, not refused");
    here.stopped().await;
}

/// A worker that has applied the position at which the move was seen, and
/// does not have the machine moving to it, refuses at once.
#[tokio::test]
async fn a_worker_that_applied_the_move_s_position_and_does_not_expect_the_machine_refuses_at_once()
{
    use crate::proto::workers_server::Workers;
    let here = destination().await;
    let asked = here.asked(here.local.position());
    let since = std::time::Instant::now();
    let refused = here
        .peers
        .expect(asked)
        .await
        .expect_err("a machine not moving here is refused");
    assert!(
        refused
            .message()
            .contains("is not being moved to this worker"),
        "{}",
        refused.message()
    );
    assert!(
        since.elapsed() < Duration::from_secs(1),
        "refused at once, not after waiting: {:?}",
        since.elapsed()
    );
    here.stopped().await;
}

/// A worker that never applies the position at which the move was seen
/// answers, after [`CATCHING_UP`], from what it sees: a machine not moving to
/// it is refused in the refusal's own words, which the worker moved from hears.
#[tokio::test]
async fn a_worker_that_never_reaches_the_move_s_position_refuses_after_waiting_in_the_refusal_s_words()
 {
    use crate::proto::workers_server::Workers;
    let here = destination().await;
    let asked = here.asked(here.local.position() + 1);
    let since = std::time::Instant::now();
    let refused = tokio::time::timeout(EXPECTING, here.peers.expect(asked))
        .await
        .expect("it answers within what the worker moved from waits")
        .expect_err("a machine not moving here is refused");
    assert!(
        refused
            .message()
            .contains("is not being moved to this worker"),
        "{}",
        refused.message()
    );
    assert!(
        since.elapsed() >= CATCHING_UP,
        "it waited to catch up first: {:?}",
        since.elapsed()
    );
    here.stopped().await;
}

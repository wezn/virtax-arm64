use super::*;

fn did_of(processes: &FakeProcesses, id: &str) -> Vec<Did> {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .find_map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            held.holding
                .as_ref()
                .filter(|(machine, _)| machine.id == id)
                .map(|_| held.did.clone())
        })
        .unwrap_or_default()
}

async fn until_did(processes: &FakeProcesses, id: &str, done: impl Fn(&[Did]) -> bool) -> Vec<Did> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let did = did_of(processes, id);
            if done(&did) {
                return did;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the vmm of {id} did not get there: {:?}",
            did_of(processes, id)
        )
    })
}

fn began(nets: &[&str], mounts: &[&str]) -> Did {
    Did::Began {
        nets: nets.iter().map(|net| (*net).to_owned()).collect(),
        mounts: mounts.iter().map(|mount| (*mount).to_owned()).collect(),
    }
}

fn after(did: &[Did], first: &Did, then: &Did) -> bool {
    did.iter()
        .position(|one| one == first)
        .is_some_and(|at| did[at + 1..].contains(then))
}

fn begin_mounting(machine: &str, blocks: &[&str]) -> Vec<u8> {
    let mut begin = init::BeginRequest::decode(begin_of(machine, &[]).as_slice()).unwrap();
    begin.mounts = blocks
        .iter()
        .map(|block| init::Mount {
            block: (*block).to_owned(),
            at: format!("/{block}"),
        })
        .collect();
    begin.encode_to_vec()
}

struct Trial {
    directory: tempfile::TempDir,
    local: Arc<Local>,
    stop: CancellationToken,
    here: Arc<Mutex<Here>>,
    processes: Arc<FakeProcesses>,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

fn change_machine(local: &Local, change: &dyn Fn(&mut Machine)) {
    change_named(local, "m", change);
}

/// Changes machine `name` in the state, as the cluster does.
fn change_named(local: &Local, name: &str, change: &dyn Fn(&mut Machine)) {
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from(name)) {
                change(m);
            }
        })
        .unwrap();
}

impl Trial {
    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

async fn running(most: Option<crate::state::Most>) -> Trial {
    running_named("m", most).await
}

/// A worker running machine `name` on the fake storage server: a name of
/// its own for each test, since what holds a machine back is one map for
/// the whole process, by machine.
async fn running_named(name: &str, most: Option<crate::state::Most>) -> Trial {
    let trial = started_named(name, most).await;
    want(&trial.local, phase_of(name, Phase::Running)).await;
    trial
}

/// [`running_named`], not waited for to run: its worker is started over
/// it, and nothing more.
async fn started_named(name: &str, most: Option<crate::state::Most>) -> Trial {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let here: Arc<Mutex<Here>> = Arc::default();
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
    let processes = Arc::new(FakeProcesses::default());
    for volume in [format!("{name}.root"), format!("{name}.data")] {
        want(
            &local,
            Want::Volume {
                volume: volume.as_str().into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
    }
    want(
        &local,
        Want::Create {
            machine: name.into(),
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
                volume: format!("{name}.root").as_str().into(),
            }],
            begin: None,
        },
    )
    .await;
    change_named(&local, name, &|m| {
        m.begin = Some(begin_mounting(name, &[]));
        m.most = most;
    });
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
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
    Trial {
        directory,
        local,
        stop,
        here,
        processes,
        serving,
        working,
    }
}

#[tokio::test]
async fn blocks_and_nets_come_and_go_while_the_machine_runs_and_init_lets_go_of_a_block_first() {
    let trial = running(None).await;
    let (directory, local, here, processes) = (
        trial.directory.path().to_owned(),
        trial.local.clone(),
        trial.here.clone(),
        trial.processes.clone(),
    );
    let change = |change: &dyn Fn(&mut Machine)| change_machine(&local, change);
    until_did(&processes, "m", |did| did.contains(&began(&["eth0"], &[]))).await;

    change(&|m| {
        m.disks.push(Disk {
            name: "data".into(),
            volume: "m.data".into(),
        });
        m.begin = Some(begin_mounting("m", &["data"]));
    });
    let plugged = Did::Plugged("data".into());
    let mounted = began(&["eth0"], &["data"]);
    until_did(&processes, "m", |did| after(did, &plugged, &mounted)).await;

    local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.data")) {
                volume.size = 128 * MIB;
            }
        })
        .unwrap();
    let grown = ("m.data".to_owned(), 128 * MIB);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !here.lock().unwrap().grown.contains(&grown) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the grown volume is ordered served at its new size");
    change(&|_| {});
    tokio::time::sleep(Duration::from_millis(200)).await;
    let orders = here.lock().unwrap().grown.clone();
    assert_eq!(
        orders.iter().filter(|order| **order == grown).count(),
        1,
        "{orders:?}"
    );

    change(&|m| {
        m.shape.nets.push(Net {
            name: "eth1".into(),
            address: "10.64.1.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    let plugged = Did::Plugged("eth1".into());
    let set = began(&["eth0", "eth1"], &["data"]);
    until_did(&processes, "m", |did| after(did, &plugged, &set)).await;
    let held: HeldMachine = serde_json::from_slice::<BTreeMap<String, HeldMachine>>(
        &std::fs::read(directory.join("held.json")).unwrap(),
    )
    .unwrap()["m"]
        .clone();
    assert_eq!(held.taps.len(), 2);
    assert_eq!(
        held.volumes,
        vec![VolumeName::from("m.root"), "m.data".into()]
    );

    processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    change(&|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting("m", &[]));
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    change(&|_| {});
    tokio::time::sleep(Duration::from_millis(500)).await;
    let unplugged = Did::Unplugged("data".into());
    assert!(!did_of(&processes, "m").contains(&unplugged));
    assert!(!here.lock().unwrap().dropped.contains(&"m.data".to_owned()));
    processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    let let_go = began(&["eth0", "eth1"], &[]);
    until_did(&processes, "m", |did| did.contains(&let_go)).await;
    change(&|_| {});
    until_did(&processes, "m", |did| after(did, &let_go, &unplugged)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !here.lock().unwrap().dropped.contains(&"m.data".to_owned()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the volume of the block that left is dropped");

    change(&|m| m.shape.nets.retain(|net| net.name != NetName::from("eth1")));
    let unplugged = Did::Unplugged("eth1".into());
    let unset = began(&["eth0"], &[]);
    until_did(&processes, "m", |did| after(did, &unplugged, &unset)).await;
    change(&|_| {});
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let held: BTreeMap<String, HeldMachine> =
                serde_json::from_slice(&std::fs::read(directory.join("held.json")).unwrap())
                    .unwrap();
            if held["m"].taps.len() == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the tap of the net that left is taken away");

    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Paused)).await;
    change(&|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let plugged = Did::Plugged("eth2".into());
    assert!(!did_of(&processes, "m").contains(&plugged));
    want(
        &local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Running,
        },
    )
    .await;
    want(&local, phase_of("m", Phase::Running)).await;
    let set = began(&["eth0", "eth2"], &[]);
    until_did(&processes, "m", |did| after(did, &plugged, &set)).await;

    trial.end().await;
}

/// A net plugged into a running machine is told to init after the nets the
/// machine has, even when the cluster lists it first: a new init takes the
/// first net it is told of as the one it sends through.
#[tokio::test]
async fn a_net_plugged_into_a_running_machine_is_told_after_its_first_net() {
    let trial = running_named("plugged", None).await;
    change_named(&trial.local, "plugged", &|m| {
        m.shape.nets.insert(
            0,
            Net {
                name: "eth1".into(),
                address: "10.64.1.3".into(),
                scope: Some(10042),
                routes: vec!["10.200.0.0/16".into()],
            },
        );
    });
    let plugged = Did::Plugged("eth1".into());
    let told = began(&["eth0", "eth1"], &[]);
    let did = until_did(&trial.processes, "plugged", |did| {
        after(did, &plugged, &told)
    })
    .await;
    assert!(
        !did.contains(&began(&["eth1", "eth0"], &[])),
        "the plugged net was told first: {did:?}"
    );
    trial.end().await;
}

#[tokio::test]
async fn a_running_machine_is_resized_up_and_down_within_its_most_once_for_each_size() {
    let most = crate::state::Most {
        cpus: 4,
        memory: 256 * MIB,
    };
    let trial = running(Some(most)).await;
    let regions = trial.local.state().machines[&MachineId::from("m")]
        .regions
        .clone();
    assert_eq!(
        regions.iter().map(|region| region.size).sum::<u64>(),
        256 * MIB
    );

    change_machine(&trial.local, &|m| {
        m.shape.cpus = 3;
        m.shape.memory = 192 * MIB;
    });
    let up = Did::Resized {
        cpus: 3,
        memory: 192 * MIB,
    };
    until_did(&trial.processes, "m", |did| did.contains(&up)).await;

    change_machine(&trial.local, &|m| {
        m.shape.cpus = 1;
        m.shape.memory = 128 * MIB;
    });
    let down = Did::Resized {
        cpus: 1,
        memory: 128 * MIB,
    };
    until_did(&trial.processes, "m", |did| did.contains(&down)).await;

    change_machine(&trial.local, &|m| m.shape.cpus = 8);
    let id = MachineId::from("m");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("why the machine is not resized is said");
    let resized = did_of(&trial.processes, "m")
        .into_iter()
        .filter(|did| matches!(did, Did::Resized { .. }))
        .count();
    assert_eq!(resized, 2);

    change_machine(&trial.local, &|m| m.shape.cpus = 1);
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the wait is said to be over");
    trial.end().await;
}

/// A machine whose guest keeps more memory than a resize asked says so in its
/// waiting words, with how much its guest keeps of what was asked, on every
/// pass after the answer; the words go once it is asked for a size it
/// reaches.
#[tokio::test]
async fn a_machine_whose_guest_keeps_more_memory_than_asked_says_how_much_until_a_size_is_reached()
{
    let most = crate::state::Most {
        cpus: 1,
        memory: 256 * MIB,
    };
    let trial = running_named("m-kept", Some(most)).await;
    let id = MachineId::from("m-kept");
    change_named(&trial.local, "m-kept", &|m| m.shape.memory = 256 * MIB);
    until_did(&trial.processes, "m-kept", |did| {
        did.contains(&Did::Resized {
            cpus: 1,
            memory: 256 * MIB,
        })
    })
    .await;
    trial
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().keeps_memory = Some(192 * MIB));
    change_named(&trial.local, "m-kept", &|m| m.shape.memory = 128 * MIB);
    let words = "its size cannot be changed yet: its guest keeps 192 MiB where 128 MiB were asked";
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::reason(&id, crate::waiting::Source::Resize).as_deref() != Some(words)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine says how much its guest keeps of what was asked");
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        crate::waiting::reason(&id, crate::waiting::Source::Resize).as_deref(),
        Some(words),
        "still, on the passes after the answer"
    );
    let asked = did_of(&trial.processes, "m-kept")
        .into_iter()
        .filter(|did| {
            *did == Did::Resized {
                cpus: 1,
                memory: 128 * MIB,
            }
        })
        .count();
    assert_eq!(asked, 1, "the size is asked once");
    assert!(
        !trial
            .local
            .registered()
            .iter()
            .any(|change| matches!(change, Change::Reached { .. })),
        "below the eleventh rules the record keeps what was asked"
    );
    change_named(&trial.local, "m-kept", &|m| m.shape.memory = 192 * MIB);
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("asked for a size it reaches, it says nothing of it");
    trial.end().await;
}

/// From the eleventh rules, a machine whose guest could not give up all the
/// memory a shrink asked has the cluster told what it reached, once: the
/// record takes it as the machine's memory, and the machine no longer waits
/// to be resized. A shrink the guest gives up whole is told nothing.
#[tokio::test]
async fn from_the_eleventh_rules_a_shrink_given_up_only_partly_tells_the_record_what_was_reached() {
    let most = crate::state::Most {
        cpus: 1,
        memory: 256 * MIB,
    };
    let trial = running_named("m-reached", Some(most)).await;
    trial.local.at_the_eleventh_rules();
    let id = MachineId::from("m-reached");
    change_named(&trial.local, "m-reached", &|m| m.shape.memory = 256 * MIB);
    until_did(&trial.processes, "m-reached", |did| {
        did.contains(&Did::Resized {
            cpus: 1,
            memory: 256 * MIB,
        })
    })
    .await;
    let reached = |local: &crate::cluster::Local| -> Vec<(u64, u64)> {
        local
            .registered()
            .into_iter()
            .filter_map(|change| match change {
                Change::Reached { asked, memory, .. } => Some((asked, memory)),
                _ => None,
            })
            .collect()
    };
    assert!(
        reached(&trial.local).is_empty(),
        "a size reached whole is told nothing"
    );
    trial
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().keeps_memory = Some(192 * MIB));
    change_named(&trial.local, "m-reached", &|m| m.shape.memory = 128 * MIB);
    tokio::time::timeout(Duration::from_secs(10), async {
        while trial.local.state().machines[&id].shape.memory != 192 * MIB {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the record has what the machine reached");
    tokio::time::timeout(Duration::from_secs(10), async {
        while crate::waiting::holds(&id, crate::waiting::Source::Resize) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine no longer waits to be resized");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(reached(&trial.local), [(128 * MIB, 192 * MIB)], "told once");
    let shrunk = did_of(&trial.processes, "m-reached")
        .into_iter()
        .filter(|did| {
            *did == Did::Resized {
                cpus: 1,
                memory: 128 * MIB,
            }
        })
        .count();
    assert_eq!(shrunk, 1, "the shrink is asked once");
    trial.end().await;
}

/// A shrink asked again to the size the guest could not reach before, and
/// again not given up whole, is told again: the record has what the machine
/// keeps each time a size is asked, the same size again among them.
#[tokio::test]
async fn a_shrink_asked_again_and_again_not_given_up_whole_tells_the_record_again() {
    let most = crate::state::Most {
        cpus: 1,
        memory: 256 * MIB,
    };
    let trial = running_named("m-again", Some(most)).await;
    trial.local.at_the_eleventh_rules();
    let id = MachineId::from("m-again");
    change_named(&trial.local, "m-again", &|m| m.shape.memory = 256 * MIB);
    until_did(&trial.processes, "m-again", |did| {
        did.contains(&Did::Resized {
            cpus: 1,
            memory: 256 * MIB,
        })
    })
    .await;
    trial
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().keeps_memory = Some(192 * MIB));
    for round in ["first", "again"] {
        change_named(&trial.local, "m-again", &|m| m.shape.memory = 128 * MIB);
        let recorded = tokio::time::timeout(Duration::from_secs(10), async {
            while trial.local.state().machines[&id].shape.memory != 192 * MIB {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok();
        assert!(
            recorded,
            "{round}: the record has what the machine keeps, not {} MiB",
            trial.local.state().machines[&id].shape.memory / MIB
        );
    }
    trial.end().await;
}

/// A volume served at a new size, and the storage server started again:
/// the size is given again on the new conversation, since the server may
/// have ended before it took it.
#[tokio::test]
async fn a_size_given_before_a_storage_restart_is_given_again() {
    let trial = running_named("m-grown", None).await;
    let (local, here) = (trial.local.clone(), trial.here.clone());
    local
        .change(|state| {
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m-grown.root")) {
                volume.size = 128 * MIB;
            }
        })
        .unwrap();
    let grown = ("m-grown.root".to_owned(), 128 * MIB);
    let count = || {
        here.lock()
            .unwrap()
            .grown
            .iter()
            .filter(|order| **order == grown)
            .count()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while count() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the grown volume is ordered served at its new size");
    restart_storage(&here);
    tokio::time::timeout(Duration::from_secs(10), async {
        while count() < 2 {
            change_named(&local, "m-grown", &|_| {});
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the size is given again to the storage server started again");
    trial.end().await;
}

/// A machine stopped while init refused a change for now says nothing of
/// that refusal once stopped: init's words go with its telling, and another
/// reason it still has is told alone (here a resize's, which a stop does not
/// end), not joined to them.
#[tokio::test]
async fn a_machine_stopped_while_init_refuses_a_change_no_longer_says_init_s_words() {
    let name = "m-refused-stopped";
    let words = "the machine has no interface for the net eth1 yet";
    let other = "another reason";
    let trial = running_named(name, None).await;
    let (local, processes) = (trial.local.clone(), trial.processes.clone());
    until_did(&processes, name, |did| did.contains(&began(&["eth0"], &[]))).await;
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().refuses_begin = Some(words.to_owned()));
    change_named(&local, name, &|m| {
        m.shape.nets.push(Net {
            name: "eth1".into(),
            address: "10.64.1.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    let id = MachineId::from(name);
    tokio::time::timeout(Duration::from_secs(20), async {
        while crate::waiting::reason(&id, crate::waiting::Source::Begin).as_deref() != Some(words) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the refused change holds the machine back in init's words");
    crate::waiting::says(&id, crate::waiting::Source::Resize, other);
    change_named(&local, name, &|m| m.wanted = Phase::Stopped);
    want(&local, phase_of(name, Phase::Stopped)).await;
    let told = crate::waiting::told(&id);
    let joined = told
        .iter()
        .position(|said| {
            said.as_deref()
                .is_some_and(|said| said.contains(words) && said.contains(other))
        })
        .expect("both reasons were told together while it ran");
    assert!(
        told[joined..]
            .iter()
            .any(|said| said.as_deref() == Some(other)),
        "once stopped, the other reason is told without init's words: {told:?}"
    );
    crate::waiting::over(&id, crate::waiting::Source::Resize);
    trial.end().await;
}

/// A vmm that will not plug a device into its running machine (an arm64 one,
/// NoPlugThere): the disk is not plugged, nothing else is done to the
/// machine, and its words are what holds the machine back, as the worker says
/// them to the cluster.
#[tokio::test]
async fn a_disk_an_arm64_vmm_will_not_plug_while_its_machine_runs_holds_the_machine_back_in_its_words()
 {
    let trial = running_named("m-arm", None).await;
    let (local, processes) = (trial.local.clone(), trial.processes.clone());
    until_did(&processes, "m-arm", |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().refuses_plugs = true);
    change_named(&local, "m-arm", &|m| {
        m.disks.push(Disk {
            name: "data".into(),
            volume: "m-arm.data".into(),
        });
        m.begin = Some(begin_mounting("m-arm", &["data"]));
    });
    let id = MachineId::from("m-arm");
    let said = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let told = crate::waiting::told(&id);
            if let Some(said) = told
                .into_iter()
                .flatten()
                .find(|said| said.contains("disk data cannot be added"))
            {
                return said;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the machine is not held back: told {:?}, did {:?}",
            crate::waiting::told(&id),
            did_of(&processes, "m-arm")
        )
    });
    assert!(
        said.contains("disk data cannot be added")
            && said.contains(
                "a device is not plugged into or taken from an arm64 machine while it runs yet"
            ),
        "{said}"
    );
    assert!(
        !did_of(&processes, "m-arm").contains(&Did::Plugged("data".into())),
        "the disk is not plugged"
    );
}

/// A disk taken away from a running machine that lets it go late (an arm64
/// machine whose guest is slow): its vmm answers the unplug NotGivenUp and the
/// machine lets the disk go after. The worker's next look finds it gone and
/// lets the disk go as for any unplug: no unplug of it is ever done twice, a
/// later ask finding no such device is no failure, and nothing holds the
/// machine back once it is gone.
#[tokio::test]
async fn a_disk_its_machine_lets_go_of_late_is_let_go_once_the_worker_sees_it_gone() {
    let trial = running_named("m-late", None).await;
    let (local, here, processes) = (
        trial.local.clone(),
        trial.here.clone(),
        trial.processes.clone(),
    );
    until_did(&processes, "m-late", |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    change_named(&local, "m-late", &|m| {
        m.disks.push(Disk {
            name: "data".into(),
            volume: "m-late.data".into(),
        });
        m.begin = Some(begin_mounting("m-late", &["data"]));
    });
    let plugged = Did::Plugged("data".into());
    let mounted = began(&["eth0"], &["data"]);
    until_did(&processes, "m-late", |did| after(did, &plugged, &mounted)).await;

    processes
        .running
        .lock()
        .unwrap()
        .values()
        .for_each(|(_, vmm)| vmm.0.lock().unwrap().lets_go_late = true);
    change_named(&local, "m-late", &|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting("m-late", &[]));
    });
    until_did(&processes, "m-late", |did| {
        did.contains(&Did::LetGoLate("data".into()))
    })
    .await;
    change_named(&local, "m-late", &|_| {});
    tokio::time::timeout(Duration::from_secs(20), async {
        while !here
            .lock()
            .unwrap()
            .dropped
            .contains(&"m-late.data".to_owned())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the disk the machine let go of late is let go");
    let id = MachineId::from("m-late");
    // What the machine was told, in order: the vmm's NotGivenUp while it kept
    // the disk, and then nothing holding it back.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let told = crate::waiting::told(&id);
            let said = told.iter().rposition(|said| {
                said.as_deref().is_some_and(|said| {
                    said.contains("the machine did not give the device up in time")
                })
            });
            if said.is_some_and(|at| at < told.len() - 1) && told.last() == Some(&None) {
                return;
            }
            change_named(&local, "m-late", &|_| {});
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the machine is still held back: {:?}",
            crate::waiting::told(&id)
        )
    });
    assert!(
        !did_of(&processes, "m-late").contains(&Did::Unplugged("data".into())),
        "the disk is never unplugged twice"
    );
}

/// `point` as the cluster lists it: naming the disks its machine has now,
/// by name, as a point names its machine's disks at the ask. The bench's own
/// cluster leaves a point's disks unnamed.
fn names_its_disks(trial: &Trial, point: &str) {
    trial
        .local
        .change(|state| {
            let point = PointId::from(point);
            let of = state.points[&point].of.clone();
            let disks = state.machines[&of]
                .disks
                .iter()
                .map(|disk| Disk {
                    name: disk.name.clone(),
                    volume: format!("{point}.{}", disk.name).as_str().into(),
                })
                .collect();
            if let Some(found) = state.points.get_mut(&point) {
                found.disks = disks;
            }
        })
        .unwrap();
}

/// `point` of `name` asked.
async fn captured(trial: &Trial, name: &str, point: &str) {
    want(
        &trial.local,
        Want::Capture {
            machine: name.into(),
            point: point.into(),
        },
    )
    .await;
}

/// `name` given the block data in the record.
fn data_plugged(trial: &Trial, name: &str) {
    change_named(&trial.local, name, &|m| {
        m.disks.push(Disk {
            name: "data".into(),
            volume: format!("{name}.data").as_str().into(),
        });
        m.begin = Some(begin_mounting(name, &["data"]));
    });
}

/// The blocks and nets the vmm held at its first save, by name.
fn first_saved(did: &[Did]) -> Vec<String> {
    did.iter()
        .find_map(|did| match did {
            Did::Saved(devices) => Some(devices.clone()),
            _ => None,
        })
        .expect("saved")
}

/// A capture asked before a disk is plugged into the machine is taken before
/// the disk comes, even when the capture and the plug are seen in the same
/// pass: its state holds the devices its point names. A capture asked after
/// the plug is taken once the disk has come.
#[tokio::test]
async fn a_capture_asked_before_a_plug_is_taken_before_the_disk_comes_and_one_after_it_after() {
    let name = "captured-around-plug";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    captured(&trial, name, "p-before-plug").await;
    names_its_disks(&trial, "p-before-plug");
    data_plugged(&trial, name);
    let did = until_did(&trial.processes, name, |did| {
        did.iter().any(|did| matches!(did, Did::Saved(_)))
            && did.contains(&Did::Plugged("data".into()))
    })
    .await;
    assert_eq!(
        first_saved(&did),
        ["root", "eth0"],
        "the point asked before the plug was saved with other devices than it names: {did:?}"
    );
    let at = |wanted: &Did| did.iter().position(|did| did == wanted);
    assert!(
        at(&Did::Saved(vec!["root".into(), "eth0".into()])) < at(&Did::Plugged("data".into())),
        "taken before the disk came: {did:?}"
    );

    captured(&trial, name, "p-after-plug").await;
    names_its_disks(&trial, "p-after-plug");
    let did = until_did(&trial.processes, name, |did| {
        did.iter()
            .filter(|did| matches!(did, Did::Saved(_)))
            .count()
            == 2
    })
    .await;
    assert_eq!(
        did.iter()
            .filter_map(|did| match did {
                Did::Saved(devices) => Some(devices.clone()),
                _ => None,
            })
            .nth(1),
        Some(vec!["root".into(), "data".into(), "eth0".into()]),
        "the point asked after the plug is taken with the disk: {did:?}"
    );
    trial.end().await;
}

/// A capture whose machine has a disk its point does not name, as one that
/// missed its turn before a plug, is never taken: it waits, the machine runs
/// on, and it says which disk and why.
#[tokio::test]
async fn a_capture_whose_machine_has_a_disk_its_point_does_not_name_waits_and_says_so() {
    let name = "captured-after-its-turn";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    data_plugged(&trial, name);
    until_did(&trial.processes, name, |did| {
        did.contains(&Did::Plugged("data".into()))
    })
    .await;
    // A point that names the machine's disks as they were before the plug,
    // as one whose turn before it came and went.
    captured(&trial, name, "p-missed").await;
    trial
        .local
        .change(|state| {
            if let Some(found) = state.points.get_mut(&PointId::from("p-missed")) {
                found.disks = vec![Disk {
                    name: "root".into(),
                    volume: "p-missed.root".into(),
                }];
                found.blocks = vec![Disk {
                    name: "root".into(),
                    volume: format!("{name}.root").as_str().into(),
                }];
            }
        })
        .unwrap();
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        "its capture as point p-missed has not gone through yet, and is tried again: its disk data came to it after the point was asked"
    );
    let state = trial.local.state();
    assert!(
        state.points[&PointId::from("p-missed")].taken.is_none(),
        "taken while its machine has a disk it does not name"
    );
    assert!(
        !did_of(&trial.processes, name)
            .iter()
            .any(|did| matches!(did, Did::Saved(_))),
        "nothing is saved"
    );
    assert_eq!(state.machines[&id].phase, Phase::Running);
    trial.end().await;
}

/// Waits until `name` is in `phase` and wanted `wanted`.
async fn settled_in(trial: &Trial, name: &str, phase: Phase, wanted: Phase) {
    tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            let state = trial.local.state();
            let machine = &state.machines[&MachineId::from(name)];
            if (machine.phase, machine.wanted) == (phase, wanted) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} is never {phase:?}, wanted {wanted:?}"));
}

/// `name` wanted in `phase`.
async fn wanted_in(trial: &Trial, name: &str, phase: Phase) {
    want(
        &trial.local,
        Want::Want {
            machine: name.into(),
            phase,
        },
    )
    .await;
}

/// Waits until `name`'s hibernation says it waits, with what for.
async fn hibernation_waits(name: &str) -> String {
    let id = MachineId::from(name);
    tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Hibernation) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name}'s hibernation never says it waits"))
}

/// `name` running with the block data, which init holds on to after the
/// block is taken from the machine in the record: a file open on it.
async fn data_in_use_unplugged(trial: &Trial, name: &str) {
    data_plugged(trial, name);
    let plugged = Did::Plugged("data".into());
    let mounted = began(&["eth0"], &["data"]);
    until_did(&trial.processes, name, |did| after(did, &plugged, &mounted)).await;
    trial
        .processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    change_named(&trial.local, name, &|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting(name, &[]));
    });
}

/// A machine whose disk init has not let go of (a file open on it) is
/// hibernated right after the disk is taken from it in the record: the
/// hibernation waits, saying so, and the machine runs on, never saved with a
/// disk its record no longer has; once init lets go the disk leaves and the
/// machine is hibernated.
#[tokio::test]
async fn a_hibernation_while_a_disk_in_use_leaves_waits_for_it_and_then_goes_on() {
    let name = "hibernated-disk-in-use";
    let trial = running_named(name, None).await;
    data_in_use_unplugged(&trial, name).await;
    wanted_in(&trial, name, Phase::Hibernated).await;
    assert_eq!(
        hibernation_waits(name).await,
        "its hibernation waits: its disk data is still in use inside the machine"
    );
    let state = trial.local.state();
    assert_eq!(state.machines[&MachineId::from(name)].phase, Phase::Running);
    assert!(
        !did_of(&trial.processes, name)
            .iter()
            .any(|did| matches!(did, Did::Saved(_))),
        "nothing is saved while the disk is still the machine's"
    );
    trial
        .processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    settled_in(&trial, name, Phase::Hibernated, Phase::Hibernated).await;
    assert!(!waiting::holds(
        &MachineId::from(name),
        waiting::Source::Hibernation
    ));
    trial.end().await;
}

/// A capture asked right after a disk in use is taken from the machine in
/// the record is not taken while the disk is still the machine's: the
/// machine runs on, and the capture says why it waits.
#[tokio::test]
async fn a_capture_while_a_disk_in_use_leaves_is_not_taken_and_says_why() {
    let name = "captured-disk-in-use";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    data_in_use_unplugged(&trial, name).await;
    captured(&trial, name, "p-disk-in-use").await;
    names_its_disks(&trial, "p-disk-in-use");
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture)
                && words.contains("its disk data is still in use inside the machine")
            {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        "its capture as point p-disk-in-use has not gone through yet, and is tried again: its disk data is still in use inside the machine"
    );
    let state = trial.local.state();
    assert!(
        state.points[&PointId::from("p-disk-in-use")]
            .taken
            .is_none()
    );
    assert_eq!(state.machines[&id].phase, Phase::Running);
    trial.end().await;
}

/// A point removed while its machine is held still for it, before the
/// cluster agreed it taken, holds up nothing: the machine's next capture is
/// taken at once, not after the wait for an agreement that never comes.
#[tokio::test]
async fn a_point_removed_while_it_is_taken_holds_up_nothing_after_it() {
    let name = "removed-while-taken";
    let trial = running_named(name, None).await;
    let removed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let (local, removed) = (Arc::clone(&trial.local), Arc::clone(&removed));
        super::ON_SAVE.lock().unwrap().insert(
            name.to_owned(),
            Box::new(move || {
                local
                    .change(|state| state.points.remove(&PointId::from("p-gone")))
                    .unwrap();
                removed.store(true, std::sync::atomic::Ordering::SeqCst);
            }),
        );
    }
    captured(&trial, name, "p-gone").await;
    tokio::time::timeout(Duration::from_secs(9), async {
        while !removed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the point is removed while it is taken");
    assert!(
        !trial
            .local
            .state()
            .points
            .contains_key(&PointId::from("p-gone"))
    );
    captured(&trial, name, "p-next").await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while trial.local.state().points[&PointId::from("p-next")]
            .taken
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the next capture is taken at once, not after the 30 s wait");
    trial.end().await;
}

/// How many times the vmm holding machine `id` was ordered to pause it.
fn pauses_of(processes: &FakeProcesses, id: &str) -> usize {
    processes
        .running
        .lock()
        .unwrap()
        .values()
        .filter_map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            held.holding
                .as_ref()
                .filter(|(machine, _)| machine.id == id)
                .map(|_| held.pauses)
        })
        .sum()
}

/// What a disk waiting for room in the pool says, when the cluster cannot
/// say how much room there is.
const WAITS_FOR_ROOM: &str = "its disk waits for room in the pool to be freed";

/// A capture asked while a disk of the machine waits for room in the pool
/// never holds the machine still: the stop of the disk's rings would wait on
/// that write. It waits, the machine running on and saying why, and is taken
/// once there is room.
#[tokio::test]
async fn a_capture_while_a_disk_waits_for_room_never_pauses_the_machine_and_is_taken_once_there_is_room()
 {
    let name = "captured-waits-for-room";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    let id = MachineId::from(name);
    waiting::says(&id, waiting::Source::PoolRoom, WAITS_FOR_ROOM);
    captured(&trial, name, "p-waits-for-room").await;
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        format!(
            "its capture as point p-waits-for-room has not gone through yet, and is tried again: it is not held still while a disk of it waits for room in the pool, and goes through once there is room: {WAITS_FOR_ROOM}"
        )
    );
    // Passes go by while the disk waits: none holds the machine still.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        pauses_of(&trial.processes, name),
        0,
        "the machine is never paused while its disk waits for room"
    );
    let state = trial.local.state();
    assert!(
        state.points[&PointId::from("p-waits-for-room")]
            .taken
            .is_none()
    );
    assert_eq!(state.machines[&id].phase, Phase::Running);
    drop(state);
    waiting::over(&id, waiting::Source::PoolRoom);
    tokio::time::timeout(Duration::from_secs(9), async {
        while trial.local.state().points[&PointId::from("p-waits-for-room")]
            .taken
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture is taken once there is room");
    assert_eq!(waiting::reason(&id, waiting::Source::Capture), None);
    trial.end().await;
}

/// A capture asked while a disk of the machine waits for room on this
/// worker's own disk is taken at once: the storage server writes what the
/// machine handed over when it was held still, room or not, so the hold is
/// not kept waiting.
#[tokio::test]
async fn a_capture_while_a_disk_waits_for_room_on_the_workers_own_disk_is_taken_at_once() {
    let name = "captured-waits-for-disk-room";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    let id = MachineId::from(name);
    waiting::says(
        &id,
        waiting::Source::DiskRoom,
        "its disk waits for room on the worker worker-0's own disk, which has 1 GiB free, under the 20 GiB it keeps for itself",
    );
    captured(&trial, name, "p-waits-for-disk-room").await;
    tokio::time::timeout(Duration::from_secs(9), async {
        while trial.local.state().points[&PointId::from("p-waits-for-disk-room")]
            .taken
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture is taken while the disk waits for room on the worker's disk");
    assert_eq!(pauses_of(&trial.processes, name), 1, "held still once");
    assert_eq!(waiting::reason(&id, waiting::Source::Capture), None);
    waiting::over(&id, waiting::Source::DiskRoom);
    trial.end().await;
}

/// A hibernation asked while a disk of the machine waits for room in the
/// pool does not hold the machine still: it waits, saying so, the machine
/// running on, and the machine is hibernated once there is room.
#[tokio::test]
async fn a_hibernation_while_a_disk_waits_for_room_waits_with_the_machine_running_and_then_goes_on()
{
    let name = "hibernated-waits-for-room";
    let trial = running_named(name, None).await;
    let id = MachineId::from(name);
    waiting::says(&id, waiting::Source::PoolRoom, WAITS_FOR_ROOM);
    wanted_in(&trial, name, Phase::Hibernated).await;
    assert_eq!(
        hibernation_waits(name).await,
        format!(
            "its hibernation waits: it is not held still while a disk of it waits for room in the pool, and goes through once there is room: {WAITS_FOR_ROOM}"
        )
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(pauses_of(&trial.processes, name), 0, "never held still");
    assert_eq!(trial.local.state().machines[&id].phase, Phase::Running);
    waiting::over(&id, waiting::Source::PoolRoom);
    settled_in(&trial, name, Phase::Hibernated, Phase::Hibernated).await;
    assert!(!waiting::holds(&id, waiting::Source::Hibernation));
    trial.end().await;
}

/// A move of a machine a disk of which waits for room in the pool is called
/// off before anything is held, saying so: the switch would hold the machine
/// still for as long as the stop of the disk's rings waits on that write.
#[tokio::test]
async fn a_move_while_a_disk_waits_for_room_is_called_off_before_it_begins() {
    let name = "moved-waits-for-room";
    let trial = running_named(name, None).await;
    let id = MachineId::from(name);
    waiting::says(&id, waiting::Source::PoolRoom, WAITS_FOR_ROOM);
    change_named(&trial.local, name, &|m| m.moving = Some("worker-1".into()));
    let stayed = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            let stayed: Vec<String> = trial
                .local
                .stayed()
                .into_iter()
                .filter(|(of, _)| *of == id)
                .map(|(_, why)| why)
                .collect();
            if !stayed.is_empty() {
                return stayed;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the move is called off");
    assert_eq!(
        stayed,
        [format!(
            "the move is called off before the machine is held still, as a disk of it waits for room in the pool: {WAITS_FOR_ROOM}"
        )]
    );
    assert_eq!(pauses_of(&trial.processes, name), 0, "nothing was held");
    waiting::over(&id, waiting::Source::PoolRoom);
    trial.end().await;
}

/// A move of a machine whose disk in use is leaving it is called off before
/// it begins, saying so: the machine is never switched with a change under
/// way, and the move can be asked again once the change is done.
#[tokio::test]
async fn a_move_while_a_disk_in_use_leaves_is_called_off_before_it_begins() {
    let name = "moved-disk-in-use";
    let trial = running_named(name, None).await;
    data_in_use_unplugged(&trial, name).await;
    change_named(&trial.local, name, &|m| m.moving = Some("worker-1".into()));
    let stayed = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            let stayed: Vec<String> = trial
                .local
                .stayed()
                .into_iter()
                .filter(|(of, _)| *of == MachineId::from(name))
                .map(|(_, why)| why)
                .collect();
            if !stayed.is_empty() {
                return stayed;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the move is called off");
    assert_eq!(stayed, ["its disk data is still in use inside the machine"]);
    trial.end().await;
}

/// A point of `name` asked now, as the bench's cluster asks one, naming the
/// machine's disks and nets as they are now, as the real cluster's does.
fn asked_now(trial: &Trial, name: &str, point: &str) {
    trial
        .local
        .change(|state| {
            let machine = &state.machines[&MachineId::from(name)];
            let found = Point {
                of: name.into(),
                kept: Kept::ForCallers,
                shape: machine.shape.clone(),
                boot: machine.boot.clone(),
                taken: None,
                kept_in_pool: false,
                segments: Vec::new(),
                blocks: machine.disks.clone(),
                disks: machine
                    .disks
                    .iter()
                    .map(|disk| Disk {
                        name: disk.name.clone(),
                        volume: format!("{point}.{}", disk.name).as_str().into(),
                    })
                    .collect(),
                ready: false,
                failed: false,
            };
            state.points.insert(PointId::from(point), found);
        })
        .unwrap();
}

/// A capture asked before a plug and one asked after it, seen in one pass:
/// both are taken, each with the devices it names, whichever of the two
/// points' ids comes first.
async fn two_captures_around_a_plug(name: &str, before: &str, after: &str) {
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    asked_now(&trial, name, before);
    data_plugged(&trial, name);
    asked_now(&trial, name, after);
    tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            let state = trial.local.state();
            if [before, after]
                .iter()
                .all(|point| state.points[&PointId::from(*point)].taken.is_some())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "both points are not taken: {:?}, {:?}; the vmm did {:?}",
            waiting::reason(&MachineId::from(name), waiting::Source::Capture),
            [before, after].map(|point| trial.local.state().points[&PointId::from(point)]
                .taken
                .is_some()),
            did_of(&trial.processes, name)
        )
    });
    let saved: Vec<Vec<String>> = did_of(&trial.processes, name)
        .into_iter()
        .filter_map(|did| match did {
            Did::Saved(devices) => Some(devices),
            _ => None,
        })
        .collect();
    assert_eq!(
        saved,
        [
            vec![String::from("root"), String::from("eth0")],
            vec![
                String::from("root"),
                String::from("data"),
                String::from("eth0")
            ],
        ],
        "the point asked before the plug first, without the disk; the one after, with it"
    );
    trial.end().await;
}

#[tokio::test]
async fn two_captures_around_a_plug_are_both_taken_when_the_one_asked_first_has_the_lower_id() {
    two_captures_around_a_plug("around-plug-a", "p-a-before", "p-z-after").await;
}

#[tokio::test]
async fn two_captures_around_a_plug_are_both_taken_when_the_one_asked_first_has_the_higher_id() {
    two_captures_around_a_plug("around-plug-z", "p-z-before", "p-a-after").await;
}

/// The volume `name`'s vmm holds under the block `block`, if it holds one.
fn held_volume(trial: &Trial, name: &str, block: &str) -> Option<String> {
    trial
        .processes
        .running
        .lock()
        .unwrap()
        .values()
        .find_map(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            held.holding
                .as_ref()
                .filter(|(machine, _)| machine.id == name)
                .and_then(|(machine, _)| {
                    machine
                        .blocks
                        .iter()
                        .find(|held| held.name == block)
                        .map(|held| held.volume.clone())
                })
        })
}

/// `name` running with the block data over its own volume, mounted, whose
/// init then holds on to it (a file open on it), and the record giving data
/// another disk under the same name: the disk `{name}.data2`.
async fn data_swapped_while_in_use(trial: &Trial, name: &str) {
    want(
        &trial.local,
        Want::Volume {
            volume: format!("{name}.data2").as_str().into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    data_plugged(trial, name);
    let plugged = Did::Plugged("data".into());
    let mounted = began(&["eth0"], &["data"]);
    until_did(&trial.processes, name, |did| after(did, &plugged, &mounted)).await;
    trial
        .processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    change_named(&trial.local, name, &|m| {
        for disk in &mut m.disks {
            if disk.name == BlockName::from("data") {
                disk.volume = format!("{name}.data2").as_str().into();
            }
        }
    });
}

/// A disk given to a machine under the name of one that has not left yet (a
/// program holds a file on it) is given once that one has left: until then
/// the machine keeps the old disk and says that it waits for it to leave;
/// once the program lets go, init is told to let the old disk go, it leaves,
/// and the new one is given and mounted under the name.
#[tokio::test]
async fn a_disk_given_under_the_name_of_one_in_use_comes_once_that_one_has_left() {
    let name = "swapped-in-use";
    let trial = running_named(name, None).await;
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    data_swapped_while_in_use(&trial, name).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        held_volume(&trial, name, "data").as_deref(),
        Some(format!("{name}.data").as_str()),
        "the machine keeps the old disk while it is in use"
    );
    assert!(!did_of(&trial.processes, name).contains(&Did::Unplugged("data".into())));
    trial
        .processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    let unplugged = Did::Unplugged("data".into());
    let did = until_did(&trial.processes, name, |did| {
        did.iter()
            .position(|did| *did == unplugged)
            .is_some_and(|at| {
                did[at..].contains(&Did::Plugged("data".into()))
                    && did[at..].contains(&began(&["eth0"], &["data"]))
            })
    })
    .await;
    assert_eq!(
        held_volume(&trial, name, "data").as_deref(),
        Some(format!("{name}.data2").as_str()),
        "the new disk is given once the old one has left: {did:?}"
    );
    trial.end().await;
}

/// A capture asked before a disk is given under the name of one still in
/// use is taken with the old disk, which is what its point names and what
/// the machine still has.
#[tokio::test]
async fn a_capture_asked_before_a_swap_is_taken_with_the_old_disk() {
    let name = "captured-before-swap";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    want(
        &trial.local,
        Want::Volume {
            volume: format!("{name}.data2").as_str().into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    data_plugged(&trial, name);
    let mounted = began(&["eth0"], &["data"]);
    until_did(&trial.processes, name, |did| did.contains(&mounted)).await;
    trial
        .processes
        .silent
        .store(true, std::sync::atomic::Ordering::Release);
    asked_now(&trial, name, "p-before-swap");
    change_named(&trial.local, name, &|m| {
        for disk in &mut m.disks {
            if disk.name == BlockName::from("data") {
                disk.volume = format!("{name}.data2").as_str().into();
            }
        }
    });
    let taken = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(taken) = trial.local.state().points[&PointId::from("p-before-swap")]
                .taken
                .clone()
            {
                return taken;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the point asked before the swap is taken");
    assert!(
        taken
            .disks
            .iter()
            .any(|disk| disk.name == BlockName::from("data")),
        "taken with its data disk: {:?}",
        taken.disks
    );
    trial.end().await;
}

/// A capture asked once the record has a disk given under the name of one
/// still in use is not taken while the old disk is the machine's: it waits,
/// saying so.
#[tokio::test]
async fn a_capture_asked_after_a_swap_waits_while_the_old_disk_is_in_use() {
    let name = "captured-after-swap";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    data_swapped_while_in_use(&trial, name).await;
    asked_now(&trial, name, "p-after-swap");
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        "its capture as point p-after-swap has not gone through yet, and is tried again: its disk data is still in use inside the machine"
    );
    assert!(
        trial.local.state().points[&PointId::from("p-after-swap")]
            .taken
            .is_none()
    );
    trial.end().await;
}

/// A capture whose point names a disk that has since been exchanged under
/// the same name is taken without that disk, so that the cluster fails the
/// point for it; it never waits for a disk that will not come back.
#[tokio::test]
async fn a_capture_whose_point_names_a_disk_exchanged_since_is_taken_without_it() {
    let name = "captured-after-its-disk-went";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    data_swapped_while_in_use(&trial, name).await;
    trial
        .processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    until_did(&trial.processes, name, |did| {
        did.iter()
            .filter(|did| **did == Did::Plugged("data".into()))
            .count()
            == 2
    })
    .await;
    asked_now(&trial, name, "p-old-disk");
    trial
        .local
        .change(|state| {
            if let Some(found) = state.points.get_mut(&PointId::from("p-old-disk")) {
                for disk in &mut found.blocks {
                    if disk.name == BlockName::from("data") {
                        disk.volume = format!("{name}.data").as_str().into();
                    }
                }
            }
        })
        .unwrap();
    let taken = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(taken) = trial.local.state().points[&PointId::from("p-old-disk")]
                .taken
                .clone()
            {
                return taken;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("taken, never waiting for the old disk");
    assert!(
        !taken
            .disks
            .iter()
            .any(|disk| disk.name == BlockName::from("data")),
        "the disk exchanged since is not in the point: {:?}",
        taken.disks
    );
    trial.end().await;
}

/// Stops `name` with a grace of 7 s, and waits until it is stopped.
async fn stopped_gently(trial: &Trial, name: &str) {
    change_named(&trial.local, name, &|m| {
        m.gently = Some(Duration::from_secs(7))
    });
    want(
        &trial.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&trial.local, phase_of(name, Phase::Stopped)).await;
}

/// A stop that is not forced lets a paused machine shut down: its init is
/// asked to, with the stop's grace, as for a running machine.
#[tokio::test]
async fn a_paused_machine_stopped_without_force_is_let_shut_down() {
    let name = "stopped-while-paused";
    let trial = running_named(name, None).await;
    want(
        &trial.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    let before = trial.processes.stops.lock().unwrap().len();
    stopped_gently(&trial, name).await;
    assert_eq!(
        &trial.processes.stops.lock().unwrap()[before..],
        [7.0],
        "init is asked to shut the paused machine down, with the stop's grace"
    );
    trial.end().await;
}

/// A stop that is not forced, met by a hibernation under way, lets the
/// machine shut down where it runs: its init is asked to, with the stop's
/// grace.
#[tokio::test]
async fn a_machine_stopped_without_force_while_it_hibernates_is_let_shut_down() {
    let name = "stopped-while-hibernating";
    let trial = running_named(name, None).await;
    trial.here.lock().unwrap().saving_slowly = true;
    want(
        &trial.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let state = trial.local.state();
    assert_eq!(
        state.machines[&MachineId::from(name)].wanted,
        Phase::Hibernated,
        "the hibernation is under way"
    );
    let before = trial.processes.stops.lock().unwrap().len();
    stopped_gently(&trial, name).await;
    assert_eq!(
        &trial.processes.stops.lock().unwrap()[before..],
        [7.0],
        "init is asked to shut the machine down, with the stop's grace"
    );
    trial.end().await;
}

/// A stop that is not forced, met by a capture's hold, lets the machine shut
/// down as a running one: the hold ends or is called off, and its init is
/// asked to, with the stop's grace.
#[tokio::test]
async fn a_machine_stopped_without_force_during_a_capture_s_hold_is_let_shut_down() {
    let name = "stopped-while-captured";
    let trial = running_named(name, None).await;
    trial.here.lock().unwrap().freezing_slowly = true;
    want(
        &trial.local,
        Want::Capture {
            machine: name.into(),
            point: "p-held".into(),
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = trial.processes.stops.lock().unwrap().len();
    stopped_gently(&trial, name).await;
    assert_eq!(
        &trial.processes.stops.lock().unwrap()[before..],
        [7.0],
        "init is asked to shut the machine down, with the stop's grace"
    );
    trial.end().await;
}

/// A capture asked once a disk was given to a paused machine waits until
/// the disk is the machine's, saying so: it is never taken without a disk
/// its point names that is still coming. Resumed, the machine is given the
/// disk and the point is taken with it.
#[tokio::test]
async fn a_capture_after_a_plug_while_paused_waits_for_the_disk_and_is_then_taken_with_it() {
    let name = "captured-after-a-plug-while-paused";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    data_plugged(&trial, name);
    captured(&trial, name, "p-paused-plug").await;
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        "its capture as point p-paused-plug has not gone through yet, and is tried again: a change made while it was paused has not taken effect: resume it first"
    );
    assert!(
        trial.local.state().points[&PointId::from("p-paused-plug")]
            .taken
            .is_none()
    );
    wanted_in(&trial, name, Phase::Running).await;
    let taken = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(taken) = trial.local.state().points[&PointId::from("p-paused-plug")]
                .taken
                .clone()
            {
                return taken;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("taken once the machine runs with its disk");
    assert!(
        taken
            .disks
            .iter()
            .any(|disk| disk.name == BlockName::from("data")),
        "taken with the disk its point names: {:?}",
        taken.disks
    );
    trial.end().await;
}

/// `name` running with the block data, and the net eth2, then paused.
async fn paused_with_data_and_eth2(trial: &Trial, name: &str) {
    data_plugged(trial, name);
    change_named(&trial.local, name, &|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    until_did(&trial.processes, name, |did| {
        did.contains(&Did::Plugged("data".into())) && did.contains(&Did::Plugged("eth2".into()))
    })
    .await;
    wanted_in(trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
}

/// Asks a capture `point` of `name` and waits until it says why it waits:
/// the words, and whether it was taken meanwhile.
async fn capture_waits_with(trial: &Trial, name: &str, point: &str) -> (String, bool) {
    captured(trial, name, point).await;
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the capture {point} never says why it waits"));
    let taken = trial.local.state().points[&PointId::from(point)]
        .taken
        .is_some();
    (said, taken)
}

fn waits_while_paused(point: &str) -> String {
    format!(
        "its capture as point {point} has not gone through yet, and is tried again: a change made while it was paused has not taken effect: resume it first"
    )
}

/// A capture asked once a disk was taken from a paused machine waits, saying
/// so: the machine still has the disk, which its point does not name.
#[tokio::test]
async fn a_capture_after_an_unplug_while_paused_waits_and_says_so() {
    let name = "captured-after-an-unplug-while-paused";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    paused_with_data_and_eth2(&trial, name).await;
    change_named(&trial.local, name, &|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting(name, &[]));
    });
    assert_eq!(
        capture_waits_with(&trial, name, "p-paused-unplug").await,
        (waits_while_paused("p-paused-unplug"), false)
    );
    trial.end().await;
}

/// A capture asked once a net was given to a paused machine waits for it,
/// saying so.
#[tokio::test]
async fn a_capture_after_a_net_given_while_paused_waits_and_says_so() {
    let name = "captured-after-a-net-given-while-paused";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    change_named(&trial.local, name, &|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    assert_eq!(
        capture_waits_with(&trial, name, "p-paused-net").await,
        (waits_while_paused("p-paused-net"), false)
    );
    trial.end().await;
}

/// A capture asked once a net was taken from a paused machine waits, saying
/// so: the machine still has the net, which its point does not name.
#[tokio::test]
async fn a_capture_after_a_net_taken_while_paused_waits_and_says_so() {
    let name = "captured-after-a-net-taken-while-paused";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    paused_with_data_and_eth2(&trial, name).await;
    change_named(&trial.local, name, &|m| {
        m.shape.nets.retain(|net| net.name != NetName::from("eth2"));
    });
    assert_eq!(
        capture_waits_with(&trial, name, "p-paused-net-gone").await,
        (waits_while_paused("p-paused-net-gone"), false)
    );
    trial.end().await;
}

/// A capture asked of a running machine whose disk the record has and its
/// vmm has not plugged yet waits for the disk, saying so; once the plug
/// goes through, the point is taken with the disk.
#[tokio::test]
async fn a_capture_of_a_running_machine_waits_for_a_plug_not_made_yet_and_is_then_taken_with_it() {
    let name = "captured-before-a-plug-answers";
    let trial = running_named(name, None).await;
    trial.local.at_the_tenth_rules();
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    let refusing = |refuses: bool| {
        trial
            .processes
            .running
            .lock()
            .unwrap()
            .values()
            .for_each(|(_, vmm)| vmm.0.lock().unwrap().refuses_plugs = refuses);
    };
    refusing(true);
    data_plugged(&trial, name);
    captured(&trial, name, "p-plug-not-yet").await;
    let id = MachineId::from(name);
    let said = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(words) = waiting::reason(&id, waiting::Source::Capture) {
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the capture says why it waits");
    assert_eq!(
        said,
        "its capture as point p-plug-not-yet has not gone through yet, and is tried again: its disk data has not been given to it yet"
    );
    assert!(
        trial.local.state().points[&PointId::from("p-plug-not-yet")]
            .taken
            .is_none()
    );
    refusing(false);
    change_named(&trial.local, name, &|_| {});
    let taken = tokio::time::timeout(Duration::from_secs(9), async {
        loop {
            if let Some(taken) = trial.local.state().points[&PointId::from("p-plug-not-yet")]
                .taken
                .clone()
            {
                return taken;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("taken once the plug goes through");
    assert!(
        taken
            .disks
            .iter()
            .any(|disk| disk.name == BlockName::from("data")),
        "taken with the disk: {:?}",
        taken.disks
    );
    assert!(did_of(&trial.processes, name).contains(&Did::Plugged("data".into())));
    trial.end().await;
}

/// `name` paused, hibernated, and woken: the blocks and nets its vmm held
/// when it saved the machine, and what the vmm that woke it did.
async fn hibernated_and_woken(trial: &Trial, name: &str) -> (Vec<String>, Vec<Did>) {
    wanted_in(trial, name, Phase::Hibernated).await;
    tokio::time::timeout(Duration::from_secs(9), async {
        while trial.local.state().machines[&MachineId::from(name)].phase != Phase::Hibernated {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "{name} is never hibernated: {:?}",
            waiting::reason(&MachineId::from(name), waiting::Source::Hibernation)
        )
    });
    let (blocks, nets) = super::SAVED_DEVICES
        .lock()
        .unwrap()
        .get(name)
        .cloned()
        .expect("its vmm saved it");
    wanted_in(trial, name, Phase::Running).await;
    want(&trial.local, phase_of(name, Phase::Running)).await;
    (
        blocks.into_iter().chain(nets).collect(),
        did_of(&trial.processes, name),
    )
}

/// A paused machine given a disk, then hibernated, is saved as its vmm holds
/// it, without the disk; woken, it is given the disk and init mounts it
/// where it was asked, as a resume would have given it.
#[tokio::test]
async fn a_paused_machine_given_a_disk_is_hibernated_as_held_and_given_it_at_its_wake() {
    let name = "hibernated-as-held-disk-given";
    let trial = running_named(name, None).await;
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    data_plugged(&trial, name);
    let (saved, _) = hibernated_and_woken(&trial, name).await;
    assert_eq!(
        saved,
        ["root", "eth0"],
        "saved without the disk given while paused"
    );
    let plugged = Did::Plugged("data".into());
    until_did(&trial.processes, name, |did| {
        after(did, &plugged, &began(&["eth0"], &["data"]))
    })
    .await;
    trial.end().await;
}

/// A paused machine whose disk is taken from it, then hibernated: the
/// hibernation waits, saying so, since only a guest that runs lets go of the
/// disk and writes out what it held for it. The disk is not let go, nothing
/// is saved; once the machine is resumed the disk leaves, and the
/// hibernation goes through without it.
#[tokio::test]
async fn a_paused_machine_whose_disk_is_taken_waits_to_hibernate_until_the_disk_has_left() {
    let name = "hibernated-as-held-disk-taken";
    let trial = running_named(name, None).await;
    data_plugged(&trial, name);
    let mounted = began(&["eth0"], &["data"]);
    until_did(&trial.processes, name, |did| did.contains(&mounted)).await;
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    change_named(&trial.local, name, &|m| {
        m.disks.retain(|disk| disk.name != BlockName::from("data"));
        m.begin = Some(begin_mounting(name, &[]));
    });
    wanted_in(&trial, name, Phase::Hibernated).await;
    assert_eq!(
        hibernation_waits(name).await,
        "its hibernation waits: a change made while it was paused has not taken effect: resume it first"
    );
    let data = format!("{name}.data");
    assert!(
        !trial.here.lock().unwrap().dropped.contains(&data),
        "the disk is not let go while its guest may still hold it"
    );
    assert!(
        super::SAVED_DEVICES.lock().unwrap().get(name).is_none(),
        "nothing is saved"
    );
    wanted_in(&trial, name, Phase::Running).await;
    want(&trial.local, phase_of(name, Phase::Running)).await;
    until_did(&trial.processes, name, |did| {
        did.contains(&Did::Unplugged("data".into()))
    })
    .await;
    wanted_in(&trial, name, Phase::Hibernated).await;
    want(&trial.local, phase_of(name, Phase::Hibernated)).await;
    let (blocks, _) = super::SAVED_DEVICES.lock().unwrap()[name].clone();
    assert_eq!(blocks, ["root"], "saved once the disk has left");
    trial.end().await;
}

/// A disk taken from a running machine that its guest has not let go of yet
/// (a file open on it), the machine then paused and hibernated: the
/// hibernation waits for the disk, as for any disk taken, and the disk is not
/// let go mid-release.
#[tokio::test]
async fn a_disk_taken_before_a_pause_and_still_held_holds_the_paused_machine_s_hibernation() {
    let name = "hibernated-as-held-disk-in-use";
    let trial = running_named(name, None).await;
    data_in_use_unplugged(&trial, name).await;
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    wanted_in(&trial, name, Phase::Hibernated).await;
    assert_eq!(
        hibernation_waits(name).await,
        "its hibernation waits: a change made while it was paused has not taken effect: resume it first"
    );
    assert!(
        !trial
            .here
            .lock()
            .unwrap()
            .dropped
            .contains(&format!("{name}.data")),
        "the disk is not let go mid-release"
    );
    assert!(
        super::SAVED_DEVICES.lock().unwrap().get(name).is_none(),
        "nothing is saved"
    );
    trial.end().await;
}

/// A paused machine given a net, then hibernated, is saved without it;
/// woken, it is given the net and init is told of it.
#[tokio::test]
async fn a_paused_machine_given_a_net_is_hibernated_as_held_and_given_it_at_its_wake() {
    let name = "hibernated-as-held-net-given";
    let trial = running_named(name, None).await;
    until_did(&trial.processes, name, |did| {
        did.contains(&began(&["eth0"], &[]))
    })
    .await;
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    change_named(&trial.local, name, &|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    let (saved, _) = hibernated_and_woken(&trial, name).await;
    assert_eq!(
        saved,
        ["root", "eth0"],
        "saved without the net given while paused"
    );
    let plugged = Did::Plugged("eth2".into());
    until_did(&trial.processes, name, |did| {
        after(did, &plugged, &began(&["eth0", "eth2"], &[]))
    })
    .await;
    trial.end().await;
}

/// A paused machine whose net is taken from it, then hibernated, is saved
/// with the net; woken, what stands in for the net is taken away.
#[tokio::test]
async fn a_paused_machine_whose_net_is_taken_is_hibernated_as_held_and_loses_it_at_its_wake() {
    let name = "hibernated-as-held-net-taken";
    let trial = running_named(name, None).await;
    change_named(&trial.local, name, &|m| {
        m.shape.nets.push(Net {
            name: "eth2".into(),
            address: "10.64.2.3".into(),
            scope: None,
            routes: Vec::new(),
        });
    });
    until_did(&trial.processes, name, |did| {
        did.contains(&Did::Plugged("eth2".into()))
    })
    .await;
    wanted_in(&trial, name, Phase::Paused).await;
    want(&trial.local, phase_of(name, Phase::Paused)).await;
    change_named(&trial.local, name, &|m| {
        m.shape.nets.retain(|net| net.name != NetName::from("eth2"));
    });
    let (saved, _) = hibernated_and_woken(&trial, name).await;
    assert_eq!(
        saved,
        ["root", "eth0", "eth2"],
        "saved with the net its vmm held"
    );
    until_did(&trial.processes, name, |did| {
        did.contains(&Did::Unplugged("eth2".into()))
    })
    .await;
    trial.end().await;
}

/// A capture asked of a machine that is only starting, its init not yet
/// begun on what it runs, is taken only once it has begun: a point taken
/// before would carry on a machine that never begins.
#[tokio::test]
async fn a_capture_asked_as_a_machine_starts_is_taken_only_once_it_has_begun() {
    let name = "captured-as-it-starts";
    super::ended::begin_later(name, true);
    let trial = started_named(name, None).await;
    trial.local.at_the_tenth_rules();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !trial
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
                    .is_some_and(|(held, _)| held.id == name)
            })
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a vmm holds the machine");
    captured(&trial, name, "p-as-it-starts").await;
    names_its_disks(&trial, "p-as-it-starts");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = did_of(&trial.processes, name);
    assert!(
        !before.iter().any(|did| matches!(did, Did::Saved(_))),
        "the point was taken before its machine began: {before:?}"
    );
    super::ended::begin_later(name, false);
    let did = until_did(&trial.processes, name, |did| {
        did.iter().any(|did| matches!(did, Did::Saved(_)))
    })
    .await;
    let began = did.iter().position(|did| matches!(did, Did::Began { .. }));
    let saved = did.iter().position(|did| matches!(did, Did::Saved(_)));
    assert!(
        began.is_some_and(|began| saved.is_some_and(|saved| began < saved)),
        "taken only once begun: {did:?}"
    );
    trial.end().await;
}

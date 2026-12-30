//! A machine whose vmm ends as the machine starts, before it has run: its
//! waiting words say that its worker could not start it, how many times and
//! since when, why, and when it is started next; it is started again less
//! and less often, and no more once it is wanted stopped.

use super::*;

const CRASH: &str = "cannot run a processor: Function not implemented (os error 38)";

/// The cluster as its leader keeps it: a machine said stopped while it was
/// short of what is wanted stays wanted as it was, on the worker it was on,
/// and is started again.
struct Leader {
    local: Arc<Local>,
}

impl Cluster for Leader {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn rules(&self) -> u32 {
        self.local.rules()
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
        if let Change::Transition {
            machine,
            to: Phase::Stopped,
            ..
        } = &change
        {
            let short = self
                .local
                .state()
                .machines
                .get(machine)
                .filter(|found| found.phase != found.wanted)
                .map(|found| (found.wanted, found.on.clone()));
            if let Some((wanted, on)) = short {
                self.local
                    .change(|state| {
                        state.apply(&change).expect("the change applies");
                        if let Some(found) = state.machines.get_mut(machine) {
                            found.wanted = wanted;
                            found.on = on;
                        }
                    })
                    .unwrap();
                return;
            }
        }
        self.local.register(change);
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

    async fn room(&self) -> Result<(), String> {
        self.local.room().await
    }
}

/// A worker with one machine `name` whose command init does not begin, and
/// whose vmms end it as it starts, with `why_ended` as their reason.
struct Ending {
    _directory: tempfile::TempDir,
    local: Arc<Local>,
    processes: Arc<FakeProcesses>,
    id: MachineId,
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    serving: tokio::task::JoinHandle<Result<(), virtax_program::Error>>,
}

impl Ending {
    async fn start(name: &str, why_ended: Option<&str>) -> Self {
        Self::with(name, |starts| {
            *starts.ending.lock().unwrap() = Some(why_ended.map(String::from));
        })
        .await
    }

    /// A worker with one machine `name` whose command init does not begin,
    /// whose vmms start as `set` has them.
    async fn with(name: &str, set: impl FnOnce(&StartsOf)) -> Self {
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
        let processes = Arc::new(FakeProcesses::default());
        processes
            .silent
            .store(true, std::sync::atomic::Ordering::Release);
        set(&processes.starts);
        let root = VolumeName::from(format!("{name}.root").as_str());
        want(
            &local,
            Want::Volume {
                volume: root.clone(),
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
                    nets: eth0("10.64.0.3"),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: root,
                }],
                begin: None,
            },
        )
        .await;
        let id = MachineId::from(name);
        local
            .change(|state| {
                if let Some(machine) = state.machines.get_mut(&id) {
                    machine.begin = Some(begin_of(name, &[]));
                }
            })
            .unwrap();
        let worker = Worker::new(Parts {
            cluster: Arc::new(Leader {
                local: local.clone(),
            }),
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
        Self {
            _directory: directory,
            local,
            processes,
            id,
            stop,
            working,
            serving,
        }
    }

    fn starts(&self) -> usize {
        self.processes
            .starts
            .asked
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The machine's waiting words of an end at its start, once they say
    /// `times`, with the instant they were first seen so.
    async fn words(&self, times: &str) -> (String, Instant) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(words) = waiting::reason(&self.id, waiting::Source::Ended)
                    && words.contains(&format!(", {times} since "))
                {
                    return (words, Instant::now());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the machine's waiting never says {times}"))
    }

    async fn end(self) {
        self.stop.cancel();
        self.working.await.unwrap().unwrap();
        let _ = self.serving.await;
    }
}

/// Why the words say the vmm ended, in "its worker could not start it,
/// {times} since HH:MM UTC{why}; it is started again at HH:MM UTC", where
/// the time it is started again at is a time of day within a second of the
/// words being seen, as the pauses here are.
fn why_said(words: &str, times: &str) -> String {
    let start = format!("its worker could not start it, {times} since ");
    let rest = words
        .strip_prefix(&start)
        .unwrap_or_else(|| panic!("{words:?} begins {start:?}"));
    let (since, rest) = rest.split_at(9);
    assert!(
        since.ends_with(" UTC")
            && since.as_bytes()[2] == b':'
            && since[..5]
                .bytes()
                .enumerate()
                .all(|(at, byte)| at == 2 || byte.is_ascii_digit()),
        "{words:?} says since when as HH:MM UTC"
    );
    let (why, next) = rest
        .rsplit_once("; it is started again at ")
        .unwrap_or_else(|| panic!("{words:?} says at what time it is started again"));
    let now = SystemTime::now();
    let near = [
        now - Duration::from_secs(1),
        now,
        now + Duration::from_secs(1),
    ]
    .map(of_day);
    assert!(
        near.iter().any(|near| near == next),
        "{words:?} says it is started again at {next}, not about now ({near:?})"
    );
    why.to_owned()
}

#[tokio::test]
async fn a_machine_whose_vmm_ends_as_it_starts_says_so_and_is_started_again_less_and_less_often() {
    let ending = Ending::start("ends-as-it-starts", Some(CRASH)).await;

    let (once, first) = ending.words("once").await;
    assert_eq!(why_said(&once, "once"), format!(": {CRASH}"));
    assert_eq!(ending.starts(), 1);
    let (twice, second) = ending.words("2 times").await;
    assert_eq!(why_said(&twice, "2 times"), format!(": {CRASH}"));
    assert_eq!(ending.starts(), 2);
    let (thrice, third) = ending.words("3 times").await;
    assert_eq!(why_said(&thrice, "3 times"), format!(": {CRASH}"));
    assert_eq!(ending.starts(), 3);
    assert_eq!(
        once.split(" since ").nth(1).map(|at| &at[..9]),
        thrice.split(" since ").nth(1).map(|at| &at[..9]),
        "since when is the time of the first end"
    );
    let (between_first, between_second) = (second - first, third - second);
    assert!(
        between_first >= Duration::from_millis(200),
        "started again after {between_first:?}, before the 200 ms it said"
    );
    assert!(
        between_second >= Duration::from_millis(400),
        "started again after {between_second:?}, before the 400 ms it said"
    );
    assert!(
        between_second > between_first,
        "the time between starts grows: {between_first:?}, then {between_second:?}"
    );
    let state = ending.local.state();
    let machine = &state.machines[&ending.id];
    assert_eq!(
        (machine.phase, machine.wanted),
        (Phase::Stopped, Phase::Running),
        "the machine is not as it is wanted"
    );

    *ending.processes.starts.ending.lock().unwrap() = None;
    ending
        .processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    want(&ending.local, phase_of("ends-as-it-starts", Phase::Running)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while waiting::holds(&ending.id, waiting::Source::Ended) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the words go once the machine runs");
    assert_eq!(ending.starts(), 4);
    assert_eq!(
        waiting::told(&ending.id).last(),
        Some(&None),
        "the machine waits for nothing once it runs"
    );

    ending.end().await;
}

#[tokio::test]
async fn a_machine_wanted_stopped_while_its_start_waits_is_stopped_at_once_and_not_started_again() {
    let ending = Ending::start("ends-then-stopped", Some(CRASH)).await;

    ending.words("3 times").await;
    assert_eq!(ending.starts(), 3);
    let asked = Instant::now();
    ending
        .local
        .change(|state| {
            if let Some(machine) = state.machines.get_mut(&ending.id) {
                machine.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while waiting::holds(&ending.id, waiting::Source::Ended) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the words go once the machine is wanted stopped");
    assert!(
        asked.elapsed() < Duration::from_millis(800),
        "the words went only after {:?}, when the machine was due to be started again",
        asked.elapsed()
    );
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(ending.starts(), 3, "it is not started again");
    let state = ending.local.state();
    let machine = &state.machines[&ending.id];
    assert_eq!(
        (machine.phase, machine.wanted),
        (Phase::Stopped, Phase::Stopped)
    );
    assert_eq!(waiting::told(&ending.id).last(), Some(&None));

    ending.end().await;
}

#[tokio::test]
async fn a_vmm_of_an_older_build_gives_no_reason_and_the_words_are_said_without_one() {
    let ending = Ending::start("ends-with-no-reason", None).await;

    let (once, _) = ending.words("once").await;
    assert_eq!(
        why_said(&once, "once"),
        "",
        "a vmm of an older build gives no reason"
    );

    ending.end().await;
}

#[test]
fn the_words_say_the_times_the_reason_and_at_what_time_it_is_started_next() {
    let at = |hours: u64, minutes: u64, seconds: u64| {
        SystemTime::UNIX_EPOCH + Duration::from_secs(hours * 3600 + minutes * 60 + seconds)
    };
    let since = at(21, 2, 41);
    assert_eq!(
        could_not_start(4, since, Some(CRASH), at(21, 9, 5)),
        format!(
            "its worker could not start it, 4 times since 21:02 UTC: {CRASH}; it is started again at 21:09 UTC"
        )
    );
    assert_eq!(
        could_not_start(
            2,
            since,
            Some("the machine switched itself off"),
            at(21, 3, 0)
        ),
        "its worker could not start it, 2 times since 21:02 UTC: the machine switched itself off; it is started again at 21:03 UTC"
    );
    assert_eq!(
        could_not_start(1, since, None, at(23, 59, 59)),
        "its worker could not start it, once since 21:02 UTC; it is started again at 23:59 UTC"
    );
    assert_eq!(
        could_not_start(5, since, Some(""), at(24, 0, 6)),
        "its worker could not start it, 5 times since 21:02 UTC; it is started again at 00:00 UTC"
    );
}

/// A start the vmm refuses because this host's KVM does not take a register
/// the machine's state holds (a wake, or a start from a point, placed on a
/// host that lacks it): counted as an end at the start, the register named
/// in the reason, and never a plain failure tried again for ever.
#[tokio::test]
async fn a_start_refused_for_a_register_this_host_does_not_take_ends_at_the_start() {
    let ending = Ending::with("register-not-taken", |starts| {
        *starts.not_taken.lock().unwrap() = Some(String::from("MSR 0x3a"));
    })
    .await;
    let (once, _) = ending.words("once").await;
    assert_eq!(
        why_said(&once, "once"),
        ": this host does not take the machine's MSR 0x3a"
    );
    let state = ending.local.state();
    let machine = &state.machines[&ending.id];
    assert_eq!(
        (machine.phase, machine.wanted),
        (Phase::Stopped, Phase::Running)
    );
}

/// A start the vmm refuses because it cannot build the machine on its host,
/// as one without vhost-net: counted as an end at the start, with the vmm's
/// reason, and started again less and less often, past the tries that end
/// other failed work.
#[tokio::test]
async fn a_start_the_vmm_cannot_build_is_counted_as_an_end_at_the_start() {
    const NO_VHOST: &str =
        "cannot open /dev/vhost-net for the net eth0: No such file or directory (os error 2)";
    let ending = Ending::with("cannot-be-built", |starts| {
        *starts.cannot_build.lock().unwrap() = Some(String::from(NO_VHOST));
    })
    .await;

    let (once, _) = ending.words("once").await;
    assert_eq!(why_said(&once, "once"), format!(": {NO_VHOST}"));
    let (five, _) = ending.words("5 times").await;
    assert_eq!(why_said(&five, "5 times"), format!(": {NO_VHOST}"));
    assert!(
        ending.starts() >= 5,
        "it is started again past the tries that end other failed work"
    );
    assert!(
        !waiting::holds(&ending.id, waiting::Source::Worker),
        "only the words of the end at the start are said"
    );
    let state = ending.local.state();
    let machine = &state.machines[&ending.id];
    assert_eq!(
        (machine.phase, machine.wanted),
        (Phase::Stopped, Phase::Running)
    );

    *ending.processes.starts.cannot_build.lock().unwrap() = None;
    ending
        .processes
        .silent
        .store(false, std::sync::atomic::Ordering::Release);
    want(&ending.local, phase_of("cannot-be-built", Phase::Running)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while waiting::holds(&ending.id, waiting::Source::Ended) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the words go once the machine runs");

    ending.end().await;
}

/// A start the vmm cannot build while the record says the machine runs, as
/// on a worker a machine is carried on to or whose vmm went: no end at its
/// start, but failed work, backed off and given up as any is, and said in
/// the worker's words, never started again at every pass.
#[tokio::test]
async fn a_start_the_vmm_cannot_build_while_the_record_says_it_runs_is_failed_work() {
    const NO_VHOST: &str =
        "cannot open /dev/vhost-net for the net eth0: No such file or directory (os error 2)";
    let ending = Ending::with("cannot-be-built-running", |starts| {
        *starts.cannot_build.lock().unwrap() = Some(String::from(NO_VHOST));
    })
    .await;

    ending.words("once").await;
    let before = ending.starts();
    ending
        .local
        .change(|state| {
            if let Some(machine) = state.machines.get_mut(&ending.id) {
                machine.phase = Phase::Running;
            }
        })
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let tried = ending.starts() - before;
    assert!(
        tried <= TRIES as usize,
        "{tried} starts in 2 s: started again at every pass"
    );
    assert!(
        !waiting::holds(&ending.id, waiting::Source::Ended),
        "a machine the record says runs has no end at its start"
    );
    assert_eq!(
        waiting::reason(&ending.id, waiting::Source::Worker),
        Some(format!("the vmm cannot build the machine: {NO_VHOST}")),
        "the failed start is said in the worker's words"
    );

    ending.end().await;
}

/// The calls-off this worker reported of `id`, in order.
fn called_off(local: &Local, id: &MachineId) -> Vec<(crate::state::Doing, String)> {
    local
        .registered()
        .into_iter()
        .filter_map(|change| match change {
            Change::Stayed {
                machine,
                doing,
                why,
                ..
            } if machine == *id => Some((doing, why)),
            _ => None,
        })
        .collect()
}

/// From the eleventh rules, a machine whose vmm ends as it starts five times
/// in a row has its start called off, with why the vmm ended, and is wanted
/// stopped: it is not started a sixth time.
#[tokio::test]
async fn from_the_eleventh_rules_a_start_that_ends_five_times_in_a_row_is_called_off() {
    let ending = Ending::with("gives-up", |starts| {
        *starts.ending.lock().unwrap() = Some(Some(String::from(CRASH)));
    })
    .await;
    ending.local.at_the_eleventh_rules();
    let given_up = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let off = called_off(&ending.local, &ending.id);
            if !off.is_empty() {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is called off");
    assert_eq!(
        given_up,
        [(
            crate::state::Doing::Start,
            format!("its vmm ended as it started, 5 times in a row: {CRASH}")
        )]
    );
    assert_eq!(ending.starts(), 5);
    assert_eq!(
        ending.local.state().machines[&ending.id].wanted,
        Phase::Stopped,
        "the machine is wanted stopped"
    );
    assert_eq!(waiting::reason(&ending.id, waiting::Source::Ended), None);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(ending.starts(), 5, "nothing starts it again by itself");
    ending.end().await;
}

/// Has the vmm of the machine that runs end it by a fault, as a vmm does
/// when a processor cannot run.
fn crash(ending: &Ending) {
    let running = ending.processes.running.lock().unwrap();
    for (_, vmm) in running.values() {
        let mut held = vmm.0.lock().unwrap();
        if let Some((_, phase)) = &mut held.holding {
            *phase = machine::Phase::Stopped.into();
            held.why_ended = Some(String::from(CRASH));
        }
    }
}

async fn runs(ending: &Ending) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while ending.local.state().machines[&ending.id].phase != Phase::Running {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs");
}

/// From the eleventh rules, a machine whose vmm ends by a fault while it
/// runs is stopped and says so: its run is called off with why. Below them
/// it is only stopped, as before.
#[tokio::test]
async fn from_the_eleventh_rules_a_machine_whose_vmm_faults_while_it_runs_says_so() {
    for eleventh in [true, false] {
        let name = if eleventh {
            "faults-eleven"
        } else {
            "faults-ten"
        };
        let ending = Ending::with(name, |_| {}).await;
        if eleventh {
            ending.local.at_the_eleventh_rules();
        } else {
            ending.local.at_the_tenth_rules();
        }
        ending
            .processes
            .silent
            .store(false, std::sync::atomic::Ordering::Release);
        runs(&ending).await;
        crash(&ending);
        let stopped = tokio::time::timeout(Duration::from_secs(10), async {
            while ending.local.state().machines[&ending.id].phase != Phase::Stopped {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(stopped.is_ok(), "{name}: the machine is stopped");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let off = called_off(&ending.local, &ending.id);
        match eleventh {
            true => assert_eq!(
                off,
                [(crate::state::Doing::Run, String::from(CRASH))],
                "{name}"
            ),
            false => assert!(off.is_empty(), "{name}: {off:?}"),
        }
        assert_eq!(
            *ending.processes.ended_as_asked.lock().unwrap(),
            Vec::<PathBuf>::new(),
            "{name}: the vmm of a machine that faulted is not ended as asked: its log is kept"
        );
        ending.end().await;
    }
}

/// Has the host end the vmm of the machine that runs with `signal`, as the
/// kernel's OOM killer ends one with SIGKILL: its process is gone at once,
/// saying nothing.
fn killed(ending: &Ending, signal: i32) {
    let mut running = ending.processes.running.lock().unwrap();
    let sockets: Vec<PathBuf> = running.keys().cloned().collect();
    for socket in sockets {
        if let Some((stop, _)) = running.remove(&socket) {
            ending
                .processes
                .signalled
                .lock()
                .unwrap()
                .insert(socket, signal);
            stop.cancel();
        }
    }
}

/// From the eleventh rules, a machine whose vmm the host ended with a
/// signal the worker did not send is stopped and says so; one the host's
/// OOM killer ended says that it may have been out of memory.
#[tokio::test]
async fn from_the_eleventh_rules_a_machine_whose_vmm_the_host_kills_says_so() {
    for (name, signal, why) in [
        (
            "killed-nine",
            libc::SIGKILL,
            "the host ended the machine's process (SIGKILL); the host may have run out of memory",
        ),
        (
            "killed-term",
            libc::SIGTERM,
            "the host ended the machine's process (SIGTERM)",
        ),
    ] {
        let ending = Ending::with(name, |_| {}).await;
        ending.local.at_the_eleventh_rules();
        ending
            .processes
            .silent
            .store(false, std::sync::atomic::Ordering::Release);
        runs(&ending).await;
        killed(&ending, signal);
        let stopped = tokio::time::timeout(Duration::from_secs(10), async {
            while ending.local.state().machines[&ending.id].phase != Phase::Stopped {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(stopped.is_ok(), "{name}: the machine is stopped");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            called_off(&ending.local, &ending.id),
            [(crate::state::Doing::Run, String::from(why))],
            "{name}"
        );
        ending.end().await;
    }
}

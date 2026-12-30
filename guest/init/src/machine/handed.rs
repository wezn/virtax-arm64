use std::future::Future;
use std::io::{BufRead, BufReader, Read};
use std::os::fd::{IntoRawFd, OwnedFd};
use std::process::{ChildStdin, Command, Stdio as Piped};
use std::time::{Duration, Instant};

use virtax_init_proto::init::Run;

use super::*;

const DEADLINE: Duration = Duration::from_secs(10);
const ALONE: Duration = Duration::from_secs(60);
const ALONE_VARIABLE: &str = "VIRTAX_INIT_TEST_ALONE";
const ROUNDS: usize = 20;

fn passes_alone(test: &str) -> bool {
    let mut child = Command::new(std::env::current_exe().expect("the test's own program"))
        .args(["--exact", &format!("machine::handed::{test}"), "--ignored"])
        .args(["--test-threads=1", "--nocapture"])
        .env(ALONE_VARIABLE, "1")
        .stdout(Piped::piped())
        .spawn()
        .expect("the test's own program runs");
    let pid = child.id();
    let mut output = child.stdout.take().expect("the child's output");
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let watchdog = std::thread::spawn(move || {
        if finished.recv_timeout(ALONE).is_err() {
            // SAFETY: kill takes plain numbers; the child is not waited for until this thread ends.
            unsafe { libc::kill(pid.cast_signed(), libc::SIGKILL) };
        }
    });
    let mut said = String::new();
    let _ = output.read_to_string(&mut said);
    let _ = done.send(());
    let _ = watchdog.join();
    let _ = child.wait();
    said.contains("test result: ok. 1 passed")
}

fn alone() -> bool {
    std::env::var_os(ALONE_VARIABLE).is_some()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

async fn within<T>(what: &str, waited: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, waited)
        .await
        .unwrap_or_else(|_| panic!("{what} is not answered within {DEADLINE:?}"))
}

fn begun() -> BeginRequest {
    BeginRequest {
        machine: "mch_test".into(),
        run: Some(Run {
            command: vec!["/bin/true".into()],
            ..Run::default()
        }),
        ..BeginRequest::default()
    }
}

fn pidfd(pid: i32) -> i32 {
    // SAFETY: pidfd_open takes plain numbers and returns a new descriptor or -1.
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    let pidfd = i32::try_from(pidfd).expect("a descriptor");
    assert!(pidfd >= 0, "{}", io::Error::last_os_error());
    pidfd
}

struct Held {
    command: handoff::Command,
    input: ChildStdin,
}

fn held(script: &str) -> (Held, std::process::ChildStdout) {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let mut child = Command::new("/bin/sh")
        .args(["-c", script])
        .stdin(Piped::piped())
        .stdout(Piped::piped())
        .stderr(Piped::piped())
        .spawn()
        .expect("sh runs");
    let pid = i32::try_from(child.id()).expect("a pid");
    let errors = OwnedFd::from(child.stderr.take().expect("the errors")).into_raw_fd();
    let output = child.stdout.take().expect("the output");
    let held = Held {
        command: handoff::Command {
            pid,
            pidfd: pidfd(pid),
            output: -1,
            errors,
            ended: None,
        },
        input: child.stdin.take().expect("the input"),
    };
    (held, output)
}

fn handed(command: handoff::Command) -> Handoff {
    Handoff {
        begun: Some(begun()),
        runs: 1,
        stopping: true,
        command: Some(command),
        ..Handoff::default()
    }
}

fn exited(pid: i32) {
    // SAFETY: waitid into a local, leaving the child waitable (WNOWAIT).
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            pid.cast_unsigned(),
            &raw mut info,
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    assert_eq!(waited, 0, "{}", io::Error::last_os_error());
}

fn ends_in_the_next_library(handoff: Handoff) {
    runtime().block_on(async {
        let machine = Machine::resume(handoff);
        let mut ends = machine.ends.subscribe();
        within("the end of the handed-over command", async {
            while *ends.borrow_and_update() == 0 {
                ends.changed().await.expect("the machine is kept");
            }
        })
        .await;
        assert!(machine.state().command.is_none());
        let answer = within("stop", machine.stop(0.5)).await;
        assert!(answer.stopped);
    });
}

fn the_command_ends_after_the_hand_off() {
    let (held, output) = held("read line; exit 3");
    let Held { mut command, input } = held;
    command.output = OwnedFd::from(output).into_raw_fd();
    let first = runtime();
    let handoff = first.block_on(async {
        let machine = Machine::resume(handed(command.clone()));
        let handoff = machine.hand_off(true).await;
        drop(input);
        tokio::time::sleep(Duration::from_millis(300)).await;
        handoff
    });
    first.shutdown_timeout(Duration::from_secs(2));
    ends_in_the_next_library(handoff);
}

fn the_command_ends_between_the_libraries() {
    for _ in 0..ROUNDS {
        let (held, output) = held("read line; exit 3");
        let Held { mut command, input } = held;
        command.output = OwnedFd::from(output).into_raw_fd();
        let first = runtime();
        let handoff = first.block_on(async {
            let machine = Machine::resume(handed(command.clone()));
            machine.hand_off(true).await
        });
        first.shutdown_timeout(Duration::from_secs(2));
        drop(input);
        exited(command.pid);
        ends_in_the_next_library(handoff);
    }
}

struct Sleeper(i32);

impl Drop for Sleeper {
    fn drop(&mut self) {
        // SAFETY: kill takes plain numbers; the pid is the test's own sleep.
        unsafe { libc::kill(self.0, libc::SIGKILL) };
    }
}

fn the_command_never_ends() {
    let (held, output) = held("sleep 1000 & echo $!; read line");
    let Held { mut command, input } = held;
    let mut said = String::new();
    let mut output = BufReader::new(output);
    output.read_line(&mut said).expect("sh says the pid");
    let pid: i32 = said.trim().parse().expect("a pid");
    let _sleeper = Sleeper(pid);
    command.pid = pid;
    command.pidfd = pidfd(pid);
    command.output = OwnedFd::from(output.into_inner()).into_raw_fd();
    runtime().block_on(async {
        let machine = Machine::resume(Handoff {
            stopping: false,
            ..handed(command)
        });
        let started = Instant::now();
        let answer = within("stop", machine.stop(0.5)).await;
        assert!(!answer.stopped, "the machine did not stop whole");
        assert!(started.elapsed() >= Duration::from_millis(500) + KILLED);
        let line = format!(
            "the command (pid {pid}) did not end within {}s of SIGKILL; the disks are let go without it",
            KILLED.as_secs()
        );
        assert!(
            machine.log.read(None).0.iter().any(|said| said.line == line),
            "the machine's log says why"
        );
    });
    drop(input);
}

fn exits(script: &str) -> (i32, ChildStdin) {
    #[expect(
        clippy::zombie_processes,
        reason = "the test's own reaper waits for it"
    )]
    let mut child = Command::new("/bin/sh")
        .args(["-c", script])
        .stdin(Piped::piped())
        .spawn()
        .expect("sh runs");
    let input = child.stdin.take().expect("the input");
    (i32::try_from(child.id()).expect("a pid"), input)
}

fn still_waitable(pid: i32) -> bool {
    // SAFETY: waitid into a local, leaving the child waitable (WNOWAIT).
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            pid.cast_unsigned(),
            &raw mut info,
            libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
        )
    };
    // SAFETY: waitid filled the siginfo of an exited child.
    waited == 0 && unsafe { info.si_pid() } == pid
}

fn a_child_ended_before_watching_began() {
    let (pid, input) = exits("read line; exit 3");
    drop(input);
    exited(pid);
    runtime().block_on(async {
        let children = Children::start([(pid, None)]);
        let status = within("the child's end", children.wait(pid)).await;
        assert_eq!(Ending::of(status), Ending::Code(3));
    });
}

fn a_child_ends_after_the_hand_off() {
    let (pid, input) = exits("read line; exit 3");
    runtime().block_on(async {
        let children = Children::start([(pid, None)]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        children.hand_off();
        drop(input);
        exited(pid);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(children.hand_off().get(&pid), Some(&None));
        assert!(
            still_waitable(pid),
            "the child is left for the next library"
        );
    });
}

const NOBODY: &str = "virtax-test-no-such-user";

fn as_nobody(policy: WhenItEnds) -> Handoff {
    Handoff {
        begun: Some(BeginRequest {
            run: Some(Run {
                command: vec!["/bin/true".into()],
                user: Some(NOBODY.into()),
                when_it_ends: policy.into(),
                ..Run::default()
            }),
            ..begun()
        }),
        ..Handoff::default()
    }
}

fn restarted_as_nobody() -> Handoff {
    as_nobody(WhenItEnds::Restart)
}

async fn waiting_to_try_again() -> Arc<Machine> {
    let machine = Machine::booted(restarted_as_nobody());
    within("the first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    tokio::time::sleep(AGAIN / 3).await;
    machine
}

fn nothing_starts_after_the_hand_off() {
    runtime().block_on(async {
        let machine = waiting_to_try_again().await;
        let handoff = machine.hand_off(true).await;
        assert_eq!(handoff.runs, 1);
        tokio::time::sleep(AGAIN * 2).await;
        assert_eq!(
            machine.state().runs,
            1,
            "the library that handed off starts nothing more"
        );
    });
}

fn the_next_library_tries_again() {
    let first = runtime();
    let handoff = first.block_on(async { waiting_to_try_again().await.hand_off(true).await });
    first.shutdown_timeout(Duration::from_secs(2));
    runtime().block_on(async {
        let machine = Machine::resume(handoff);
        let mut ends = machine.ends.subscribe();
        within("the next try", async {
            while *ends.borrow_and_update() < 2 {
                ends.changed().await.expect("the machine is kept");
            }
        })
        .await;
        assert!(machine.state().runs >= 2);
        let answer = within("stop", machine.stop(0.5)).await;
        assert!(answer.stopped);
    });
}

fn a_failed_start_is_unanswered_at_once() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(async {
            let machine = Machine::booted(restarted_as_nobody());
            {
                let _serial = machine.serial.lock().await;
                machine.run().await;
            }
            let handoff = machine.hand_off(true).await;
            assert_eq!(handoff.command, None);
            assert_eq!(handoff.unanswered, Some(Ending::Code(127).status()));
        });
}

async fn handed_by_an_older_library(policy: WhenItEnds) -> Arc<Machine> {
    Machine::resume(Handoff {
        runs: 1,
        ..as_nobody(policy)
    })
}

fn an_older_library_said_nothing_of_the_end() {
    runtime().block_on(async {
        let restarted = handed_by_an_older_library(WhenItEnds::Restart).await;
        let mut ends = restarted.ends.subscribe();
        within("under restart, the next try", async {
            while *ends.borrow_and_update() < 2 {
                ends.changed().await.expect("the machine is kept");
            }
        })
        .await;
        assert!(restarted.state().runs >= 2);
        assert!(within("stop", restarted.stop(0.5)).await.stopped);

        let stopped = handed_by_an_older_library(WhenItEnds::Stop).await;
        within("under stop, the machine going off", async {
            while !stopped.state().stopping {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert_eq!(stopped.state().runs, 1);

        let unsure = handed_by_an_older_library(WhenItEnds::RestartOnFailure).await;
        tokio::time::sleep(AGAIN * 2).await;
        let state = unsure.state();
        assert_eq!(
            (state.runs, state.stopping),
            (1, false),
            "under restart-on-failure the machine is left as it is: whether the command failed cannot be told"
        );
    });
}

fn a_guest_service_never_ends() {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let mut child = Command::new("/bin/sh")
        .args(["-c", "sleep 1000 & echo $!; read line"])
        .stdin(Piped::piped())
        .stdout(Piped::piped())
        .spawn()
        .expect("sh runs");
    let input = child.stdin.take().expect("the input");
    let mut output = BufReader::new(child.stdout.take().expect("the output"));
    let mut said = String::new();
    output.read_line(&mut said).expect("sh says the pid");
    let service: i32 = said.trim().parse().expect("a pid");
    let _sleeper = Sleeper(service);
    runtime().block_on(async {
        let machine = Machine::resume(Handoff {
            begun: Some(begun()),
            runs: 1,
            services: vec![handoff::Service {
                name: "stuck".into(),
                config: "null".into(),
                pid: Some(service),
                ended: None,
            }],
            ..Handoff::default()
        });
        let answer = within("stop", machine.stop(0.5)).await;
        assert!(!answer.stopped, "the machine did not stop whole");
        let line = format!(
            "the guest service stuck did not end within {}s of SIGKILL; the disks are let go without it",
            KILLED.as_secs()
        );
        assert!(
            machine.log.read(None).0.iter().any(|said| said.line == line),
            "the machine's log says why"
        );
    });
    drop(input);
}

fn a_stranger_is_a_child_of_init() {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let stray = Command::new("/bin/sleep")
        .arg("1000")
        .spawn()
        .expect("sleep runs");
    let _sleeper = Sleeper(i32::try_from(stray.id()).expect("a pid"));
    runtime().block_on(async {
        for policy in [WhenItEnds::Restart, WhenItEnds::Stop] {
            let machine = handed_by_an_older_library(policy).await;
            tokio::time::sleep(AGAIN * 2).await;
            let state = machine.state();
            assert_eq!(
                (state.runs, state.stopping),
                (1, false),
                "under {policy:?} the machine is left as it is"
            );
            drop(state);
            assert!(
                machine
                    .log
                    .read(None)
                    .0
                    .iter()
                    .any(|said| said.line.contains("init has children it was not told of")),
                "the machine's log says why"
            );
        }
    });
}

fn the_machine_stays_busy() {
    runtime().block_on(async {
        let machine = Machine::booted(restarted_as_nobody());
        let held = Arc::clone(&machine);
        let (taken, serial_taken) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _serial = held.serial.lock().await;
            let _ = taken.send(());
            std::future::pending::<()>().await;
        });
        serial_taken.await.expect("the lock is taken");
        let started = Instant::now();
        let handoff = within("the hand-off", machine.hand_off(true)).await;
        assert!(started.elapsed() >= HANDING);
        assert!(started.elapsed() < HANDING + Duration::from_secs(1));
        assert!(handoff.begun.is_some());
        assert!(machine.children.handed());
        assert!(
            machine.children.spawn(|| Ok((0, ()))).is_err(),
            "nothing is started once the library has handed off"
        );
    });
}

const UNRUNNABLE: &str = "/nonexistent/virtax-test-command";

fn unrunnable(policy: WhenItEnds) -> Handoff {
    Handoff {
        begun: Some(BeginRequest {
            run: Some(Run {
                command: vec![UNRUNNABLE.into()],
                user: Some(nix::unistd::getuid().to_string()),
                when_it_ends: policy.into(),
                ..Run::default()
            }),
            ..begun()
        }),
        ..Handoff::default()
    }
}

struct Holding {
    release: std::sync::mpsc::Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl Holding {
    fn children(machine: &Arc<Machine>) -> Self {
        let (held, holding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let machine = Arc::clone(machine);
        let thread = std::thread::spawn(move || {
            let _ = machine.children.spawn(|| {
                let _ = held.send(());
                let _ = released.recv();
                Err::<(i32, ()), _>(io::Error::other("held by the test"))
            });
        });
        holding.recv().expect("the children are held");
        Self { release, thread }
    }

    fn release(self) {
        let _ = self.release.send(());
        self.thread.join().expect("the holder ends");
    }
}

fn a_start_holds_the_children() {
    runtime().block_on(async {
        let machine = Machine::booted(restarted_as_nobody());
        let holding = Holding::children(&machine);
        let started = Instant::now();
        let handoff = within("the hand-off", machine.hand_off(true)).await;
        assert!(started.elapsed() < HANDING + Duration::from_secs(1));
        assert!(handoff.begun.is_some());
        holding.release();
        assert!(
            machine.children.spawn(|| Ok((0, ()))).is_err(),
            "nothing is started once the library has handed off"
        );
    });
}

async fn mid_start(machine: &Arc<Machine>) -> Handoff {
    let holding = Holding::children(machine);
    let running = Arc::clone(machine);
    let run = tokio::spawn(async move {
        let _serial = running.serial.lock().await;
        running.run().await;
    });
    let handoff = within("the hand-off", machine.hand_off(true)).await;
    holding.release();
    within("the start", run).await.expect("the run ends");
    handoff
}

fn a_first_run_is_counted_once_it_ran() {
    let first = runtime();
    let handoff = first.block_on(async {
        let machine = Machine::booted(unrunnable(WhenItEnds::Stop));
        let handoff = mid_start(&machine).await;
        assert_eq!((handoff.runs, handoff.unanswered), (0, None));
        let state = machine.state();
        assert_eq!(
            (state.runs, state.unanswered, state.stopping),
            (0, None, false),
            "a start refused after the hand-off is left to the next library"
        );
        drop(state);
        handoff
    });
    first.shutdown_timeout(Duration::from_secs(2));
    runtime().block_on(async {
        let machine = Machine::resume(handoff);
        let mut ends = machine.ends.subscribe();
        within("the first run in the next library", async {
            while *ends.borrow_and_update() < 1 {
                ends.changed().await.expect("the machine is kept");
            }
        })
        .await;
        assert_eq!(machine.state().runs, 1);
    });
}

fn a_first_run_beside_a_stranger_is_not_made() {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let stray = Command::new("/bin/sleep")
        .arg("1000")
        .spawn()
        .expect("sleep runs");
    let _sleeper = Sleeper(i32::try_from(stray.id()).expect("a pid"));
    runtime().block_on(async {
        let machine = Machine::resume(unrunnable(WhenItEnds::Restart));
        tokio::time::sleep(AGAIN * 2).await;
        assert_eq!(machine.state().runs, 0, "the command is not started");
        assert!(
            machine
                .log
                .read(None)
                .0
                .iter()
                .any(|said| said.line.contains("init has children it was not told of")),
            "the machine's log says why"
        );
    });
}

fn a_retry_carries_its_ending_across() {
    runtime().block_on(async {
        let machine = Machine::booted(unrunnable(WhenItEnds::RestartOnFailure));
        let mut ends = machine.ends.subscribe();
        within("the first run", async {
            let _serial = machine.serial.lock().await;
            machine.run().await;
        })
        .await;
        within("the first end", async {
            while *ends.borrow_and_update() < 1 {
                ends.changed().await.expect("the machine is kept");
            }
        })
        .await;
        let holding = Holding::children(&machine);
        tokio::time::sleep(AGAIN + AGAIN / 2).await;
        let handoff = within("the hand-off", machine.hand_off(true)).await;
        holding.release();
        assert_eq!(handoff.runs, 1);
        assert_eq!(
            handoff.unanswered,
            Some(Ending::Code(127).status()),
            "the ending the retry answers travels to the next library"
        );
    });
}

fn an_end_seen_before_a_hung_start() {
    let (pid, input) = exits("read line; exit 3");
    runtime().block_on(async {
        let machine = Machine::booted(restarted_as_nobody());
        machine.children.adopt(pid, None);
        drop(input);
        let status = within("the child's end", machine.children.wait(pid)).await;
        let holding = Holding::children(&machine);
        let started = Instant::now();
        let seen = machine.children.hand_off();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(
            seen.get(&pid),
            Some(&Some(status)),
            "an end already seen travels however long a start hangs"
        );
        holding.release();
    });
}

fn a_start_finishes_across_the_hand_off() {
    runtime().block_on(async {
        let machine = Machine::booted(restarted_as_nobody());
        let (held, holding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (made, child) = std::sync::mpsc::channel();
        let starting = Arc::clone(&machine);
        let start = std::thread::spawn(move || {
            starting.children.spawn(|| {
                let _ = held.send(());
                let _ = released.recv();
                #[expect(
                    clippy::zombie_processes,
                    reason = "the next library's reaper waits for it"
                )]
                let sleeping = Command::new("/bin/sleep")
                    .arg("1000")
                    .spawn()
                    .expect("sleep runs");
                let pid = i32::try_from(sleeping.id()).expect("a pid");
                let _ = made.send(pid);
                Ok((pid, ()))
            })
        });
        holding.recv().expect("the start is under way");
        let _ = within("the hand-off", machine.hand_off(true)).await;
        let _ = release.send(());
        let started = start.join().expect("the start ends");
        let pid = child.recv().expect("the start made a child");
        let _sleeper = Sleeper(pid);
        assert!(
            started.is_err(),
            "a start that finishes after the hand-off is refused"
        );
        assert!(
            machine.children.hand_off().is_empty(),
            "the child is not watched"
        );
        within("the child's end", async {
            while !std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .is_ok_and(|stat| stat.contains(") Z "))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(strangers(&[]).is_empty(), "an ended child is no stranger");
    });
}

/// Issue 2454: the next library knows which of the machine's interfaces
/// each net is, as the library that handed off knew it, so that a net given
/// another address (a machine carried on from a point) is changed where it
/// is at once.
#[test]
fn the_next_library_knows_which_interface_each_net_is() {
    runtime().block_on(async {
        let machine = Machine::resume(Handoff::default());
        machine.state().known.remember("eth0", 2);
        let handoff = machine.hand_off(true).await;
        let next = Machine::resume(handoff);
        assert_eq!(next.state().known.interface_of("eth0"), Some(2));
    });
}

macro_rules! alone {
    ($test:ident, $inside:ident, $scenario:ident) => {
        #[test]
        fn $test() {
            assert!(
                passes_alone(stringify!($inside)),
                "{} failed in a process of its own",
                stringify!($inside)
            );
        }

        #[test]
        #[ignore = "run in a process of its own: init's children are reaped with waitpid(-1)"]
        fn $inside() {
            if alone() {
                $scenario();
            }
        }
    };
}

alone!(
    a_command_that_ends_after_the_hand_off_is_seen_to_end_by_the_next_library,
    inside_the_command_ends_after_the_hand_off,
    the_command_ends_after_the_hand_off
);
alone!(
    a_command_that_ends_between_two_libraries_is_seen_to_end_by_the_next,
    inside_the_command_ends_between_the_libraries,
    the_command_ends_between_the_libraries
);
alone!(
    stop_is_answered_when_the_command_does_not_end_after_sigkill,
    inside_the_command_never_ends,
    the_command_never_ends
);
alone!(
    a_child_that_ended_before_watching_began_is_seen_to_have_ended,
    inside_a_child_ended_before_watching_began,
    a_child_ended_before_watching_began
);
alone!(
    a_child_that_ends_after_the_hand_off_is_left_for_the_next_library,
    inside_a_child_ends_after_the_hand_off,
    a_child_ends_after_the_hand_off
);
alone!(
    a_library_that_handed_off_starts_nothing_more,
    inside_nothing_starts_after_the_hand_off,
    nothing_starts_after_the_hand_off
);
alone!(
    a_try_waiting_at_the_hand_off_is_made_by_the_next_library,
    inside_the_next_library_tries_again,
    the_next_library_tries_again
);
alone!(
    a_start_that_fails_is_handed_off_as_unanswered_before_its_end_runs,
    inside_a_failed_start_is_unanswered_at_once,
    a_failed_start_is_unanswered_at_once
);
alone!(
    a_command_whose_end_an_older_library_did_not_hand_over_is_done_with_as_its_policy_says,
    inside_an_older_library_said_nothing_of_the_end,
    an_older_library_said_nothing_of_the_end
);
alone!(
    stop_says_the_machine_did_not_stop_whole_when_a_guest_service_does_not_end_after_sigkill,
    inside_a_guest_service_never_ends,
    a_guest_service_never_ends
);
alone!(
    a_lost_end_is_not_acted_on_while_init_has_a_child_it_was_not_told_of,
    inside_a_stranger_is_a_child_of_init,
    a_stranger_is_a_child_of_init
);
alone!(
    the_hand_off_does_not_wait_for_a_busy_machine_for_ever,
    inside_the_machine_stays_busy,
    the_machine_stays_busy
);
alone!(
    the_hand_off_does_not_wait_for_ever_for_a_start_inside_spawn,
    inside_a_start_holds_the_children,
    a_start_holds_the_children
);
alone!(
    a_first_run_cut_off_by_the_hand_off_is_made_by_the_next_library,
    inside_a_first_run_is_counted_once_it_ran,
    a_first_run_is_counted_once_it_ran
);
alone!(
    a_first_run_cut_off_by_the_hand_off_is_not_made_beside_a_stranger,
    inside_a_first_run_beside_a_stranger_is_not_made,
    a_first_run_beside_a_stranger_is_not_made
);
alone!(
    a_retry_cut_off_by_the_hand_off_carries_its_ending_to_the_next_library,
    inside_a_retry_carries_its_ending_across,
    a_retry_carries_its_ending_across
);
alone!(
    an_end_seen_before_a_start_hung_in_spawn_travels_with_the_hand_off,
    inside_an_end_seen_before_a_hung_start,
    an_end_seen_before_a_hung_start
);
alone!(
    a_start_that_finishes_across_the_hand_off_is_ended_and_leaves_no_stranger,
    inside_a_start_finishes_across_the_hand_off,
    a_start_finishes_across_the_hand_off
);

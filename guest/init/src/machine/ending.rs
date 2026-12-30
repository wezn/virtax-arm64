use std::future::Future;
use std::io::Read;
use std::os::fd::{IntoRawFd, OwnedFd};
use std::process::{Command, Stdio as Piped};
use std::time::{Duration, Instant};

use virtax_init_proto::init::Run;

use super::*;

const DEADLINE: Duration = Duration::from_secs(10);
const ALONE: Duration = Duration::from_secs(60);
const NOBODY: &str = "virtax-test-no-such-user";
const ALONE_VARIABLE: &str = "VIRTAX_INIT_TEST_ALONE";

fn passes_alone(test: &str) -> bool {
    let mut child = Command::new(std::env::current_exe().expect("the test's own program"))
        .args(["--exact", &format!("machine::ending::{test}"), "--ignored"])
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

async fn within<T>(what: &str, waited: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, waited)
        .await
        .unwrap_or_else(|_| panic!("{what} is not answered within {DEADLINE:?}"))
}

fn begun(policy: WhenItEnds) -> BeginRequest {
    BeginRequest {
        machine: "mch_test".into(),
        run: Some(Run {
            command: vec!["/bin/true".into()],
            user: Some(NOBODY.into()),
            when_it_ends: policy.into(),
            ..Run::default()
        }),
        ..BeginRequest::default()
    }
}

async fn tries(machine: &Machine, ends: &mut watch::Receiver<u32>, wanted: u32) {
    within(&format!("the command's try {wanted}"), async {
        while *ends.borrow_and_update() < wanted {
            ends.changed().await.expect("the machine is kept");
        }
    })
    .await;
    assert!(machine.state().runs >= wanted.saturating_sub(1));
}

fn said_cannot_run(machine: &Machine) -> usize {
    let line = format!("cannot run the command: the machine has no user {NOBODY}");
    machine
        .log
        .read(None)
        .0
        .iter()
        .filter(|said| said.line == line)
        .count()
}

async fn answers_again_and_stops(machine: &Arc<Machine>) {
    drop(within("a begin that comes again", machine.serial.lock()).await);
    stops(machine).await;
}

async fn stops(machine: &Arc<Machine>) {
    let answer = within("stop", machine.stop(1.0)).await;
    assert!(answer.stopped);
    let runs = machine.state().runs;
    tokio::time::sleep(AGAIN * 3).await;
    assert_eq!(
        machine.state().runs,
        runs,
        "nothing is run once the machine stops"
    );
}

async fn first_run_cannot_start(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        ..Handoff::default()
    });
    let mut ends = machine.ends.subscribe();
    let started = Instant::now();
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    tries(&machine, &mut ends, 3).await;
    assert!(
        started.elapsed() >= AGAIN * 2,
        "the tries are {AGAIN:?} apart"
    );
    answers_again_and_stops(&machine).await;
    assert_eq!(said_cannot_run(&machine), machine.state().runs as usize);
    assert_eq!(
        *machine.ends.borrow(),
        machine.state().runs,
        "one end for each run"
    );
}

async fn restart_cannot_start(policy: WhenItEnds) {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let mut child = Command::new("/bin/sh")
        .args(["-c", "read line; exit 3"])
        .stdin(Piped::piped())
        .stdout(Piped::piped())
        .stderr(Piped::piped())
        .spawn()
        .expect("sh runs");
    let pid = i32::try_from(child.id()).expect("a pid");
    // SAFETY: pidfd_open takes plain numbers and returns a new descriptor or -1.
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    let pidfd = i32::try_from(pidfd).expect("a descriptor");
    assert!(pidfd >= 0, "{}", io::Error::last_os_error());
    let output = OwnedFd::from(child.stdout.take().expect("the output")).into_raw_fd();
    let errors = OwnedFd::from(child.stderr.take().expect("the errors")).into_raw_fd();
    let input = child.stdin.take().expect("the input");
    let machine = Machine::resume(Handoff {
        begun: Some(begun(policy)),
        runs: 1,
        command: Some(handoff::Command {
            pid,
            pidfd,
            output,
            errors,
            ended: None,
        }),
        ..Handoff::default()
    });
    let mut ends = machine.ends.subscribe();
    drop(input);
    tries(&machine, &mut ends, 2).await;
    stops(&machine).await;
    assert_eq!(said_cannot_run(&machine), machine.state().runs as usize - 1);
    assert_eq!(
        *machine.ends.borrow(),
        machine.state().runs,
        "one end for each run"
    );
}

async fn first_run_cannot_start_and_stops(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        ..Handoff::default()
    });
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    within("the machine going off", async {
        while !machine.state().stopping {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    tokio::time::sleep(AGAIN * 2).await;
    assert_eq!(machine.state().runs, 1, "the command is not tried again");
}

fn alone() -> bool {
    std::env::var_os(ALONE_VARIABLE).is_some()
}

macro_rules! alone {
    ($test:ident, $inside:ident, $scenario:ident, $policy:expr) => {
        #[test]
        fn $test() {
            assert!(
                passes_alone(stringify!($inside)),
                "{} failed in a process of its own",
                stringify!($inside)
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "run in a process of its own: init's children are reaped with waitpid(-1)"]
        async fn $inside() {
            if alone() {
                $scenario($policy).await;
            }
        }
    };
}

alone!(
    begin_is_answered_when_the_first_run_cannot_start_under_restart,
    inside_first_run_cannot_start_under_restart,
    first_run_cannot_start,
    WhenItEnds::Restart
);
alone!(
    begin_is_answered_when_the_first_run_cannot_start_under_restart_on_failure,
    inside_first_run_cannot_start_under_restart_on_failure,
    first_run_cannot_start,
    WhenItEnds::RestartOnFailure
);
alone!(
    stop_is_answered_when_a_restart_cannot_start_under_restart,
    inside_restart_cannot_start_under_restart,
    restart_cannot_start,
    WhenItEnds::Restart
);
alone!(
    stop_is_answered_when_a_restart_cannot_start_under_restart_on_failure,
    inside_restart_cannot_start_under_restart_on_failure,
    restart_cannot_start,
    WhenItEnds::RestartOnFailure
);
alone!(
    a_first_run_that_cannot_start_under_stop_stops_the_machine,
    inside_first_run_cannot_start_under_stop,
    first_run_cannot_start_and_stops,
    WhenItEnds::Stop
);

async fn going_off(machine: &Arc<Machine>) -> Duration {
    let since = Instant::now();
    within("the machine going off", async {
        while !machine.state().stopping {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    since.elapsed()
}

fn said_not_taken(machine: &Machine) -> bool {
    machine.log.read(None).0.iter().any(|said| {
        said.line
            .starts_with("the worker did not take how the command ended")
    })
}

fn last_end(machine: &Machine) -> Option<(u64, Ending)> {
    machine
        .told
        .last
        .borrow()
        .map(|(number, ending, _)| (number, ending))
}

/// A command that cannot be started has ended with code 127, the first end;
/// no worker asks, so the machine goes off without being held.
async fn cannot_start_ends_with_127_and_nobody_asks(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        ..Handoff::default()
    });
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    let took = going_off(&machine).await;
    assert_eq!(last_end(&machine), Some((1, Ending::Code(127))));
    assert!(took < HOLD, "not held: {took:?}");
    assert!(!said_not_taken(&machine));
}

/// A worker asks: the machine is held until it asks past the end, and goes
/// off then, without waiting the hold out.
async fn held_until_the_worker_asks_past_the_end(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        ..Handoff::default()
    });
    let asking = tokio::spawn({
        let machine = Arc::clone(&machine);
        async move { machine.told.answer(0).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    let answer = within("the worker's ask", asking).await.unwrap();
    let number = answer.end.expect("the end is told").number;
    assert_eq!(number, 1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !machine.state().stopping,
        "held until the worker asks past the end"
    );
    let again = tokio::spawn({
        let machine = Arc::clone(&machine);
        async move { machine.told.answer(number).await }
    });
    let took = going_off(&machine).await;
    again.abort();
    assert!(took < HOLD, "it goes off once heard: {took:?}");
    assert!(!said_not_taken(&machine));
}

/// A worker that asked but does not ask past the end: the machine goes off
/// after the hold, and its log says the end was not taken.
async fn the_hold_runs_out_and_is_said(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        asked: true,
        ..Handoff::default()
    });
    let since = Instant::now();
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    going_off(&machine).await;
    assert!(
        since.elapsed() >= HOLD,
        "held the whole while: {:?}",
        since.elapsed()
    );
    assert!(said_not_taken(&machine));
}

/// Across a library replaced in place: the number, the last end, what was
/// heard and that a worker asks all go to the next library, and an end
/// handed over unanswered is counted once, whether the library before had
/// counted it (this build) or not (a build before ends were counted).
async fn the_ends_go_to_the_next_library(policy: WhenItEnds) {
    let machine = Machine::resume(Handoff {
        ends: 2,
        last_end: Some(Ending::Code(5).status()),
        last_end_goes_off: true,
        heard: 2,
        asked: true,
        ..Handoff::default()
    });
    let answer = machine.told.answer(0).await;
    let end = answer.end.expect("the last end at once");
    assert_eq!((end.number, end.goes_off), (2, true));
    let handed = machine.hand_off(true).await;
    assert_eq!(
        (
            handed.ends,
            handed.last_end,
            handed.heard,
            handed.asked,
            handed.unanswered_counted
        ),
        (2, Some(Ending::Code(5).status()), 2, true, true)
    );
    assert!(handed.last_end_goes_off);
    for (counted, number) in [(true, 3), (false, 4)] {
        let machine = Machine::resume(Handoff {
            begun: Some(begun(policy)),
            runs: 1,
            unanswered: Some(Ending::Code(1).status()),
            unanswered_counted: counted,
            ends: 3,
            last_end: Some(Ending::Code(1).status()),
            heard: 3,
            ..Handoff::default()
        });
        going_off(&machine).await;
        assert_eq!(
            last_end(&machine),
            Some((number, Ending::Code(1))),
            "counted {counted}"
        );
    }
}

/// A command started again when it ends: each end is counted and answered,
/// with goesOff false, and nothing waits on it though a worker asks.
async fn a_restarting_command_s_ends_are_answered_and_not_held(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        asked: true,
        ..Handoff::default()
    });
    let mut ends = machine.ends.subscribe();
    let started = Instant::now();
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    tries(&machine, &mut ends, 3).await;
    assert!(
        started.elapsed() < HOLD,
        "the tries are not held: {:?}",
        started.elapsed()
    );
    let answer = machine.told.answer(0).await;
    let end = answer.end.expect("an end is answered");
    assert!(end.number >= 3, "every end is counted: {}", end.number);
    assert!(!end.goes_off, "the machine goes on");
    assert!(!said_not_taken(&machine));
    stops(&machine).await;
}

/// A command init's own stop ends: its end is counted and answered with
/// goesOff false, for the machine stops because it was asked to, though its
/// whenItEnds would have it go off after an end of its own.
async fn an_end_init_s_stop_brought_about_does_not_go_off(policy: WhenItEnds) {
    #[expect(
        clippy::zombie_processes,
        reason = "the machine's own reaper waits for it"
    )]
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exec sleep 60"])
        .stdout(Piped::piped())
        .stderr(Piped::piped())
        .spawn()
        .expect("sh runs");
    let pid = i32::try_from(child.id()).expect("a pid");
    // SAFETY: pidfd_open takes plain numbers and returns a new descriptor or -1.
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    let pidfd = i32::try_from(pidfd).expect("a descriptor");
    assert!(pidfd >= 0, "{}", io::Error::last_os_error());
    let output = OwnedFd::from(child.stdout.take().expect("the output")).into_raw_fd();
    let errors = OwnedFd::from(child.stderr.take().expect("the errors")).into_raw_fd();
    let machine = Machine::resume(Handoff {
        begun: Some(begun(policy)),
        runs: 1,
        asked: true,
        command: Some(handoff::Command {
            pid,
            pidfd,
            output,
            errors,
            ended: None,
        }),
        ..Handoff::default()
    });
    let answer = within("stop", machine.stop(1.0)).await;
    assert!(answer.stopped);
    let ended = within("the end's answer", machine.told.answer(0)).await;
    let end = ended.end.expect("the end is counted and answered");
    assert_eq!(end.number, 1);
    assert!(!end.goes_off, "the machine was asked to stop");
    assert!(!said_not_taken(&machine), "nothing waited on it");
}

alone!(
    an_end_init_s_own_stop_brought_about_does_not_go_off,
    inside_an_end_init_s_stop_brought_about_does_not_go_off,
    an_end_init_s_stop_brought_about_does_not_go_off,
    WhenItEnds::Stop
);
/// A person's stop asked while the machine is held for its worker is
/// answered without the hold running out: the hold never keeps a stop
/// waiting, and it ends with the stop. Told by what the hold leaves, not by
/// the time: a stop kept waiting is answered only after the hold ran out and
/// said so in the machine's log, so that line is there when the stop is
/// answered; with the stop's notice it never is.
async fn a_stop_during_the_hold_is_answered_at_once(policy: WhenItEnds) {
    let machine = Machine::booted(Handoff {
        begun: Some(begun(policy)),
        asked: true,
        ..Handoff::default()
    });
    within("begin's first run", async {
        let _serial = machine.serial.lock().await;
        machine.run().await;
    })
    .await;
    within("the end", async {
        while machine.told.number() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!machine.state().stopping, "held for the worker");
    let answer = within("stop", machine.stop(1.0)).await;
    assert!(answer.stopped);
    assert!(
        !said_not_taken(&machine),
        "the stop was answered only after the hold ran out"
    );
    tokio::time::sleep(HOLD).await;
    assert!(!said_not_taken(&machine), "the hold ended with the stop");
}

alone!(
    a_stop_asked_while_the_machine_is_held_is_answered_at_once,
    inside_a_stop_during_the_hold_is_answered_at_once,
    a_stop_during_the_hold_is_answered_at_once,
    WhenItEnds::Stop
);
alone!(
    a_restarting_command_s_ends_are_counted_and_answered_and_not_held,
    inside_a_restarting_command_s_ends_are_answered_and_not_held,
    a_restarting_command_s_ends_are_answered_and_not_held,
    WhenItEnds::Restart
);
alone!(
    a_command_that_cannot_start_ends_with_127_and_a_machine_nobody_asks_is_not_held,
    inside_cannot_start_ends_with_127_and_nobody_asks,
    cannot_start_ends_with_127_and_nobody_asks,
    WhenItEnds::Stop
);
alone!(
    a_machine_going_off_is_held_until_its_worker_asks_past_the_end,
    inside_held_until_the_worker_asks_past_the_end,
    held_until_the_worker_asks_past_the_end,
    WhenItEnds::Stop
);
alone!(
    a_machine_going_off_whose_worker_does_not_take_the_end_goes_off_after_the_hold_and_says_so,
    inside_the_hold_runs_out_and_is_said,
    the_hold_runs_out_and_is_said,
    WhenItEnds::Stop
);
alone!(
    the_command_s_ends_go_to_the_next_library_and_an_unanswered_one_is_counted_once,
    inside_the_ends_go_to_the_next_library,
    the_ends_go_to_the_next_library,
    WhenItEnds::Stop
);

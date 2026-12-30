//! `up`'s wait for a worker whose put-away file is being written (worker:keep's `into`): a worker that says nothing
//! is given up on after its 120 s as before; one that writes is waited for while its written figure moves, with a
//! line now and then; one that holds the file's lock and writes no more is given up on, naming the file.

use std::process::Command;
use std::time::{Duration, Instant};

use tempfile::TempDir;

use crate::up::{Next, ReadyWait, WRITING_STILL, Writing, unlooked, writing_look, writing_said};

const GIB: u64 = 1 << 30;
const QUIET: Duration = Duration::from_secs(120);

fn wait(at: Instant) -> ReadyWait {
    ReadyWait::new(
        "worker-0",
        Some("/var/lib/virtax/away/memory"),
        QUIET,
        WRITING_STILL,
        at,
    )
}

fn writing(written: u64) -> Writing {
    Writing::Yes {
        written: Some(written * GIB),
        size: Some(25 * GIB),
    }
}

#[test]
fn a_worker_that_says_nothing_is_given_up_on_after_its_120_s_as_before() {
    let start = Instant::now();
    let mut wait = wait(start);
    assert_eq!(
        wait.next(start + Duration::from_secs(119), Writing::No),
        Next::Wait(None)
    );
    assert_eq!(
        wait.next(start + QUIET, Writing::No),
        Next::GiveUp(
            "timed out waiting for worker 'worker-0' to report healthy capacity to cluster"
                .to_owned()
        )
    );
}

#[test]
fn a_worker_writing_its_put_away_file_is_waited_for_past_120_s_while_its_figure_moves_and_said() {
    let start = Instant::now();
    let mut wait = wait(start);
    let mut lines = Vec::new();
    for (second, written) in (0..=300).step_by(10).zip(0u64..) {
        match wait.next(start + Duration::from_secs(second), writing(written)) {
            Next::Wait(Some(line)) => lines.push(line),
            Next::Wait(None) => {}
            Next::GiveUp(why) => panic!("given up at {second} s while it writes: {why}"),
        }
    }
    assert_eq!(
        lines[0],
        "  worker 'worker-0' writes its put-away file once before it is ready: 0 MiB of 25 GiB"
    );
    assert!(
        lines.contains(
            &"  worker 'worker-0' writes its put-away file once before it is ready: 12 of 25 GiB"
                .to_owned()
        ),
        "{lines:?}"
    );
    assert_eq!(lines.len(), 11, "a line every 30 s: {lines:?}");
    let done = start + Duration::from_secs(310);
    assert_eq!(
        wait.next(done, Writing::No),
        Next::Wait(None),
        "the write ended: the worker is given its time to be ready"
    );
    assert!(matches!(
        wait.next(done + QUIET, Writing::No),
        Next::GiveUp(_)
    ));
}

#[test]
fn a_lock_held_with_no_more_written_is_given_up_on_naming_the_file_and_where_it_stood() {
    let start = Instant::now();
    let mut wait = wait(start);
    assert!(matches!(wait.next(start, writing(3)), Next::Wait(_)));
    assert!(matches!(
        wait.next(start + Duration::from_secs(59), writing(3)),
        Next::Wait(_)
    ));
    assert_eq!(
        wait.next(start + WRITING_STILL, writing(3)),
        Next::GiveUp("worker 'worker-0' holds the lock on its put-away file /var/lib/virtax/away/memory and has written no more of it for 60 s, at 3 of 25 GiB: it is not waited for any longer (journalctl -u virtax-worker on its host says why)".to_owned())
    );
    let mut silent = self::wait(start);
    let held = Writing::Yes {
        written: None,
        size: None,
    };
    assert!(matches!(silent.next(start, held), Next::Wait(_)));
    assert!(
        matches!(
            silent.next(start + Duration::from_secs(119), held),
            Next::Wait(_)
        ),
        "with no figure read, not given up on sooner than before the wait looked at the file"
    );
    assert_eq!(
        silent.next(start + QUIET, held),
        Next::GiveUp("worker 'worker-0' holds the lock on its put-away file /var/lib/virtax/away/memory, and no figure of its writing could be read on its host for 120 s: it is not waited for any longer (journalctl -u virtax-worker on its host says why)".to_owned()),
        "a lock held by what says nothing does not hold up forever"
    );
    let mut once = self::wait(start);
    assert!(matches!(once.next(start, writing(3)), Next::Wait(_)));
    assert!(
        matches!(
            once.next(start + Duration::from_secs(30), held),
            Next::Wait(_)
        ),
        "a look that reads no figure is no move"
    );
    assert_eq!(
        once.next(start + WRITING_STILL, held),
        Next::GiveUp("worker 'worker-0' holds the lock on its put-away file /var/lib/virtax/away/memory and has written no more of it for 60 s, at 3 of 25 GiB: it is not waited for any longer (journalctl -u virtax-worker on its host says why)".to_owned()),
        "once a figure was read, 60 s still as before, at the last figure read"
    );
}

/// What the host's look says, run by sh with stand-ins for sudo, flock, systemctl and journalctl: the file there or
/// not, its lock `held` or free, and the worker's journal `journal`.
fn looked(there: bool, held: bool, journal: &str) -> Writing {
    writing_said(&look(there, held, journal, Stand::All))
}

/// Which of the host's commands the look finds.
#[derive(Clone, Copy, PartialEq)]
enum Stand {
    All,
    NoFlock,
    SudoRefused,
}

fn look(there: bool, held: bool, journal: &str, stand: Stand) -> String {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    std::fs::create_dir(&bin).expect("bin");
    let file = dir.path().join("memory");
    if there {
        std::fs::write(&file, b"").expect("the file");
    }
    crate::stubs::executable(
        &bin.join("sudo"),
        match stand {
            Stand::SudoRefused => "#!/bin/sh\nexit 1\n",
            _ => "#!/bin/sh\n[ \"$1\" = -n ] && shift\nexec \"$@\"\n",
        },
    );
    for tool in ["sed", "grep", "tail", "cat", "test", "true"] {
        let found = ["/usr/bin", "/bin"]
            .iter()
            .map(|dir| std::path::Path::new(dir).join(tool))
            .find(|path| path.exists())
            .expect("the tool");
        crate::stubs::executable(
            &bin.join(tool),
            &format!("#!/bin/sh\nexec {} \"$@\"\n", found.display()),
        );
    }
    if stand != Stand::NoFlock {
        crate::stubs::executable(
            &bin.join("flock"),
            &format!("#!/bin/sh\nexit {}\n", u8::from(held)),
        );
    }
    crate::stubs::executable(&bin.join("systemctl"), "#!/bin/sh\necho 4242\n");
    let journal_file = dir.path().join("journal");
    std::fs::write(&journal_file, journal).expect("the journal");
    crate::stubs::executable(
        &bin.join("journalctl"),
        &format!(
            "#!/bin/sh\ncase \"$*\" in *_PID=4242*) cat {} ;; esac\n",
            journal_file.display()
        ),
    );
    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(writing_look(&file.display().to_string()))
        .env("PATH", bin.display().to_string())
        .output()
        .expect("sh runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_host_says_a_held_lock_and_the_figures_of_the_worker_s_last_line() {
    let journal = "\x1b[2m2026-12-30T01:00:00Z\x1b[0m \x1b[32m INFO\x1b[0m virtax_worker::away: the file to put memory away in is being written once, as it is new \x1b[3mfile\x1b[0m\x1b[2m=\x1b[0m/var/lib/virtax/away/memory \x1b[3mwritten\x1b[0m\x1b[2m=\x1b[0m1073741824 \x1b[3msize\x1b[0m\x1b[2m=\x1b[0m26843545600 \x1b[3mtook_s\x1b[0m\x1b[2m=\x1b[0m7\n\
2026-12-30T01:00:10Z  INFO virtax_worker::away: the file to put memory away in is being written once, as it is new file=/var/lib/virtax/away/memory written=12884901888 size=26843545600 took_s=17 why=new\n";
    assert_eq!(
        looked(true, true, journal),
        Writing::Yes {
            written: Some(12 * GIB),
            size: Some(25 * GIB)
        }
    );
    assert_eq!(
        looked(true, true, ""),
        Writing::Yes {
            written: None,
            size: None
        },
        "held, not said yet"
    );
    assert_eq!(
        looked(true, false, journal),
        Writing::No,
        "a free lock: nothing writes it"
    );
    assert_eq!(
        looked(false, true, journal),
        Writing::No,
        "no file: nothing writes it, and flock makes none"
    );
    let no_flock = look(true, true, journal, Stand::NoFlock);
    assert_eq!(unlooked(&no_flock), Some("the host has no flock(1)"));
    assert_eq!(writing_said(&no_flock), Writing::No);
    let refused = look(true, true, journal, Stand::SudoRefused);
    assert_eq!(unlooked(&refused), Some("sudo -n is refused there"));
    assert_eq!(writing_said(&refused), Writing::No);
    assert_eq!(unlooked(&look(true, true, journal, Stand::All)), None);
}

/// Each wait of `up` for a worker it installed, a single node's among them, is this wait: none gives up on its own
/// 120 s any more.
#[test]
fn every_wait_of_up_for_a_worker_it_installed_waits_for_its_put_away_file() {
    let up = include_str!("up.rs");
    let reconcile = &up[up
        .find("async fn reconcile_workers(")
        .expect("reconcile_workers")..];
    let reconcile = &reconcile[..reconcile.find("\n}\n").expect("its end")];
    assert_eq!(
        reconcile
            .matches("wait_for_worker_ready(session, node).await?")
            .count(),
        3
    );
    assert!(
        !reconcile.contains("WORKER_READY_TIMEOUT"),
        "no wait of its own"
    );
}

//! Issue 2050: a begin's work runs in its turn, to its end, with the
//! machine's serial held, also when its caller has given it up; a newer word
//! (a begin, a stop, a hand-off) makes one that waits for a net's device give
//! up, and nothing of an older telling is applied after a newer one.

use std::io::Read;
use std::process::{Command, Stdio as Piped};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::*;

const ALONE_VARIABLE: &str = "VIRTAX_INIT_TEST_TURNS";
/// How long a fake begin's wait for a device lasts unless it gives up: as
/// long as init's patience for a net's device.
const WAITS: Duration = Duration::from_secs(10);

fn alone() -> bool {
    std::env::var_os(ALONE_VARIABLE).is_some()
}

/// Runs `test` of this module in a process of its own (init's children are
/// reaped with waitpid(-1)), under `wrap` when given (unshare's namespaces).
fn passes_alone(test: &str, wrap: &[&str]) -> bool {
    let me = std::env::current_exe().expect("the test's own program");
    let mut command = match wrap.split_first() {
        Some((program, arguments)) => {
            let left: Vec<_> = [
                ("--net", crate::off_the_host::Namespace::Net),
                ("--uts", crate::off_the_host::Namespace::Uts),
                ("--mount", crate::off_the_host::Namespace::Mount),
            ]
            .into_iter()
            .filter(|(flag, _)| arguments.contains(flag))
            .map(|(_, kind)| kind)
            .collect();
            let mut command = crate::off_the_host::command(program, &left);
            command.args(arguments).arg(me);
            command
        }
        None => Command::new(me),
    };
    let mut child = command
        .args(["--exact", &format!("machine::turns::{test}"), "--ignored"])
        .args(["--test-threads=1", "--nocapture"])
        .env(ALONE_VARIABLE, "1")
        .stdout(Piped::piped())
        .spawn()
        .expect("the test's own program runs");
    let mut said = String::new();
    let _ = child
        .stdout
        .take()
        .expect("the child's output")
        .read_to_string(&mut said);
    let _ = child.wait();
    said.contains("test result: ok. 1 passed")
}

type Seen = Arc<std::sync::Mutex<Vec<&'static str>>>;

/// A begin's work that waits for a device which never comes, as a net's
/// wait does, until a newer word makes it give up.
/// A begin's work, as in_turn takes it.
type Work = Box<
    dyn FnOnce(
            Arc<Machine>,
            Newer,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Status>> + Send>>
        + Send,
>;

fn waits_for_a_device(seen: Seen) -> Work {
    Box::new(move |_, newer| {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let since = Instant::now();
                while !newer.came() && since.elapsed() < WAITS {
                    std::thread::sleep(Duration::from_millis(10));
                }
                seen.lock().unwrap().push(match newer.came() {
                    true => "the older gave up",
                    false => "the older ran its wait out",
                });
            })
            .await
            .expect("the wait ends");
            Err(superseded())
        })
    })
}

async fn ordered(machine: &Arc<Machine>) {
    let seen: Seen = Arc::default();
    let older = tokio::spawn({
        let machine = Arc::clone(machine);
        let work = waits_for_a_device(Arc::clone(&seen));
        async move { machine.in_turn(work).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    older.abort();
    let applied = {
        let seen = Arc::clone(&seen);
        machine
            .in_turn(move |_, _| async move {
                seen.lock().unwrap().push("the newer applied");
                Ok(())
            })
            .await
    };
    assert!(applied.is_ok(), "{applied:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        ["the older gave up", "the newer applied"],
        "the older begin, given up by its caller, ran to its end before the newer one"
    );
}

async fn ends_a_wait(machine: &Arc<Machine>, word: &str) {
    let seen: Seen = Arc::default();
    let older = tokio::spawn({
        let machine = Arc::clone(machine);
        let work = waits_for_a_device(Arc::clone(&seen));
        async move { machine.in_turn(work).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    match word {
        "stop" => assert!(machine.stop(1.0).await.stopped),
        _ => drop(machine.hand_off(true).await),
    }
    assert_eq!(
        *seen.lock().unwrap(),
        ["the older gave up"],
        "the {word} ended the begin's wait, not its patience"
    );
    let answer = older.await.expect("the begin's caller");
    assert_eq!(
        answer.map_err(|status| status.code()),
        Err(tonic::Code::Aborted)
    );
}

/// A machine going off because its command ended ends a begin's wait for a
/// net's device: the power-off is not held for the device's patience.
async fn going_off_ends_a_wait() {
    let machine = Machine::booted(Handoff {
        begun: Some(BeginRequest {
            machine: "mch_turns".into(),
            run: Some(virtax_init_proto::init::Run {
                command: vec!["/bin/true".into()],
                user: Some("virtax-test-no-such-user".into()),
                when_it_ends: WhenItEnds::Stop.into(),
                ..virtax_init_proto::init::Run::default()
            }),
            ..BeginRequest::default()
        }),
        ..Handoff::default()
    });
    let seen: Seen = Arc::default();
    let older = tokio::spawn({
        let machine = Arc::clone(&machine);
        let work = waits_for_a_device(Arc::clone(&seen));
        async move { machine.in_turn(work).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    machine.run().await;
    tokio::time::timeout(WAITS * 2, async {
        while !machine.state().stopping {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine goes off");
    assert_eq!(
        *seen.lock().unwrap(),
        ["the older gave up"],
        "going off ended the begin's wait, not its patience"
    );
    let answer = older.await.expect("the begin's caller");
    assert_eq!(
        answer.map_err(|status| status.code()),
        Err(tonic::Code::Aborted)
    );
}

#[test]
fn a_begin_given_up_mid_wait_ends_before_a_newer_one_and_a_stop_or_a_hand_off_ends_its_wait() {
    assert!(
        passes_alone("inside_turns", &[]),
        "the turns failed in a process of their own"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run in a process of its own: init's children are reaped with waitpid(-1)"]
async fn inside_turns() {
    if !alone() {
        return;
    }
    ordered(&Machine::booted(Handoff::default())).await;
    ends_a_wait(&Machine::booted(Handoff::default()), "stop").await;
    ends_a_wait(&Machine::booted(Handoff::default()), "hand-off").await;
    going_off_ends_a_wait().await;
}

fn changed() -> Changed {
    Changed {
        known: crate::nets::Known::default(),
        dropped: true,
        mounted: Vec::new(),
        marked: Vec::new(),
        unmounted: Vec::new(),
    }
}

const NEVER: &str = "/virtax-test-issue-2050";

/// The host name of this process's namespace.
fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .expect("the host name")
        .trim()
        .to_owned()
}

/// make() of an older telling a newer one overtakes while its nets wait for
/// a device: it neither mounts nor lets go, writes no file and does not
/// write the hostname's file; one overtaken before it began does not even
/// set the hostname.
#[test]
fn an_older_telling_given_up_mid_way_applies_nothing_after_its_nets() {
    assert!(
        passes_alone(
            "inside_make_given_up",
            &["unshare", "--map-root-user", "--uts", "--net"]
        ),
        "make failed in namespaces of its own"
    );
}

#[test]
#[ignore = "run in a process and namespaces of its own (uts, net)"]
fn inside_make_given_up() {
    if !alone() {
        return;
    }
    crate::off_the_host::refuse_on_this_host(&[
        crate::off_the_host::Namespace::Uts,
        crate::off_the_host::Namespace::Net,
    ]);
    let before = hostname();
    let given_up = || {
        let mounts = Mounts {
            kept: Vec::new(),
            wanted: vec![Mount {
                block: "data".into(),
                at: format!("{NEVER}/data"),
            }],
            gone: Vec::new(),
            marks: BTreeMap::new(),
        };
        let files = [virtax_init_proto::init::File {
            path: format!("{NEVER}/file"),
            bytes: b"older".to_vec(),
            mode: None,
            user: None,
        }];
        let nets = [virtax_init_proto::init::NetSettings {
            net: "eth0".into(),
            address: "10.64.1.2".into(),
            gateway: "10.64.0.1".into(),
            largest: 1500,
            name_servers: Vec::new(),
            routes: Vec::new(),
            former: String::new(),
        }];
        (mounts, files, nets)
    };

    let newer = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            newer.store(true, Ordering::SeqCst);
        });
        let (mounts, files, nets) = given_up();
        let done = changed().make(
            mounts,
            Telling {
                files: &files,
                earlier: &[],
            },
            &nets,
            "virtax-older",
            None,
            &|| newer.load(Ordering::SeqCst),
        );
        assert!(matches!(done, Err(Unmade::Superseded)), "{done:?}");
    });
    assert!(
        !Path::new(NEVER).exists(),
        "nothing of it was mounted or written"
    );

    crate::hostname::set(&before).expect("the host name back");
    let (mounts, files, nets) = given_up();
    let done = changed().make(
        mounts,
        Telling {
            files: &files,
            earlier: &[],
        },
        &nets,
        "virtax-never",
        None,
        &|| true,
    );
    assert!(matches!(done, Err(Unmade::Superseded)), "{done:?}");
    assert_eq!(hostname(), before, "not even the host name was set");
}

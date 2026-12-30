mod common;

use common::{assets, start};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;
use tonic::transport::Channel;
use virtax_init_proto::init::init_client::InitClient;
use virtax_init_proto::init::{
    Chunk, ExecRequest, LogsRequest, NoSuchUser, Resize, Signal, Terminal, Typed, Written, exited,
    typed, written,
};

#[derive(Debug, Default, PartialEq)]
struct Seen {
    output: String,
    errors: String,
    exited: Option<exited::Exited>,
}

fn me() -> String {
    nix::unistd::getuid().to_string()
}

fn exec(command: &[&str]) -> ExecRequest {
    ExecRequest {
        command: command.iter().map(|word| (*word).to_owned()).collect(),
        user: Some(me()),
        ..ExecRequest::default()
    }
}

fn typed(typed: typed::Typed) -> ExecRequest {
    ExecRequest {
        typed: Some(Typed { typed: Some(typed) }),
        ..ExecRequest::default()
    }
}

async fn run(
    channel: Channel,
    first: ExecRequest,
    then: Vec<ExecRequest>,
) -> Result<Seen, tonic::Status> {
    let (send, receive) = mpsc::channel(16);
    send.send(first).await.expect("the exec takes its request");
    for request in then {
        send.send(request)
            .await
            .expect("the exec takes what is typed");
    }
    let mut answers = InitClient::new(channel)
        .exec(ReceiverStream::new(receive))
        .await?
        .into_inner();
    let mut seen = Seen::default();
    while let Some(Written {
        written: Some(said),
    }) = answers.message().await?
    {
        match said {
            written::Written::Output(bytes) => seen.output += &String::from_utf8_lossy(&bytes),
            written::Written::Errors(bytes) => seen.errors += &String::from_utf8_lossy(&bytes),
            written::Written::Exited(exited) => seen.exited = exited.exited,
            written::Written::Taken(_)
            | written::Written::Joined(_)
            | written::Written::Missed(_) => {}
        }
    }
    drop(send);
    Ok(seen)
}

#[tokio::test]
async fn a_command_writes_its_output_and_errors_and_says_how_it_ended() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let seen = run(
        channel,
        exec(&["sh", "-c", "echo out; echo err >&2; exit 3"]),
        vec![],
    )
    .await
    .unwrap();
    assert_eq!(
        seen,
        Seen {
            output: "out\n".into(),
            errors: "err\n".into(),
            exited: Some(exited::Exited::Code(3)),
        }
    );
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn what_is_typed_is_the_commands_input_until_the_end() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let seen = run(
        channel,
        exec(&["cat"]),
        vec![
            typed(typed::Typed::Chunk(Chunk {
                bytes: b"typed in\n".to_vec(),
                ended: false,
                cut: false,
            })),
            typed(typed::Typed::End(true)),
        ],
    )
    .await
    .unwrap();
    assert_eq!(seen.output, "typed in\n");
    assert_eq!(seen.exited, Some(exited::Exited::Code(0)));
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn the_machines_and_the_execs_variables_reach_the_command() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut request = exec(&["sh", "-c", "echo $GREETING; pwd"]);
    request.env = [("GREETING".to_owned(), "hello".to_owned())].into();
    request.cwd = Some("/tmp".to_owned());
    let seen = run(channel, request, vec![]).await.unwrap();
    assert_eq!(seen.output, "hello\n/tmp\n");
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_terminal_carries_output_and_errors_together_and_takes_a_size() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut request = exec(&["sh", "-c", "sleep 0.3; stty size; echo err >&2"]);
    request.terminal = Some(Terminal {
        columns: 80,
        rows: 24,
    });
    let seen = run(
        channel,
        request,
        vec![typed(typed::Typed::Resize(Resize {
            columns: 100,
            rows: 30,
        }))],
    )
    .await
    .unwrap();
    assert_eq!(seen.output.replace('\r', ""), "30 100\nerr\n");
    assert_eq!(seen.errors, "");
    assert_eq!(seen.exited, Some(exited::Exited::Code(0)));
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_signal_reaches_the_command() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let seen = run(
        channel,
        exec(&["sleep", "30"]),
        vec![typed(typed::Typed::Signal(Signal::Term.into()))],
    )
    .await
    .unwrap();
    assert_eq!(seen.exited, Some(exited::Exited::Signal("term".into())));
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_command_that_outlives_its_timeout_is_killed() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut request = exec(&["sleep", "30"]);
    request.timeout = Some(0.3);
    let seen = run(channel, request, vec![]).await.unwrap();
    assert_eq!(seen.exited, Some(exited::Exited::Signal("kill".into())));
    assert!(running.stop().await.success());
}

/// A program whose start waits: an executable file under a write lease, which execve's open waits on until the lease
/// breaks (`/proc/sys/fs/lease-break-time`), as a start waits on a disk that waits for room.
fn held_program() -> (tempfile::TempDir, std::path::PathBuf, std::fs::File) {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().expect("a directory for the program");
    let program = directory.path().join("held");
    std::fs::copy("/bin/true", &program).expect("a program to run");
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
        .expect("the program runs");
    let held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&program)
        .expect("the program's file opens");
    // SAFETY: ignoring SIGIO, which the kernel sends the lease's holder when the lease is to be broken.
    unsafe { libc::signal(libc::SIGIO, libc::SIG_IGN) };
    // SAFETY: the descriptor is open for as long as the call.
    let leased = unsafe { libc::fcntl(held.as_raw_fd(), libc::F_SETLEASE, libc::F_WRLCK) };
    assert_eq!(leased, 0, "a lease: {}", std::io::Error::last_os_error());
    (directory, program, held)
}

/// A timeout past what a clock can count is no timeout: the command runs and is answered.
#[tokio::test]
async fn a_timeout_too_large_to_count_is_none() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    for timeout in [1e19, f64::MAX] {
        let mut request = exec(&["true"]);
        request.timeout = Some(timeout);
        request.keep = Some(true);
        request.name = Some("large".into());
        let seen = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run(channel.clone(), request, vec![]),
        )
        .await
        .expect("the call is answered")
        .unwrap();
        assert_eq!(seen.exited, Some(exited::Exited::Code(0)));
    }
    assert!(running.stop().await.success());
}

/// A kept command whose caller goes away while it starts lets its name go: the name can be given again at once.
#[tokio::test]
async fn a_kept_command_whose_caller_goes_away_while_it_starts_lets_its_name_go() {
    let (_directory, program, held) = held_program();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut request = exec(&[program.to_str().expect("a path in UTF-8")]);
    request.keep = Some(true);
    request.name = Some("starting".into());
    let gone = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        run(channel.clone(), request, vec![]),
    )
    .await;
    assert!(gone.is_err(), "the start waits on the lease: {gone:?}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let mut again = exec(&["true"]);
    again.keep = Some(true);
    again.name = Some("starting".into());
    let seen = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        run(channel, again, vec![]),
    )
    .await
    .expect("the call is answered")
    .expect("the name is free again");
    assert_eq!(seen.exited, Some(exited::Exited::Code(0)));
    drop(held);
    assert!(running.stop().await.success());
}

/// A command whose program has not started by its timeout is killed then, as one that outlives it: here its start
/// waits on a lease of its program's file, as a start waits on a disk that waits for room.
#[tokio::test]
async fn a_command_that_has_not_started_by_its_timeout_is_killed_then() {
    let (_directory, program, held) = held_program();
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let init = running.id().expect("init runs");
    let held_by_init = || {
        let count = |what: &str| {
            std::fs::read_dir(format!("/proc/{init}/{what}"))
                .map(Iterator::count)
                .unwrap_or_default()
        };
        (count("task"), count("fd"))
    };
    let first = run(channel.clone(), exec(&["true"]), vec![]).await.unwrap();
    assert_eq!(first.exited, Some(exited::Exited::Code(0)));
    let before = held_by_init();
    for _ in 0..3 {
        let mut request = exec(&[program.to_str().expect("a path in UTF-8")]);
        request.timeout = Some(1.0);
        let started = std::time::Instant::now();
        let seen = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            run(channel.clone(), request, vec![]),
        )
        .await
        .expect("the call ends at its timeout while the start waits")
        .unwrap();
        assert_eq!(seen.exited, Some(exited::Exited::Signal("kill".into())));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "ended after {:?}",
            started.elapsed()
        );
    }
    let next = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        run(channel, exec(&["true"]), vec![]),
    )
    .await
    .expect("another exec is answered while the lease still holds the program")
    .unwrap();
    assert_eq!(next.exited, Some(exited::Exited::Code(0)));
    let after = held_by_init();
    assert!(
        after.0 <= before.0 && after.1 <= before.1,
        "init holds no more threads or descriptors after starts cut short: {before:?} then {after:?}"
    );
    drop(held);
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_command_that_cannot_start_ends_with_127() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let seen = run(channel, exec(&["/no/such/program"]), vec![])
        .await
        .unwrap();
    assert!(seen.errors.starts_with("cannot run /no/such/program"));
    assert_eq!(seen.exited, Some(exited::Exited::Code(127)));
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn an_unknown_user_is_no_such_user() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut request = exec(&["true"]);
    request.user = Some("no-such-user-anywhere".to_owned());
    let status = run(channel, request, vec![]).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let detail: NoSuchUser =
        virtax_program::failure_detail(&status, "virtax.init.NoSuchUser").unwrap();
    assert_eq!(detail.user, "no-such-user-anywhere");
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_machine_whose_command_never_ran_has_no_logs() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let mut lines = InitClient::new(channel)
        .logs(LogsRequest {
            follow: Some(false),
            tail: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(lines.message().await.unwrap(), None);
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_quiet_command_whose_caller_goes_away_is_ended() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let place = tempfile::tempdir().unwrap();
    let marker = place.path().join("pid");
    let script = format!("echo $$ > {}; exec sleep 60", marker.display());
    let (send, receive) = mpsc::channel(16);
    send.send(exec(&["sh", "-c", &script])).await.unwrap();
    let answers = InitClient::new(channel)
        .exec(ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    let started = std::time::Instant::now();
    let pid = loop {
        if let Ok(text) = std::fs::read_to_string(&marker)
            && let Ok(pid) = text.trim().parse::<i32>()
        {
            break pid;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the command never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    drop(answers);
    drop(send);
    let gone = std::time::Instant::now();
    while std::path::Path::new(&format!("/proc/{pid}")).exists()
        && std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .is_ok_and(|stat| !stat.contains(") Z "))
    {
        assert!(
            gone.elapsed() < std::time::Duration::from_secs(8),
            "the command still runs after its caller went away"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    println!(
        "the command ended {:?} after its caller went away",
        gone.elapsed()
    );
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_command_kept_runs_on_when_its_caller_goes_away() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let place = tempfile::tempdir().unwrap();
    let marker = place.path().join("pid");
    let script = format!(
        "echo $$ > {}; while true; do echo tick; sleep 0.2; done",
        marker.display()
    );
    let mut request = exec(&["sh", "-c", &script]);
    request.keep = Some(true);
    let (send, receive) = mpsc::channel(16);
    send.send(request).await.unwrap();
    let answers = InitClient::new(channel)
        .exec(ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    let started = std::time::Instant::now();
    let pid = loop {
        if let Ok(text) = std::fs::read_to_string(&marker)
            && let Ok(pid) = text.trim().parse::<i32>()
        {
            break pid;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the command never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    drop(answers);
    drop(send);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let alive = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|stat| !stat.contains(") Z "));
    assert!(
        alive,
        "a command said to be kept was ended when its caller went away"
    );
    // SAFETY: kill takes plain numbers; the pid is the test's own child's.
    unsafe { libc::kill(pid, libc::SIGKILL) };
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn a_command_kept_with_a_terminal_reads_on_when_its_caller_goes_away() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let place = tempfile::tempdir().unwrap();
    let marker = place.path().join("pid");
    let script = format!("echo $$ > {}; exec cat", marker.display());
    let mut request = exec(&["sh", "-c", &script]);
    request.keep = Some(true);
    request.terminal = Some(Terminal {
        columns: 80,
        rows: 24,
    });
    let (send, receive) = mpsc::channel(16);
    send.send(request).await.unwrap();
    let answers = InitClient::new(channel)
        .exec(ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    let started = std::time::Instant::now();
    let pid = loop {
        if let Ok(text) = std::fs::read_to_string(&marker)
            && let Ok(pid) = text.trim().parse::<i32>()
        {
            break pid;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the command never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    drop(answers);
    drop(send);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let alive = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|stat| !stat.contains(") Z "));
    assert!(
        alive,
        "a command said to be kept was given the end of its input when its caller went away"
    );
    // SAFETY: kill takes plain numbers; the pid is the test's own child's.
    unsafe { libc::kill(pid, libc::SIGKILL) };
    assert!(running.stop().await.success());
}

/// A signal reaches a command that is not reading its input, whatever input
/// before it init still holds: input waits for the command, a signal does
/// not, as a terminal's does not.
#[tokio::test]
async fn a_signal_reaches_a_command_that_leaves_its_input_unread() {
    let assets = assets();
    let (running, channel) = start(&assets).await;
    let (send, receive) = mpsc::channel(4);
    let typing = tokio::spawn(async move {
        send.send(exec(&["sleep", "60"]))
            .await
            .expect("the exec takes its request");
        for _ in 0..16 {
            send.send(typed(typed::Typed::Chunk(Chunk {
                bytes: vec![b'x'; 64 * 1024],
                ..Chunk::default()
            })))
            .await
            .expect("the exec takes what is typed");
        }
        send.send(typed(typed::Typed::Signal(Signal::Term.into())))
            .await
            .expect("the exec takes the signal");
        send
    });
    let mut answers = InitClient::new(channel)
        .exec(ReceiverStream::new(receive))
        .await
        .expect("the exec starts")
        .into_inner();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            match answers.message().await {
                Ok(Some(Written {
                    written: Some(written::Written::Exited(exited)),
                })) => return exited.exited,
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return None,
            }
        }
    })
    .await
    .expect("the command ends on the signal, not after sleeping out its minute");
    assert_eq!(ended, Some(exited::Exited::Signal("term".into())));
    drop(typing);
    assert!(running.stop().await.success());
}

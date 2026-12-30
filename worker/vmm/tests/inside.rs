use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use virtax_init_proto::files;
use virtax_init_proto::init;
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const PATIENCE: Duration = Duration::from_secs(60);
const TICKING: &str = "i=0; while true; do i=$((i + 1)); echo tick $i; sleep 1; done";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

type Answers = tonic::Streaming<Characters>;

struct Talk {
    saying: Option<mpsc::Sender<CallRequest>>,
    calling: Option<tokio::task::JoinHandle<Result<Answers, tonic::Status>>>,
    answers: Option<Answers>,
}

impl Talk {
    async fn open(
        vmm: &mut VmmClient<Channel>,
        method: &str,
        first: &impl Message,
    ) -> Result<Self, tonic::Status> {
        let (saying, said) = mpsc::channel(16);
        saying
            .send(CallRequest {
                method: method.to_owned(),
                said: Some(Characters {
                    bytes: first.encode_to_vec(),
                }),
            })
            .await
            .expect("the call takes its first message");
        let mut vmm = vmm.clone();
        let calling = tokio::spawn(async move {
            vmm.call(ReceiverStream::new(said))
                .await
                .map(tonic::Response::into_inner)
        });
        Ok(Self {
            saying: Some(saying),
            calling: Some(calling),
            answers: None,
        })
    }

    async fn say(&self, message: &impl Message) {
        self.saying
            .as_ref()
            .expect("the call is still being said")
            .send(CallRequest {
                method: String::new(),
                said: Some(Characters {
                    bytes: message.encode_to_vec(),
                }),
            })
            .await
            .expect("the call takes what is said");
    }

    fn done_saying(mut self) -> Self {
        self.saying = None;
        self
    }

    async fn next<A: Message + Default>(&mut self) -> Result<Option<A>, tonic::Status> {
        if let Some(calling) = self.calling.take() {
            self.answers = Some(calling.await.expect("the call runs")?);
        }
        let answers = self.answers.as_mut().expect("the call was made");
        Ok(answers
            .message()
            .await?
            .map(|characters| A::decode(characters.bytes.as_slice()).expect("an answer decodes")))
    }
}

async fn call<A: Message + Default>(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    request: &impl Message,
) -> Result<Vec<A>, tonic::Status> {
    let mut talk = Talk::open(vmm, method, request).await?.done_saying();
    let mut all = Vec::new();
    while let Some(answer) = talk.next::<A>().await? {
        all.push(answer);
    }
    Ok(all)
}

async fn one<A: Message + Default>(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    request: &impl Message,
) -> Result<A, tonic::Status> {
    let mut answers = call::<A>(vmm, method, request).await?;
    assert_eq!(answers.len(), 1, "{method} answers once");
    Ok(answers.remove(0))
}

struct Ran {
    output: String,
    errors: String,
    exited: Option<init::exited::Exited>,
}

async fn exec(
    vmm: &mut VmmClient<Channel>,
    request: init::ExecRequest,
    typed: &[init::Typed],
) -> Ran {
    let mut talk = Talk::open(vmm, "/virtax.init.Init/Exec", &request)
        .await
        .expect("exec starts");
    for typed in typed {
        talk.say(&init::ExecRequest {
            typed: Some(typed.clone()),
            ..Default::default()
        })
        .await;
    }
    let mut ran = Ran {
        output: String::new(),
        errors: String::new(),
        exited: None,
    };
    while let Some(written) = talk.next::<init::Written>().await.expect("exec runs") {
        match written.written {
            Some(init::written::Written::Output(bytes)) => {
                ran.output.push_str(&String::from_utf8_lossy(&bytes));
            }
            Some(init::written::Written::Errors(bytes)) => {
                ran.errors.push_str(&String::from_utf8_lossy(&bytes));
            }
            Some(init::written::Written::Exited(exited)) => {
                ran.exited = exited.exited;
                break;
            }
            Some(
                init::written::Written::Taken(_)
                | init::written::Written::Joined(_)
                | init::written::Written::Missed(_),
            )
            | None => {}
        }
    }
    ran
}

fn command(words: &[&str]) -> init::ExecRequest {
    init::ExecRequest {
        command: words.iter().map(|word| (*word).to_owned()).collect(),
        ..Default::default()
    }
}

fn typed(typed: init::typed::Typed) -> init::Typed {
    init::Typed { typed: Some(typed) }
}

async fn which(vmm: &mut VmmClient<Channel>) -> Result<String, tonic::Status> {
    tokio::time::timeout(
        Duration::from_secs(5),
        one::<init::WhichAnswer>(vmm, "/virtax.init.Root/Which", &init::WhichRequest {}),
    )
    .await
    .map_err(|_| tonic::Status::deadline_exceeded("which took longer than 5s"))?
    .map(|answer| answer.library)
}

async fn ticks(vmm: &mut VmmClient<Channel>) -> Vec<u64> {
    call::<init::Line>(
        vmm,
        "/virtax.init.Init/Logs",
        &init::LogsRequest {
            follow: Some(false),
            tail: None,
        },
    )
    .await
    .expect("the logs are read")
    .into_iter()
    .filter_map(|line| line.line.strip_prefix("tick ")?.trim().parse().ok())
    .collect()
}

async fn started_at(vmm: &mut VmmClient<Channel>) -> String {
    let ran = exec(vmm, command(&["cat", "/proc/1/stat"]), &[]).await;
    assert_eq!(
        ran.exited,
        Some(init::exited::Exited::Code(0)),
        "{}",
        ran.errors
    );
    let fields: Vec<&str> = ran
        .output
        .rsplit_once(')')
        .expect("a stat line")
        .1
        .split_whitespace()
        .collect();
    format!("pid 1 started at tick {}", fields[19])
}

fn console(written: tonic::Streaming<Characters>) -> Arc<Mutex<String>> {
    let seen = Arc::new(Mutex::new(String::new()));
    let filling = seen.clone();
    let mut written = written;
    tokio::spawn(async move {
        while let Ok(Some(characters)) = written.message().await {
            let text = String::from_utf8_lossy(&characters.bytes).into_owned();
            print!("{text}");
            filling.lock().expect("not poisoned").push_str(&text);
        }
    });
    seen
}

#[tokio::test]
#[ignore = "boots a machine with init from its assets: needs KVM and the files that VIRTAX_TRY_* name"]
async fn reaches_inside_a_machine_through_its_vmm() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let boot = wanted("VIRTAX_TRY_BOOT");
    let assets = wanted("VIRTAX_TRY_ASSETS");
    let library = wanted("VIRTAX_TRY_LIBRARY");
    let next = wanted("VIRTAX_TRY_NEXT_LIBRARY");
    let work = wanted("VIRTAX_TRY_WORK");
    let guest_log = optional("VIRTAX_TRY_GUEST_LOG")
        .map(|log| format!(" VIRTAX_LOG={log}"))
        .unwrap_or_default();

    let orders = std::path::Path::new(&work).join("virtax-inside-vmm.sock");
    let mut extra = Vec::new();
    if let Some(cache) = optional("VIRTAX_TRY_ASSETS_CACHE") {
        extra = vec!["--assets".to_owned(), cache];
    }
    let mut arguments = vec!["--orders", orders.to_str().expect("a path in UTF-8")];
    arguments.extend(extra.iter().map(String::as_str));
    let mut running = Running::start(&program, &arguments);
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let (_typing, typed_in) = mpsc::channel(1);
    let seen = console(
        vmm.console(ReceiverStream::new(typed_in))
            .await
            .expect("the console opens")
            .into_inner(),
    );

    let memory = 1u64 << 30;
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-inside".into(),
            cpus: 2,
            memory,
            most: Some(machine::Most { cpus: 2, memory }),
            blocks: vec![
                machine::Block {
                    name: "boot".into(),
                    volume: "boot".into(),
                },
                machine::Block {
                    name: "data".into(),
                    volume: "data".into(),
                },
            ],
            boot: Some(machine::Boot {
                by: machine::boot::By::Kernel.into(),
                block: "boot".into(),
            }),
            nets: Vec::new(),
        }),
        fittings: Some(Fittings {
            interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
            seen: None,
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel,
                command_line: format!(
                    "console=ttyS0 panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root{guest_log} -- --library {library}"
                ),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: None,
            assets: Some(Assets { from: vec![assets] }),
            files: vec![
                File {
                    block: "boot".into(),
                    file: boot,
                },
                File {
                    block: "data".into(),
                    file: wanted("VIRTAX_TRY_DATA"),
                },
            ],
            state: None,
        }),
    })
    .await
    .expect("the vmm takes the machine");
    vmm.start(StartRequest { paused: None })
        .await
        .expect("the machine starts");

    let started = Instant::now();
    let first = loop {
        match which(&mut vmm).await {
            Ok(library) => break library,
            Err(status) => {
                assert!(
                    started.elapsed() < PATIENCE,
                    "init never answered: {status:?}\n{}",
                    seen.lock().expect("not poisoned")
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    println!(
        "virtax-try: init's root answers after {:?}, with the library {first}",
        started.elapsed()
    );
    assert_eq!(first, library);

    let begun = |mounts: Vec<init::Mount>| init::BeginRequest {
        run: Some(init::Run {
            command: vec!["/bin/sh".into(), "-c".into()],
            args: vec![TICKING.into()],
            ..Default::default()
        }),
        env: HashMap::from([
            ("GREETING".to_owned(), b"hello from virtax".to_vec()),
            ("RAW".to_owned(), vec![0xff, 0xfe, b'x']),
            ("BROKEN".to_owned(), b"a\0b".to_vec()),
        ]),
        files: vec![init::File {
            path: "/etc/virtax-greeting".into(),
            bytes: b"written by begin\n".to_vec(),
            mode: Some(0o600),
            user: None,
        }],
        mounts,
        services: vec![init::UsesService {
            service: "mute".into(),
            config: None,
        }],
        machine: "virtax-inside".into(),
        nets: Vec::new(),
        name: Some("virtax-inside".into()),
        wake: None,
    };
    let data = || {
        vec![init::Mount {
            block: "data".into(),
            at: "/data".into(),
        }]
    };
    let began = one::<init::BeginAnswer>(&mut vmm, "/virtax.init.Init/Begin", &begun(data()))
        .await
        .expect("the machine begins");
    println!(
        "virtax-try: began {}; not set: {:?}",
        began.began, began.unset
    );
    assert_eq!(
        began.unset,
        vec!["BROKEN: the value has a zero byte".to_owned()]
    );
    let asked = Instant::now();
    let mute = tokio::time::timeout(
        Duration::from_secs(15),
        call::<init::Chunk>(
            &mut vmm,
            "/virtax.init.Init/Call",
            &init::CallRequest {
                service: "mute".into(),
                method: "/virtax.init.Guest/Configure".into(),
                said: Some(init::Chunk {
                    bytes: Vec::new(),
                    ended: false,
                    cut: false,
                }),
            },
        ),
    )
    .await
    .expect("a call to a service that does not listen never hangs")
    .expect_err("a service that does not listen is not reached");
    println!(
        "virtax-try: a call to a configured service that does not listen: {:?} {} after {:?}",
        mute.code(),
        mute.message(),
        asked.elapsed()
    );
    assert_eq!(mute.code(), tonic::Code::Unavailable);
    let raw = exec(
        &mut vmm,
        command(&["sh", "-c", "printf %s \"$RAW\" | od -An -tx1"]),
        &[],
    )
    .await;
    println!(
        "virtax-try: a value that is not UTF-8 reaches the command as bytes: {}",
        raw.output.trim()
    );
    assert_eq!(
        raw.output.split_whitespace().collect::<Vec<_>>(),
        ["ff", "fe", "78"]
    );

    let uname = exec(&mut vmm, command(&["uname", "-a"]), &[]).await;
    println!("virtax-try: uname -a: {}", uname.output.trim());
    assert_eq!(uname.exited, Some(init::exited::Exited::Code(0)));
    assert!(uname.output.starts_with("Linux "), "{}", uname.output);
    let logged = exec(
        &mut vmm,
        command(&["sh", "-c", "dmesg | grep virtax-init | tail -3"]),
        &[],
    )
    .await;
    println!(
        "virtax-try: the kernel's log has init's lines: {}",
        logged.output.trim().replace('\n', " | ")
    );
    assert!(logged.output.contains("virtax-init: "), "{}", logged.output);
    let devices = exec(
        &mut vmm,
        command(&[
            "sh",
            "-c",
            "echo through-stdout > /dev/stdout; echo through-fd | cat /dev/fd/0; echo through-stdin | cat /dev/stdin; for link in fd stdin stdout stderr; do readlink /dev/$link; done | tr '\\n' ' '; grep -c mqueue /proc/mounts",
        ]),
        &[],
    )
    .await;
    println!(
        "virtax-try: /dev inside: {}",
        devices.output.trim().replace('\n', " | ")
    );
    for wanted in [
        "through-stdout",
        "through-fd",
        "through-stdin",
        "/proc/self/fd /proc/self/fd/0 /proc/self/fd/1 /proc/self/fd/2",
    ] {
        assert!(
            devices.output.contains(wanted),
            "{wanted}: {}",
            devices.output
        );
    }
    let hostname = exec(&mut vmm, command(&["hostname"]), &[]).await;
    println!("virtax-try: hostname: {}", hostname.output.trim());
    assert_eq!(hostname.output.trim(), "virtax-inside");

    let inside = exec(
        &mut vmm,
        command(&[
            "sh",
            "-c",
            "echo $GREETING; cat /etc/virtax-greeting; ls /virtax/init",
        ]),
        &[],
    )
    .await;
    println!("virtax-try: inside: {}", inside.output.replace('\n', " | "));
    assert!(
        inside.output.contains("hello from virtax"),
        "{}",
        inside.output
    );
    assert!(
        inside.output.contains("written by begin"),
        "{}",
        inside.output
    );

    let shell = exec(
        &mut vmm,
        init::ExecRequest {
            terminal: Some(init::Terminal {
                columns: 100,
                rows: 30,
            }),
            ..command(&["/bin/sh"])
        },
        &[typed(init::typed::Typed::Chunk(init::Chunk {
            bytes: b"echo answer-$((6 * 7)); tty; stty size; exit 3\n".to_vec(),
            ended: false,
            cut: false,
        }))],
    )
    .await;
    println!(
        "virtax-try: a shell with a terminal wrote: {:?}",
        shell.output
    );
    assert!(shell.output.contains("answer-42"), "{}", shell.output);
    assert!(shell.output.contains("/dev/pts/"), "{}", shell.output);
    assert!(shell.output.contains("30 100"), "{}", shell.output);
    assert_eq!(shell.exited, Some(init::exited::Exited::Code(3)));

    let contents = b"written through files, read back through files\n".repeat(1000);
    let writing = Talk::open(
        &mut vmm,
        "/virtax.files.Files/Write",
        &files::WriteRequest {
            path: b"/root/virtax-inside.txt".to_vec(),
            mode: None,
            size: Some(contents.len() as u64),
            bytes: None,
            user: None,
            new: None,
        },
    )
    .await
    .expect("the write starts");
    for piece in contents.chunks(16 << 10) {
        writing
            .say(&files::WriteRequest {
                bytes: Some(files::Chunk {
                    bytes: piece.to_vec(),
                }),
                ..Default::default()
            })
            .await;
    }
    let written = writing
        .done_saying()
        .next::<files::Entry>()
        .await
        .expect("the write is answered")
        .expect("the written file's entry");
    println!(
        "virtax-try: files wrote {} ({} bytes, mode {:o})",
        String::from_utf8_lossy(&written.path),
        written.size,
        written.mode
    );
    assert_eq!(written.size, contents.len() as u64);
    let read = call::<files::Read>(
        &mut vmm,
        "/virtax.files.Files/Read",
        &files::ReadRequest {
            path: b"/root/virtax-inside.txt".to_vec(),
            offset: None,
            length: None,
            user: None,
        },
    )
    .await
    .expect("the file is read");
    let mut back = Vec::new();
    let mut sent = None;
    for part in read {
        match part.read {
            Some(files::read::Read::Chunk(chunk)) => back.extend_from_slice(&chunk.bytes),
            Some(files::read::Read::End(end)) => sent = Some(end.sent),
            _ => {}
        }
    }
    assert_eq!(back, contents);
    assert_eq!(sent, Some(contents.len() as u64));
    println!("virtax-try: files read the same {} bytes back", back.len());
    let seen_inside = exec(
        &mut vmm,
        command(&["wc", "-c", "/root/virtax-inside.txt"]),
        &[],
    )
    .await;
    println!(
        "virtax-try: the command's world sees {}",
        seen_inside.output.trim()
    );

    let noted = exec(
        &mut vmm,
        command(&[
            "sh",
            "-c",
            "echo kept > /data/note && grep -c ' /data ' /proc/mounts && awk '$2 == \"/data\" || $2 == \"/\" { print $1 }' /proc/mounts",
        ]),
        &[],
    )
    .await;
    println!(
        "virtax-try: begin mounted the data disk: {}",
        noted.output.trim()
    );
    let sources: Vec<&str> = noted.output.lines().skip(1).collect();
    assert!(
        !sources.is_empty() && sources.iter().all(|source| source.starts_with("/dev/")),
        "the machine reads where its disks are mounted from as paths: {sources:?}"
    );
    let holder = {
        let mut vmm = vmm.clone();
        tokio::spawn(async move {
            exec(
                &mut vmm,
                command(&["sh", "-c", "exec 3>>/data/held; sleep 20"]),
                &[],
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let busy = one::<init::BeginAnswer>(&mut vmm, "/virtax.init.Init/Begin", &begun(Vec::new()))
        .await
        .expect_err("a disk with a file open for writing is busy");
    println!(
        "virtax-try: begin without the data disk while it is busy: {:?} {}",
        busy.code(),
        busy.message()
    );
    assert_eq!(busy.code(), tonic::Code::FailedPrecondition);
    let detail: init::DiskBusy = virtax_program::failure_detail(&busy, "virtax.init.DiskBusy")
        .expect("the busy disk is named");
    assert_eq!(detail.block, "data");
    exec(
        &mut vmm,
        command(&["pkill", "-f", "exec 3>>/data/held"]),
        &[],
    )
    .await;
    let _ = holder.await;
    one::<init::BeginAnswer>(&mut vmm, "/virtax.init.Init/Begin", &begun(Vec::new()))
        .await
        .expect("the data disk is let go");
    let left = exec(
        &mut vmm,
        command(&["sh", "-c", "grep -c ' /data ' /proc/mounts; true"]),
        &[],
    )
    .await;
    println!(
        "virtax-try: after begin without it, /data is mounted {} times",
        left.output.trim()
    );
    assert_eq!(left.output.trim(), "0");
    disk_left_while_mounted(&mut vmm, &begun).await;
    disks_by_their_marks(&mut vmm, &begun).await;
    let before = started_at(&mut vmm).await;
    let ticked = ticks(&mut vmm).await;
    println!(
        "virtax-try: before the swap the command has ticked {} times; {before}",
        ticked.last().copied().unwrap_or(0)
    );
    let replaced = one::<init::ReplaceAnswer>(
        &mut vmm,
        "/virtax.init.Root/Replace",
        &init::ReplaceRequest {
            library: next.clone(),
        },
    )
    .await
    .expect("the library is replaced");
    assert_eq!(replaced.library, next);
    let swapped = Instant::now();
    let now = loop {
        match which(&mut vmm).await {
            Ok(library) => break library,
            Err(status) => {
                assert!(
                    swapped.elapsed() < PATIENCE,
                    "init never came back: {status:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    println!("virtax-try: the library in use is now {now}");
    assert_eq!(now, next);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = started_at(&mut vmm).await;
    let ticked_after = ticks(&mut vmm).await;
    println!(
        "virtax-try: after the swap the command has ticked {} times; {after}",
        ticked_after.last().copied().unwrap_or(0)
    );
    assert_eq!(before, after, "the command was started again");
    assert!(
        ticked_after.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "the ticks were broken: {ticked_after:?}"
    );
    assert!(ticked_after.last() > ticked.last());

    let listed = exec(&mut vmm, command(&["ls", "/virtax/init"]), &[]).await;
    println!(
        "virtax-try: the machine has listed its libraries: {}",
        listed.output.split_whitespace().count()
    );
    let gained = wanted("VIRTAX_TRY_GAINED_LIBRARY");
    vmm.gain(GainRequest {
        file: wanted("VIRTAX_TRY_GAINED"),
        at: format!("init/{gained}"),
    })
    .await
    .expect("the third library is gained");
    let asked = Instant::now();
    let replaced = one::<init::ReplaceAnswer>(
        &mut vmm,
        "/virtax.init.Root/Replace",
        &init::ReplaceRequest {
            library: gained.clone(),
        },
    )
    .await
    .expect("the gained library is found though the directory was listed before");
    assert_eq!(replaced.library, gained);
    let now = loop {
        match which(&mut vmm).await {
            Ok(library) => break library,
            Err(status) => {
                assert!(
                    asked.elapsed() < PATIENCE,
                    "init never came back: {status:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    println!(
        "virtax-try: a library gained into a directory the machine had listed is in use {:?} later: {now}",
        asked.elapsed()
    );
    assert_eq!(now, gained);
    let missing = one::<init::ReplaceAnswer>(
        &mut vmm,
        "/virtax.init.Root/Replace",
        &init::ReplaceRequest {
            library: "0".repeat(64),
        },
    )
    .await
    .expect_err("there is no such library");
    println!(
        "virtax-try: replacing with a library that is not there: {:?}",
        missing.code()
    );
    assert_eq!(missing.code(), tonic::Code::NotFound);

    let stopped = one::<init::StopAnswer>(
        &mut vmm,
        "/virtax.init.Init/Stop",
        &init::StopRequest { grace: 5.0 },
    )
    .await
    .expect("init stops");
    assert!(stopped.stopped);
    println!("virtax-try: init stopped the command and let go of the disks");
    vmm.stop(StopRequest { grace: None })
        .await
        .expect("the machine stops");
    running.stop().await;
    println!("virtax-try: the machine is stopped");
}

/// Whether the machine sees a disk named `block` (its serial) now.
async fn sees(vmm: &mut VmmClient<Channel>, block: &str) -> bool {
    let found = exec(
        vmm,
        command(&[
            "sh",
            "-c",
            &format!("grep -lx {block} /sys/block/*/serial 2>/dev/null | wc -l"),
        ]),
        &[],
    )
    .await;
    found.output.trim() != "0"
}

/// Begins with `request` until init has the disk named `block` there to
/// mount, as a worker's begin after a plug comes again.
async fn begun_with(vmm: &mut VmmClient<Channel>, block: &str, request: &init::BeginRequest) {
    let asked = Instant::now();
    while !sees(vmm, block).await {
        assert!(asked.elapsed() < PATIENCE, "the machine never saw {block}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    one::<init::BeginAnswer>(vmm, "/virtax.init.Init/Begin", request)
        .await
        .expect("the machine begins with the disk");
}

async fn unplugged(vmm: &mut VmmClient<Channel>, block: &str) {
    vmm.unplug(UnplugRequest {
        unplug: Some(unplug_request::Unplug::Block(block.to_owned())),
    })
    .await
    .expect("the disk is taken away");
    let asked = Instant::now();
    while sees(vmm, block).await {
        assert!(asked.elapsed() < PATIENCE, "{block} never left the machine");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A disk taken away while init has it mounted, with no begin without it
/// first (as when a worker takes it away a second after plugging it, before
/// or as init mounts it), leaves its file system shut down at its path.
/// Plugged again at the same path, it is mounted again and reads; taken away
/// so once more, a begin without it lets it go.
async fn disk_left_while_mounted(
    vmm: &mut VmmClient<Channel>,
    begun: &impl Fn(Vec<init::Mount>) -> init::BeginRequest,
) {
    let file = std::path::Path::new(&wanted("VIRTAX_TRY_WORK")).join("late.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_DATA"), &file).expect("the late disk is made");
    let plug = |vmm: &mut VmmClient<Channel>| {
        let mut vmm = vmm.clone();
        let file = file.display().to_string();
        async move {
            vmm.plug(PlugRequest {
                plug: Some(plug_request::Plug::Block(PlugBlock {
                    block: Some(machine::Block {
                        name: "late".into(),
                        volume: "late".into(),
                    }),
                    file: Some(file),
                })),
            })
            .await
            .expect("the late disk is plugged");
        }
    };
    let late = begun(vec![init::Mount {
        block: "late".into(),
        at: "/late".into(),
    }]);
    plug(vmm).await;
    begun_with(vmm, "late", &late).await;
    let wrote = exec(
        vmm,
        command(&[
            "sh",
            "-c",
            "echo before it left > /late/note && sync && cat /late/note",
        ]),
        &[],
    )
    .await;
    assert_eq!(wrote.output.trim(), "before it left");
    let plugged = Instant::now();
    unplugged(vmm, "late").await;
    println!(
        "virtax-try: the late disk left the machine mounted, {:?} after it was mounted",
        plugged.elapsed()
    );
    plug(vmm).await;
    begun_with(vmm, "late", &late).await;
    let read = exec(
        vmm,
        command(&[
            "sh",
            "-c",
            "cat /late/note; grep ' /late ' /proc/mounts | wc -l",
        ]),
        &[],
    )
    .await;
    println!(
        "virtax-try: plugged again at the same path, the late disk reads {:?}",
        read.output.trim()
    );
    assert_eq!(read.output.trim(), "before it left\n1");
    unplugged(vmm, "late").await;
    one::<init::BeginAnswer>(vmm, "/virtax.init.Init/Begin", &begun(Vec::new()))
        .await
        .expect("a begin without the disk that left lets it go");
    let left = exec(
        vmm,
        command(&["sh", "-c", "grep -c ' /late ' /proc/mounts; true"]),
        &[],
    )
    .await;
    assert_eq!(left.output.trim(), "0", "the disk that left is let go");
    println!("virtax-try: taken away mounted again, a begin without it lets it go");
}

async fn plugged(vmm: &mut VmmClient<Channel>, block: &str, file: &std::path::Path) {
    vmm.plug(PlugRequest {
        plug: Some(plug_request::Plug::Block(PlugBlock {
            block: Some(machine::Block {
                name: block.into(),
                volume: block.into(),
            }),
            file: Some(file.display().to_string()),
        })),
    })
    .await
    .expect("the disk is plugged");
}

async fn said(vmm: &mut VmmClient<Channel>, script: &str) -> String {
    exec(vmm, command(&["sh", "-c", script]), &[])
        .await
        .output
        .trim()
        .to_owned()
}

/// Init judges each disk it mounted by that mount and that disk, never by
/// what else is at its path: a disk the machine unmounted itself is let go
/// already and mounted again; a disk under one that left is mounted again
/// after it; the machine's own mount over a disk is never taken away in its
/// place; and a disk at a path through a symbolic link is left as it is.
async fn disks_by_their_marks(
    vmm: &mut VmmClient<Channel>,
    begun: &impl Fn(Vec<init::Mount>) -> init::BeginRequest,
) {
    let work = std::path::Path::new(&wanted("VIRTAX_TRY_WORK")).to_path_buf();
    let late_file = work.join("late.ext4");
    let deep_file = work.join("deep.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_DATA"), &deep_file).expect("the deep disk is made");
    let mount = |block: &str, at: &str| init::Mount {
        block: block.into(),
        at: at.into(),
    };
    let begin = |vmm: &mut VmmClient<Channel>, request: init::BeginRequest| {
        let mut vmm = vmm.clone();
        async move { one::<init::BeginAnswer>(&mut vmm, "/virtax.init.Init/Begin", &request).await }
    };

    // The machine's own mounts are made in its command's mount namespace
    // (`nsenter -t 1 -m`, the command being 1 in its own), which shares
    // mounts with init's; an exec's own namespace does not.
    // The machine unmounts the disk itself: the next begin lets it go
    // already and mounts it again.
    let late = vec![mount("late", "/late")];
    plugged(vmm, "late", &late_file).await;
    begun_with(vmm, "late", &begun(late.clone())).await;
    assert_eq!(
        said(vmm, "umount /late && grep -c ' /late ' /proc/mounts; true").await,
        "0"
    );
    begin(vmm, begun(late.clone()))
        .await
        .expect("a begin after the machine unmounted its disk");
    assert_eq!(
        said(vmm, "cat /late/note; grep -c ' /late ' /proc/mounts").await,
        "before it left\n1",
        "the disk the machine unmounted is mounted again"
    );
    println!("virtax-try: a disk the machine unmounted itself is mounted again by the next begin");

    // The machine unmounts the disk and mounts a tmpfs at the same path, which
    // may take the very id mountinfo gave the disk's mount: init knows its
    // mount by an id never given again, so a begin that keeps the disk mounts
    // it again (over the tmpfs) and one that lets it go takes only its own.
    said(
        vmm,
        "nsenter -t 1 -m -- umount /late && nsenter -t 1 -m -- mount -t tmpfs again /late",
    )
    .await;
    begin(vmm, begun(late.clone()))
        .await
        .expect("a begin keeping the disk the machine replaced with a tmpfs");
    assert_eq!(
        said(
            vmm,
            "stat -f -c %T /late; cat /late/note; grep -c ' /late ' /proc/mounts"
        )
        .await,
        "ext2/ext3\nbefore it left\n2",
        "the disk is mounted again over the machine's tmpfs"
    );
    begin(vmm, begun(Vec::new()))
        .await
        .expect("a begin letting go of the disk over the machine's tmpfs");
    assert_eq!(
        said(vmm, "stat -f -c %T /late; grep -c ' /late ' /proc/mounts").await,
        "tmpfs\n1",
        "only the disk is let go: the machine's tmpfs stays"
    );
    said(vmm, "nsenter -t 1 -m -- umount /late").await;
    begin(vmm, begun(late.clone()))
        .await
        .expect("the disk is mounted again");
    println!("virtax-try: a tmpfs the machine put in the disk's place is never taken for the disk");

    // A disk under one that leaves goes with it, and comes back after it.
    plugged(vmm, "deep", &deep_file).await;
    let both = vec![mount("late", "/late"), mount("deep", "/late/sub")];
    begun_with(vmm, "deep", &begun(both.clone())).await;
    assert_eq!(
        said(
            vmm,
            "echo deep > /late/sub/note && sync && cat /late/sub/note"
        )
        .await,
        "deep"
    );
    unplugged(vmm, "late").await;
    plugged(vmm, "late", &late_file).await;
    begun_with(vmm, "late", &begun(both.clone())).await;
    assert_eq!(
        said(
            vmm,
            "cat /late/note /late/sub/note; grep -c ' /late' /proc/mounts"
        )
        .await,
        "before it left\ndeep\n2",
        "the disk under the one that left is mounted again after it"
    );
    println!("virtax-try: a disk under one that left is mounted again after it");
    begin(vmm, begun(late.clone()))
        .await
        .expect("the disk under the other is let go");

    // The machine's own mount over the disk is left alone: a begin that
    // keeps the disk changes nothing, one that lets it go finds it in use.
    said(vmm, "nsenter -t 1 -m -- mount -t tmpfs over /late").await;
    begin(vmm, begun(late.clone()))
        .await
        .expect("a begin with the machine's mount over the disk");
    assert_eq!(
        said(vmm, "stat -f -c %T /late; grep -c ' /late ' /proc/mounts").await,
        "tmpfs\n2",
        "the machine's mount and the disk under it are both still there"
    );
    let busy = begin(vmm, begun(Vec::new()))
        .await
        .expect_err("a disk under the machine's own mount is in use");
    assert_eq!(busy.code(), tonic::Code::FailedPrecondition);
    said(vmm, "nsenter -t 1 -m -- umount /late").await;
    begin(vmm, begun(Vec::new()))
        .await
        .expect("the disk is let go once the machine's mount is gone");
    assert_eq!(said(vmm, "grep -c ' /late ' /proc/mounts; true").await, "0");
    println!("virtax-try: the machine's own mount over a disk is never taken away in its place");

    // A path through a symbolic link (a directory above it, as the mount
    // itself is never made on one): the disk is kept as it is.
    said(vmm, "mkdir -p /real/disk && ln -sfn /real /linked").await;
    let linked = vec![mount("late", "/linked/disk")];
    begin(vmm, begun(linked.clone()))
        .await
        .expect("a begin with the disk at a linked path");
    let id = "awk '$5 == \"/real/disk\" { print $1 }' /proc/self/mountinfo";
    let first = said(vmm, id).await;
    begin(vmm, begun(linked.clone()))
        .await
        .expect("a second begin with the disk at a linked path");
    let second = said(vmm, id).await;
    assert!(!first.is_empty(), "the disk is mounted through the link");
    assert_eq!(
        first, second,
        "a disk at a linked path is not mounted again"
    );
    println!("virtax-try: a disk at a path through a symbolic link is kept as it is ({first})");
    begin(vmm, begun(Vec::new()))
        .await
        .expect("the linked disk is let go");
    unplugged(vmm, "late").await;
    unplugged(vmm, "deep").await;
}

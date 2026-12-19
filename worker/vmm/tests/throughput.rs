use std::collections::BTreeMap;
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
const MIB: u64 = 1 << 20;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn counted(name: &str, otherwise: u64) -> u64 {
    optional(name).map_or(otherwise, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    })
}

type Answers = tonic::Streaming<Characters>;

async fn open(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    first: &impl Message,
    depth: usize,
) -> (
    mpsc::Sender<CallRequest>,
    tokio::task::JoinHandle<Result<Answers, tonic::Status>>,
) {
    let (saying, said) = mpsc::channel(depth);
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
    (saying, calling)
}

async fn answers(vmm: &mut VmmClient<Channel>, method: &str, request: &impl Message) -> Answers {
    let (saying, calling) = open(vmm, method, request, 1).await;
    drop(saying);
    calling
        .await
        .expect("the call runs")
        .expect("the call is answered")
}

async fn one<A: Message + Default>(
    vmm: &mut VmmClient<Channel>,
    method: &str,
    request: &impl Message,
) -> Result<A, tonic::Status> {
    let (saying, calling) = open(vmm, method, request, 1).await;
    drop(saying);
    let mut answers = calling.await.expect("the call runs")?;
    let answer = answers.message().await?.expect("one answer");
    Ok(A::decode(answer.bytes.as_slice()).expect("an answer decodes"))
}

async fn shell(vmm: &mut VmmClient<Channel>, script: &str) -> String {
    let mut answers = answers(
        vmm,
        "/virtax.init.Init/Exec",
        &init::ExecRequest {
            command: vec!["sh".into(), "-c".into(), script.into()],
            ..Default::default()
        },
    )
    .await;
    let mut output = Vec::new();
    while let Some(answer) = answers.message().await.expect("exec runs") {
        match init::Written::decode(answer.bytes.as_slice())
            .expect("a written decodes")
            .written
        {
            Some(init::written::Written::Output(bytes) | init::written::Written::Errors(bytes)) => {
                output.extend(bytes);
            }
            Some(init::written::Written::Exited(_)) => break,
            Some(init::written::Written::Taken(_)) | None => {}
        }
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn ticks_per_second() -> f64 {
    // SAFETY: sysconf takes a plain number.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    f64::from(u32::try_from(ticks).unwrap_or(100))
}

fn cpu_of(stat: &str) -> Option<(String, u64)> {
    let (front, rest) = stat.rsplit_once(')')?;
    let name = front.split_once('(')?.1.to_owned();
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let user: u64 = fields.get(11)?.parse().ok()?;
    let system: u64 = fields.get(12)?.parse().ok()?;
    Some((name, user + system))
}

fn kind(thread: &str) -> &'static str {
    if thread.starts_with("virtax-cpu") {
        "vcpus"
    } else if thread.starts_with("virtax-vsock") {
        "vsock device"
    } else {
        "vmm runtime"
    }
}

fn threads(pid: u32) -> BTreeMap<&'static str, u64> {
    let mut by = BTreeMap::new();
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return by;
    };
    for task in tasks.flatten() {
        if let Ok(stat) = std::fs::read_to_string(task.path().join("stat"))
            && let Some((name, ticks)) = cpu_of(&stat)
        {
            *by.entry(kind(&name)).or_default() += ticks;
        }
    }
    by
}

fn own_cpu() -> u64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|stat| cpu_of(&stat))
        .map_or(0, |(_, ticks)| ticks)
}

fn vmm_pid(orders: &std::path::Path) -> u32 {
    let wanted = orders.to_string_lossy().into_owned();
    std::fs::read_dir("/proc")
        .expect("/proc is readable")
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .find(|pid| {
            std::fs::read(format!("/proc/{pid}/cmdline"))
                .map(|line| String::from_utf8_lossy(&line).contains(&wanted))
                .unwrap_or(false)
        })
        .expect("the vmm runs")
}

async fn guest_cpu(vmm: &mut VmmClient<Channel>) -> (u64, u64) {
    let stat = shell(vmm, "head -1 /proc/stat").await;
    let fields: Vec<u64> = stat
        .split_whitespace()
        .skip(1)
        .filter_map(|field| field.parse().ok())
        .collect();
    let idle = fields.get(3).copied().unwrap_or(0) + fields.get(4).copied().unwrap_or(0);
    let total: u64 = fields.iter().take(8).sum();
    (total - idle, total)
}

struct Measure {
    pid: u32,
    started: Instant,
    host: BTreeMap<&'static str, u64>,
    own: u64,
    guest: (u64, u64),
}

impl Measure {
    async fn start(pid: u32, vmm: &mut VmmClient<Channel>) -> Self {
        let guest = guest_cpu(vmm).await;
        Self {
            pid,
            host: threads(pid),
            own: own_cpu(),
            guest,
            started: Instant::now(),
        }
    }

    async fn end(self, vmm: &mut VmmClient<Channel>, what: &str, bytes: u64) {
        let took = self.started.elapsed();
        let host = threads(self.pid);
        let own = own_cpu();
        let guest = guest_cpu(vmm).await;
        let seconds = took.as_secs_f64();
        let ticks = ticks_per_second();
        let share =
            |used: u64| f64::from(u32::try_from(used).unwrap_or(u32::MAX)) / ticks / seconds;
        let mut spent = Vec::new();
        for (kind, after) in &host {
            let before = self.host.get(kind).copied().unwrap_or(0);
            spent.push(format!("{kind} {:.2}", share(after - before)));
        }
        spent.push(format!("caller {:.2}", share(own - self.own)));
        let busy = guest.0 - self.guest.0;
        let total = guest.1 - self.guest.1;
        println!(
            "virtax-try: {what}: {} MiB in {took:.2?}: {:.1} MB/s; cpus busy: {}; guest busy {busy}/{total} ticks",
            bytes / MIB,
            bytes as f64 / seconds / 1e6,
            spent.join(", "),
        );
    }
}

fn head(size: u64) -> String {
    format!("head -c {size} /dev/zero")
}

fn dd(size: u64) -> String {
    format!("dd if=/dev/zero bs=1M count={} 2>/dev/null", size / MIB)
}

async fn exec_output(vmm: &mut VmmClient<Channel>, script: String) -> (u64, usize) {
    let mut answers = answers(
        vmm,
        "/virtax.init.Init/Exec",
        &init::ExecRequest {
            command: vec!["sh".into(), "-c".into(), script],
            ..Default::default()
        },
    )
    .await;
    let (mut got, mut messages) = (0u64, 0usize);
    while let Some(answer) = answers.message().await.expect("exec runs") {
        messages += 1;
        match init::Written::decode(answer.bytes.as_slice())
            .expect("a written decodes")
            .written
        {
            Some(init::written::Written::Output(bytes)) => got += bytes.len() as u64,
            Some(init::written::Written::Errors(bytes)) => {
                panic!("head wrote errors: {}", String::from_utf8_lossy(&bytes))
            }
            Some(init::written::Written::Exited(exited)) => {
                assert_eq!(exited.exited, Some(init::exited::Exited::Code(0)));
                break;
            }
            Some(init::written::Written::Taken(_)) | None => {}
        }
    }
    (got, messages)
}

async fn write_file(vmm: &mut VmmClient<Channel>, path: &str, size: u64, chunk: u64) -> u64 {
    let (saying, calling) = open(
        vmm,
        "/virtax.files.Files/Write",
        &files::WriteRequest {
            path: path.as_bytes().to_vec(),
            size: Some(size),
            ..Default::default()
        },
        16,
    )
    .await;
    let piece = vec![0x5a_u8; usize::try_from(chunk).expect("a chunk fits")];
    let mut left = size;
    while left > 0 {
        let length = left.min(chunk);
        let bytes = files::WriteRequest {
            bytes: Some(files::Chunk {
                bytes: piece[..usize::try_from(length).expect("a chunk fits")].to_vec(),
            }),
            ..Default::default()
        }
        .encode_to_vec();
        saying
            .send(CallRequest {
                method: String::new(),
                said: Some(Characters { bytes }),
            })
            .await
            .expect("the write takes bytes");
        left -= length;
    }
    drop(saying);
    let mut answers = calling
        .await
        .expect("the call runs")
        .expect("the write is taken");
    let answer = answers
        .message()
        .await
        .expect("the write is answered")
        .expect("the written entry");
    files::Entry::decode(answer.bytes.as_slice())
        .expect("an entry decodes")
        .size
}

async fn read_file(vmm: &mut VmmClient<Channel>, path: &str) -> (u64, usize) {
    let mut answers = answers(
        vmm,
        "/virtax.files.Files/Read",
        &files::ReadRequest {
            path: path.as_bytes().to_vec(),
            ..Default::default()
        },
    )
    .await;
    let (mut got, mut messages) = (0u64, 0usize);
    while let Some(answer) = answers.message().await.expect("the read runs") {
        messages += 1;
        match files::Read::decode(answer.bytes.as_slice())
            .expect("a read decodes")
            .read
        {
            Some(files::read::Read::Chunk(chunk)) => got += chunk.bytes.len() as u64,
            Some(files::read::Read::End(end)) => assert_eq!(end.sent, got),
            _ => {}
        }
    }
    (got, messages)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "boots a machine with init from its assets: needs KVM and the files that VIRTAX_TRY_* name"]
async fn moves_bytes_between_the_vmm_and_init() {
    let program = wanted("VIRTAX_TRY_VMM");
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let boot = wanted("VIRTAX_TRY_BOOT");
    let assets = wanted("VIRTAX_TRY_ASSETS");
    let library = wanted("VIRTAX_TRY_LIBRARY");
    let work = wanted("VIRTAX_TRY_WORK");
    let size = counted("VIRTAX_TRY_MIB", 256) * MIB;
    let chunk = counted("VIRTAX_TRY_CHUNK_KIB", 1024) << 10;
    let rounds = counted("VIRTAX_TRY_ROUNDS", 2);
    let at = optional("VIRTAX_TRY_AT").unwrap_or_else(|| "/dev/shm/virtax-throughput".into());

    let orders = std::path::Path::new(&work).join("virtax-inside-vmm.sock");
    let mut running = Running::start(
        &program,
        &["--orders", orders.to_str().expect("a path in UTF-8")],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let pid = vmm_pid(&orders);
    let memory = 2u64 << 30;
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-inside-throughput".into(),
            cpus: 2,
            memory,
            most: Some(machine::Most { cpus: 2, memory }),
            blocks: vec![machine::Block {
                name: "boot".into(),
                volume: "boot".into(),
            }],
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
                    "console=ttyS0 quiet panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library {library}"
                ),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: None,
            assets: Some(Assets { from: vec![assets] }),
            files: vec![File {
                block: "boot".into(),
                file: boot,
            }],
            state: None,
        }),
    })
    .await
    .expect("the vmm takes the machine");
    vmm.start(StartRequest { paused: None })
        .await
        .expect("the machine starts");

    let started = Instant::now();
    loop {
        let which = tokio::time::timeout(
            Duration::from_secs(5),
            one::<init::WhichAnswer>(&mut vmm, "/virtax.init.Root/Which", &init::WhichRequest {}),
        )
        .await;
        if matches!(which, Ok(Ok(_))) {
            break;
        }
        assert!(started.elapsed() < PATIENCE, "init never answered");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    one::<init::BeginAnswer>(
        &mut vmm,
        "/virtax.init.Init/Begin",
        &init::BeginRequest {
            run: Some(init::Run {
                command: vec!["sleep".into(), "infinity".into()],
                ..Default::default()
            }),
            machine: "virtax-inside-throughput".into(),
            name: Some("virtax-inside-throughput".into()),
            ..Default::default()
        },
    )
    .await
    .expect("the machine begins");
    println!(
        "virtax-try: the machine is up; {} MiB each way, {} KiB chunks written, at {at}; {}",
        size / MIB,
        chunk >> 10,
        shell(
            &mut vmm,
            &format!("uname -r; df -h $(dirname {at}) | tail -1")
        )
        .await
        .replace('\n', " | ")
    );

    for producer in [head(size), dd(size)] {
        let started = Instant::now();
        shell(&mut vmm, &format!("{producer} | cat >/dev/null")).await;
        let took = started.elapsed();
        println!(
            "virtax-try: inside alone, {producer} | cat takes {took:.2?}: {:.1} MB/s",
            size as f64 / took.as_secs_f64() / 1e6
        );
    }
    for round in 1..=rounds {
        println!("virtax-try: round {round}");
        for producer in [head(size), dd(size)] {
            let measure = Measure::start(pid, &mut vmm).await;
            let (got, messages) = exec_output(&mut vmm, producer.clone()).await;
            assert_eq!(got, size);
            measure
                .end(
                    &mut vmm,
                    &format!("exec stdout of {producer} ({messages} messages)"),
                    got,
                )
                .await;
        }

        let measure = Measure::start(pid, &mut vmm).await;
        let written = write_file(&mut vmm, &at, size, chunk).await;
        assert_eq!(written, size);
        measure.end(&mut vmm, "files write", written).await;

        let measure = Measure::start(pid, &mut vmm).await;
        let (got, messages) = read_file(&mut vmm, &at).await;
        assert_eq!(got, size);
        measure
            .end(&mut vmm, &format!("files read ({messages} messages)"), got)
            .await;
        shell(&mut vmm, &format!("rm -f {at}")).await;
    }

    vmm.stop(StopRequest { grace: None })
        .await
        .expect("the machine stops");
    running.stop().await;
}

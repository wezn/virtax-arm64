use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use virtax_host_module::{Control, MemoryName, Region};
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const BOOT: Duration = Duration::from_secs(60);
const UP: &str = "virtax-guest: up";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

struct Console {
    seen: Arc<Mutex<String>>,
    cursor: usize,
    typing: mpsc::Sender<ConsoleRequest>,
    reading: tokio::task::JoinHandle<()>,
}

impl Drop for Console {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

impl Console {
    async fn open(vmm: &mut VmmClient<Channel>, tag: &'static str) -> Self {
        let (typing, typed) = mpsc::channel(16);
        let mut written = vmm
            .console(ReceiverStream::new(typed))
            .await
            .expect("the vmm opens its console")
            .into_inner();
        let seen = Arc::new(Mutex::new(String::new()));
        let filling = seen.clone();
        let reading = tokio::spawn(async move {
            while let Ok(Some(characters)) = written.message().await {
                let text = String::from_utf8_lossy(&characters.bytes).into_owned();
                for line in text.lines().filter(|line| line.contains("virtax-")) {
                    println!("[{tag}] {line}");
                }
                filling
                    .lock()
                    .expect("the lock is not poisoned")
                    .push_str(&text);
            }
        });
        Self {
            seen,
            cursor: 0,
            typing,
            reading,
        }
    }

    fn find(&mut self, wanted: &str) -> Option<String> {
        let seen = self.seen.lock().expect("the lock is not poisoned");
        let at = seen[self.cursor..].find(wanted)?;
        let end = self.cursor + at + seen[self.cursor + at..].find('\n')?;
        let line = seen[self.cursor + at..end].trim_end().to_owned();
        self.cursor = end;
        Some(line)
    }

    async fn wait(&mut self, wanted: &str) -> String {
        let started = Instant::now();
        loop {
            if let Some(line) = self.find(wanted) {
                return line;
            }
            assert!(
                started.elapsed() < BOOT,
                "the machine never wrote {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn run(&mut self, command: &str, mark: &str) -> String {
        self.typing
            .send(ConsoleRequest {
                typed: Some(Characters {
                    bytes: format!("echo virtax-try: {mark}-$((40 + 2)) $({command})\n")
                        .into_bytes(),
                }),
            })
            .await
            .expect("the console takes what is typed");
        self.wait(&format!("virtax-try: {mark}-42")).await
    }
}

fn field(line: &str, index: usize) -> String {
    line.split_whitespace()
        .nth(index)
        .unwrap_or_else(|| panic!("nothing at {index} in {line:?}"))
        .to_owned()
}

fn ping(address: &str) {
    let output = Command::new("ping")
        .args(["-c", "3", "-W", "2", address])
        .output()
        .expect("ping runs");
    assert!(
        output.status.success(),
        "the host cannot reach {address}: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let summary = String::from_utf8_lossy(&output.stdout);
    if let Some(line) = summary.lines().find(|line| line.contains("packets")) {
        println!("virtax-try: ping {address}: {line}");
    }
}

fn ip(arguments: &[&str]) {
    let status = Command::new("ip")
        .args(arguments)
        .status()
        .expect("ip runs");
    assert!(status.success(), "ip {arguments:?} failed");
}

struct Vmm {
    running: Running,
    client: VmmClient<Channel>,
    console: Console,
}

impl Vmm {
    async fn start(program: &str, directory: &Path, name: &'static str) -> Self {
        let orders = directory.join(format!("{name}.sock"));
        let blocks = directory.join("blocks.sock");
        let mut running = Running::start(
            program,
            &[
                "--orders",
                orders.to_str().expect("a path in UTF-8"),
                "--storage",
                blocks.to_str().expect("a path in UTF-8"),
            ],
        );
        let mut client = VmmClient::new(unix(&mut running, &orders).await);
        let console = Console::open(&mut client, name).await;
        Self {
            running,
            client,
            console,
        }
    }
}

fn region(
    control: &Control,
    size: u64,
    over: &[virtax_host_module::MemoryLayerName],
    name: &str,
) -> (Region, MemoryName) {
    let own = virtax_host_module::MemoryLayerName::try_from(format!("{name}-own"))
        .expect("a valid layer name");
    let region = control
        .create(virtax_machine::Bytes(size), over, &own)
        .expect("the module answers create")
        .expect("the layers exist");
    let memory = MemoryName::try_from(name.to_owned()).expect("a valid memory name");
    control
        .map(&region.name, &memory, virtax_machine::Bytes(0))
        .expect("the module answers map")
        .expect("the region exists");
    (region, memory)
}

#[expect(
    clippy::too_many_arguments,
    reason = "a test builds its requests in one place"
)]
fn take(
    cpus: u32,
    memory: u64,
    kernel: &str,
    disk: &Path,
    module: Option<&MemoryName>,
    tap: Option<&str>,
    address: Option<&str>,
    state: Option<Saved>,
) -> TakeRequest {
    let mut command_line = String::from("console=ttyS0 root=/dev/vda rw init=/init panic=-1");
    if let Some(address) = address {
        command_line.push_str(&format!(" virtax_address={address}"));
    }
    TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-try".into(),
            cpus,
            memory,
            most: Some(machine::Most { cpus, memory }),
            blocks: vec![machine::Block {
                name: "root".into(),
                volume: "root".into(),
            }],
            boot: Some(machine::Boot {
                by: machine::boot::By::Kernel.into(),
                block: "root".into(),
            }),
            nets: address
                .iter()
                .map(|address| machine::Net {
                    name: "eth0".into(),
                    address: (*address).to_owned(),
                })
                .collect(),
        }),
        fittings: Some(Fittings {
            interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
            seen: None,
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: kernel.to_owned(),
                command_line,
                initramfs: None,
            })),
            taps: tap
                .iter()
                .map(|tap| Tap {
                    net: "eth0".into(),
                    tap: (*tap).to_owned(),
                    largest: None,
                })
                .collect(),
            memory: module.map(ToString::to_string),
            assets: None,
            files: vec![File {
                block: "root".into(),
                file: disk.to_str().expect("a path in UTF-8").to_owned(),
            }],
            state,
        }),
    }
}

#[tokio::test]
#[ignore = "needs root, KVM, the host module loaded, and the files that VIRTAX_TRY_* name"]
async fn a_second_vmm_carries_on_over_the_frozen_layer() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let cpus: u32 = optional("VIRTAX_TRY_CPUS").map_or(2, |cpus| cpus.parse().unwrap());
    let size: u64 =
        optional("VIRTAX_TRY_MEMORY_MIB").map_or(1024, |mib| mib.parse().unwrap()) << 20;
    let network = optional("VIRTAX_TRY_TAP").map(|tap| {
        (
            tap,
            wanted("VIRTAX_TRY_ADDRESS"),
            wanted("VIRTAX_TRY_SECOND_TAP"),
            wanted("VIRTAX_TRY_BRIDGE"),
        )
    });
    let directory = tempfile::tempdir().unwrap();
    let first_disk = directory.path().join("first.ext4");
    let second_disk = directory.path().join("second.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &first_disk).unwrap();

    let control = Control::open().expect("the host module is loaded");
    let pid = std::process::id();
    let (first_region, first_memory) =
        region(&control, size, &[], &format!("virtax-try-{pid}-first"));
    println!(
        "virtax-try: the first machine's memory is {first_memory}: region {} with its own layer {}",
        first_region.name, first_region.chain.own
    );

    let mut first = Vmm::start(&program, directory.path(), "first").await;
    first
        .client
        .take(take(
            cpus,
            size,
            &kernel,
            &first_disk,
            Some(&first_memory),
            network.as_ref().map(|(tap, ..)| tap.as_str()),
            network.as_ref().map(|(_, address, ..)| address.as_str()),
            None,
        ))
        .await
        .unwrap();
    first.client.start(StartRequest::default()).await.unwrap();
    println!("virtax-try: {}", first.console.wait(UP).await);
    let kept = first
        .console
        .run(
            "dd if=/dev/urandom of=/kept bs=1M count=4 2>/dev/null && sync && sha256sum /kept",
            "kept",
        )
        .await;
    let before: f64 = field(&first.console.run("cat /proc/uptime", "uptime").await, 2)
        .parse()
        .unwrap();
    if let Some((_, address, ..)) = &network {
        ping(address);
    }

    let paused = Instant::now();
    first.client.pause(PauseRequest::default()).await.unwrap();
    let pausing = paused.elapsed();
    let saving = Instant::now();
    let state = first
        .client
        .save(SaveRequest::default())
        .await
        .unwrap()
        .into_inner();
    let saving = saving.elapsed();
    let freezing = Instant::now();
    let frozen = first_region.chain.own.clone();
    let next =
        virtax_host_module::MemoryLayerName::try_from(format!("{}.next", first_region.chain.own))
            .unwrap();
    let after_freeze = control.freeze(&first_region.name, &next).unwrap().unwrap();
    let freezing = freezing.elapsed();
    let copying = Instant::now();
    std::fs::copy(&first_disk, &second_disk).unwrap();
    let copying = copying.elapsed();
    let resuming = Instant::now();
    first.client.resume(ResumeRequest::default()).await.unwrap();
    let resuming = resuming.elapsed();
    println!(
        "virtax-try: pause {pausing:?} + save {saving:?} ({} bytes) + resume {resuming:?} = {:?}; freezing the region took {freezing:?} and copying the disk {copying:?} while it was held",
        state.bytes.len(),
        pausing + saving + resuming
    );
    println!(
        "virtax-try: froze {frozen}; the first machine writes into {} now",
        after_freeze.chain.own
    );
    first.console.run("echo resumed", "resumed").await;
    if let Some((_, address, ..)) = &network {
        ping(address);
    }

    let mut plain = Vmm::start(&program, directory.path(), "plain").await;
    plain
        .client
        .take(take(
            cpus,
            size,
            &kernel,
            &second_disk,
            None,
            None,
            None,
            Some(state.clone()),
        ))
        .await
        .unwrap();
    let refused = plain
        .client
        .start(StartRequest::default())
        .await
        .expect_err("a state does not carry on in plain memory");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    println!("virtax-try: plain memory is refused: {}", refused.message());
    drop(plain);

    let (second_region, second_memory) = region(
        &control,
        size,
        std::slice::from_ref(&frozen),
        &format!("virtax-try-{pid}-second"),
    );
    println!(
        "virtax-try: the second machine's memory is {second_memory}: region {} over {frozen}, with its own layer {}",
        second_region.name, second_region.chain.own
    );
    if let Some((_, _, second_tap, _)) = &network {
        ip(&["link", "set", second_tap, "nomaster"]);
    }
    let mut second = Vmm::start(&program, directory.path(), "second").await;
    second
        .client
        .take(take(
            cpus,
            size,
            &kernel,
            &second_disk,
            Some(&second_memory),
            network.as_ref().map(|(_, _, tap, _)| tap.as_str()),
            network.as_ref().map(|(_, address, ..)| address.as_str()),
            Some(state),
        ))
        .await
        .unwrap();
    let carrying = Instant::now();
    let busy = second
        .client
        .start(StartRequest::default())
        .await
        .unwrap()
        .into_inner();
    println!(
        "virtax-try: the second vmm carried on from the state in {:?}",
        carrying.elapsed()
    );
    assert_eq!(busy.phase(), machine::Phase::Running);
    let after: f64 = field(&second.console.run("cat /proc/uptime", "carried").await, 2)
        .parse()
        .unwrap();
    assert!(after >= before, "the second machine started again");
    assert!(
        second.console.find(UP).is_none(),
        "the second machine booted"
    );
    let again = second.console.run("sha256sum /kept", "kept").await;
    assert_eq!(field(&again, 2), field(&kept, 2));
    first.console.run("echo still-here", "first").await;
    second.console.run("echo also-here", "second").await;
    println!("virtax-try: both machines run, from uptime {before}: the second at {after}");
    let written = control
        .written(&second_region.name, second_region.size)
        .unwrap()
        .unwrap();
    let pages: u64 = written.iter().map(|run| run.size.0 / 4096).sum();
    println!(
        "virtax-try: the second machine has written {pages} pages into its own layer {}",
        second_region.chain.own
    );

    if let Some((tap, address, second_tap, bridge)) = &network {
        first.client.stop(StopRequest::default()).await.unwrap();
        ip(&["link", "set", tap, "nomaster"]);
        ip(&["link", "set", second_tap, "master", bridge]);
        ip(&["neigh", "flush", "dev", bridge]);
        ping(address);
        println!("virtax-try: the second machine answers on its own tap");
    }

    for mut vmm in [first, second] {
        let _ = vmm.client.stop(StopRequest::default()).await;
        drop(vmm.console);
        assert!(vmm.running.stop().await.success());
    }
    for region in [&second_region.name, &first_region.name] {
        control.remove(region).unwrap().unwrap();
    }
    println!("virtax-try: both regions are given up");
}

/// A machine started from a point as a move's target starts it: a second vmm
/// prepared ahead over a region on the frozen layer, as the first was built,
/// then given the state. A state it cannot read is refused and leaves what
/// was built ahead as it was; the good state given after it, to the same
/// vmm, runs the machine on with its memory as it was when it was saved.
#[tokio::test]
#[ignore = "needs root, KVM, the host module loaded, and the files that VIRTAX_TRY_* name"]
async fn a_machine_prepared_over_the_frozen_layer_keeps_it_through_a_state_it_cannot_read() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let cpus: u32 = optional("VIRTAX_TRY_CPUS").map_or(2, |cpus| cpus.parse().unwrap());
    let size: u64 =
        optional("VIRTAX_TRY_MEMORY_MIB").map_or(1024, |mib| mib.parse().unwrap()) << 20;
    let directory = tempfile::tempdir().unwrap();
    let first_disk = directory.path().join("first.ext4");
    let second_disk = directory.path().join("second.ext4");
    std::fs::copy(wanted("VIRTAX_TRY_ROOT"), &first_disk).unwrap();

    let control = Control::open().expect("the host module is loaded");
    let pid = std::process::id();
    let (first_region, first_memory) =
        region(&control, size, &[], &format!("virtax-try-{pid}-pointed"));
    let mut first = Vmm::start(&program, directory.path(), "pointed").await;
    first
        .client
        .take(take(
            cpus,
            size,
            &kernel,
            &first_disk,
            Some(&first_memory),
            None,
            None,
            None,
        ))
        .await
        .unwrap();
    let built = first
        .client
        .start(StartRequest::default())
        .await
        .unwrap()
        .into_inner()
        .built
        .expect("a running machine says what it is built as");
    println!("virtax-try: {}", first.console.wait(UP).await);
    // Kept in the machine's memory only: a tmpfs of its own, on no disk.
    let kept = first
        .console
        .run(
            "mkdir -p /held && mount -t tmpfs held /held && dd if=/dev/urandom of=/held/kept bs=1M count=4 2>/dev/null && sha256sum /held/kept",
            "kept",
        )
        .await;

    first.client.pause(PauseRequest::default()).await.unwrap();
    let state = first
        .client
        .save(SaveRequest::default())
        .await
        .unwrap()
        .into_inner();
    let point = first_region.chain.own.clone();
    let next =
        virtax_host_module::MemoryLayerName::try_from(format!("{}.next", first_region.chain.own))
            .unwrap();
    control.freeze(&first_region.name, &next).unwrap().unwrap();
    std::fs::copy(&first_disk, &second_disk).unwrap();
    first.client.resume(ResumeRequest::default()).await.unwrap();

    let (second_region, second_memory) = region(
        &control,
        size,
        std::slice::from_ref(&point),
        &format!("virtax-try-{pid}-from-point"),
    );
    let mut second = Vmm::start(&program, directory.path(), "from-point").await;
    let asked = take(
        cpus,
        size,
        &kernel,
        &second_disk,
        Some(&second_memory),
        None,
        None,
        None,
    );
    let prepared = second
        .client
        .prepare(PrepareRequest {
            machine: asked.machine,
            fittings: asked.fittings,
            built: Some(*built),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        prepared.prepared,
        "the machine is built ahead and waits for its state"
    );

    let refused = second
        .client
        .restore(RestoreRequest {
            state: b"not a state".to_vec(),
            paused: None,
        })
        .await
        .expect_err("a state that cannot be read is refused");
    println!(
        "virtax-try: a state that cannot be read: {}",
        refused.message()
    );
    let held = second
        .client
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner();
    let Some(holding_answer::Holding::Busy(still)) = held.holding else {
        panic!("the vmm holds the machine after the refusal: {held:?}");
    };
    assert!(
        still.prepared,
        "what was built ahead is kept for the next state: {still:?}"
    );

    let busy = second
        .client
        .restore(RestoreRequest {
            state: state.bytes.clone(),
            paused: None,
        })
        .await
        .expect("the good state runs on what was built ahead")
        .into_inner();
    assert_eq!(busy.phase(), machine::Phase::Running);
    assert!(
        second.console.find(UP).is_none(),
        "the machine from the point booted"
    );
    let again = second.console.run("sha256sum /held/kept", "kept").await;
    assert_eq!(
        field(&again, 2),
        field(&kept, 2),
        "the machine from the point has the memory it was saved with"
    );
    first.console.run("echo still-here", "first").await;

    for mut vmm in [first, second] {
        let _ = vmm.client.stop(StopRequest::default()).await;
        drop(vmm.console);
        assert!(vmm.running.stop().await.success());
    }
    for region in [&second_region.name, &first_region.name] {
        control.remove(region).unwrap().unwrap();
    }
}

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const BOOT: Duration = Duration::from_secs(120);
const GRACE: f64 = 60.0;
const DOWN: Duration = Duration::from_secs(20);
const EXIT: Duration = Duration::from_secs(3);

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

async fn wait_for(seen: &Mutex<String>, wanted: &str, patience: Duration) {
    let started = Instant::now();
    while !seen
        .lock()
        .expect("the console is not poisoned")
        .contains(wanted)
    {
        assert!(
            started.elapsed() < patience,
            "the machine never wrote {wanted:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a cloud image by firmware: needs root, KVM and the files that VIRTAX_TRY_* name"]
async fn a_machine_by_firmware_stopped_gently_powers_itself_off_and_its_vmm_then_ends_on_term() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let mut running = Running::start(&program, &["--orders", orders.to_str().unwrap()]);
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);

    let seen = Arc::new(Mutex::new(String::new()));
    let (_typing, typed) = mpsc::channel::<ConsoleRequest>(1);
    let mut written = vmm
        .console(ReceiverStream::new(typed))
        .await
        .unwrap()
        .into_inner();
    let filling = seen.clone();
    let reading = tokio::spawn(async move {
        while let Ok(Some(characters)) = written.message().await {
            let text = String::from_utf8_lossy(&characters.bytes).into_owned();
            print!("{text}");
            filling
                .lock()
                .expect("the console is not poisoned")
                .push_str(&text);
        }
    });

    let mut changes = vmm
        .changes(ChangesRequest::default())
        .await
        .unwrap()
        .into_inner();
    changes.message().await.unwrap();

    let memory =
        optional("VIRTAX_TRY_MEMORY_MIB").map_or(2048, |mib| mib.parse::<u64>().unwrap()) << 20;
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-try-power".into(),
            cpus: 2,
            memory,
            most: Some(machine::Most { cpus: 2, memory }),
            blocks: vec![machine::Block {
                name: "root".into(),
                volume: "root".into(),
            }],
            boot: Some(machine::Boot {
                by: machine::boot::By::Firmware.into(),
                block: "root".into(),
            }),
            nets: Vec::new(),
        }),
        fittings: Some(Fittings {
            interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
            seen: None,
            boot: Some(fittings::Boot::Firmware(FirmwareBoot {
                firmware: wanted("VIRTAX_TRY_FIRMWARE"),
            })),
            taps: Vec::new(),
            memory: None,
            assets: None,
            files: vec![File {
                block: "root".into(),
                file: wanted("VIRTAX_TRY_DISK"),
            }],
            state: None,
        }),
    })
    .await
    .unwrap();
    vmm.start(StartRequest::default()).await.unwrap();
    wait_for(&seen, "login:", BOOT).await;

    let asked = Instant::now();
    let busy = vmm
        .stop(StopRequest { grace: Some(GRACE) })
        .await
        .unwrap()
        .into_inner();
    let took = asked.elapsed();
    println!("\nvirtax-try: a stop with {GRACE} s of grace answered {took:?} later");
    assert_eq!(busy.phase(), machine::Phase::Stopped);
    assert!(
        seen.lock()
            .expect("the console is not poisoned")
            .contains("reboot: Power down"),
        "the machine was ended before it powered itself off"
    );
    assert!(
        took < DOWN,
        "the machine powered itself off but its vmm waited out the grace: {took:?}"
    );

    let termed = Instant::now();
    let status = tokio::time::timeout(EXIT, running.stop())
        .await
        .expect("a vmm whose machine has stopped ends promptly on TERM");
    println!(
        "virtax-try: the vmm ended {:?} after TERM: {status}",
        termed.elapsed()
    );
    assert!(status.success(), "{status}");
    drop(changes);
    reading.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vmm_ends_promptly_on_term_while_its_caller_holds_its_changes_and_console() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let cache = directory.path().join("assets");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
            "--assets",
            cache.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let mut changes = vmm
        .changes(ChangesRequest::default())
        .await
        .unwrap()
        .into_inner();
    changes.message().await.unwrap();
    let (typing, typed) = mpsc::channel::<ConsoleRequest>(1);
    let written = vmm
        .console(ReceiverStream::new(typed))
        .await
        .unwrap()
        .into_inner();

    let termed = Instant::now();
    let status = tokio::time::timeout(EXIT, running.stop())
        .await
        .expect("a vmm ends promptly on TERM, though its caller holds its streams");
    println!("the vmm ended {:?} after TERM: {status}", termed.elapsed());
    assert!(status.success(), "{status}");
    drop((changes, written, typing, vmm));
}

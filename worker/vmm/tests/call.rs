use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use virtax_init_proto::init::{ReplaceRequest, WhichAnswer, WhichRequest};
use virtax_machine::proto as machine;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const BOOT: Duration = Duration::from_secs(60);
const LISTENING: &str = "listening on vsock port 7410";

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

type Vmm = VmmClient<tonic::transport::Channel>;

async fn console(vmm: &mut Vmm) -> (Arc<Mutex<String>>, mpsc::Sender<ConsoleRequest>) {
    let (typing, typed) = mpsc::channel(1);
    let mut written = vmm
        .console(ReceiverStream::new(typed))
        .await
        .expect("the vmm opens its console")
        .into_inner();
    let seen = Arc::new(Mutex::new(String::new()));
    let filling = seen.clone();
    tokio::spawn(async move {
        while let Ok(Some(characters)) = written.message().await {
            let text = String::from_utf8_lossy(&characters.bytes).into_owned();
            print!("{text}");
            filling.lock().expect("unpoisoned").push_str(&text);
        }
    });
    (seen, typing)
}

async fn call(vmm: &mut Vmm, method: &str, said: Vec<u8>) -> Result<Vec<Vec<u8>>, tonic::Status> {
    let request = CallRequest {
        method: method.into(),
        said: Some(Characters { bytes: said }),
    };
    let mut answers = vmm.call(tokio_stream::iter([request])).await?.into_inner();
    let mut messages = Vec::new();
    while let Some(answer) = answers.next().await {
        messages.push(answer?.bytes);
    }
    Ok(messages)
}

async fn which(vmm: &mut Vmm) -> String {
    let answers = call(
        vmm,
        "/virtax.init.Root/Which",
        WhichRequest {}.encode_to_vec(),
    )
    .await
    .expect("the machine answers which");
    let [answer] = answers.as_slice() else {
        panic!("one answer, not {answers:?}");
    };
    WhichAnswer::decode(answer.as_slice())
        .expect("an answer to which")
        .library
}

#[tokio::test]
#[ignore = "boots a machine: needs root, KVM and the files that VIRTAX_TRY_* name"]
async fn a_call_goes_to_the_machine_and_back() {
    let program =
        optional("VIRTAX_TRY_VMM").unwrap_or_else(|| env!("CARGO_BIN_EXE_virtax-vmm").into());
    let kernel = wanted("VIRTAX_TRY_KERNEL");
    let root = wanted("VIRTAX_TRY_ROOT");
    let memory: u64 = 512 << 20;

    let directory = tempfile::tempdir().expect("a directory");
    let orders = directory.path().join("vmm.sock");
    let mut running = Running::start(
        &program,
        &["--orders", orders.to_str().expect("a path in UTF-8")],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);

    let unoccupied = call(&mut vmm, "/virtax.init.Root/Which", Vec::new())
        .await
        .expect_err("no machine");
    println!(
        "virtax-try: a call with no machine: {:?} {}",
        unoccupied.code(),
        unoccupied.message()
    );
    assert_eq!(unoccupied.code(), tonic::Code::FailedPrecondition);

    let (seen, _typing) = console(&mut vmm).await;
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-inside-vsock".into(),
            cpus: 1,
            memory,
            most: Some(machine::Most { cpus: 1, memory }),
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
                command_line: "console=ttyS0 root=/dev/vda ro init=/init panic=-1".into(),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: None,
            assets: None,
            files: vec![File {
                block: "boot".into(),
                file: root,
            }],
            state: None,
        }),
    })
    .await
    .expect("the vmm takes the machine");
    let stopped = call(&mut vmm, "/virtax.init.Root/Which", Vec::new())
        .await
        .expect_err("a stopped machine");
    println!(
        "virtax-try: a call to a stopped machine: {:?} {}",
        stopped.code(),
        stopped.message()
    );
    assert_eq!(stopped.code(), tonic::Code::FailedPrecondition);

    let started = Instant::now();
    vmm.start(StartRequest::default())
        .await
        .expect("the machine starts");
    while !seen.lock().expect("unpoisoned").contains(LISTENING) {
        assert!(started.elapsed() < BOOT, "the machine never listened");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!(
        "\nvirtax-try: the machine listens {:?} after its start",
        started.elapsed()
    );

    let asked = Instant::now();
    let library = which(&mut vmm).await;
    println!(
        "virtax-try: Call /virtax.init.Root/Which went to the machine and back in {:?}: library {library:?}",
        asked.elapsed()
    );
    assert_eq!(library, "virtax-try-channel");
    let asked = Instant::now();
    let library = which(&mut vmm).await;
    println!(
        "virtax-try: again, over the same connection, in {:?}: library {library:?}",
        asked.elapsed()
    );

    let failed = call(
        &mut vmm,
        "/virtax.init.Root/Replace",
        ReplaceRequest {
            library: "next".into(),
        }
        .encode_to_vec(),
    )
    .await
    .expect_err("the stand-in replaces nothing");
    println!(
        "virtax-try: Call /virtax.init.Root/Replace came back with the machine's own status: {:?} {:?}",
        failed.code(),
        failed.message()
    );
    assert_eq!(failed.code(), tonic::Code::Unimplemented);

    let large = "x".repeat(3 << 20);
    let failed = call(
        &mut vmm,
        "/virtax.init.Root/Replace",
        ReplaceRequest { library: large }.encode_to_vec(),
    )
    .await
    .expect_err("the stand-in replaces nothing");
    println!(
        "virtax-try: a call of 3 MiB came back with {:?}",
        failed.code()
    );
    assert_eq!(failed.code(), tonic::Code::Unimplemented);

    vmm.pause(PauseRequest::default())
        .await
        .expect("the machine pauses");
    let paused = call(&mut vmm, "/virtax.init.Root/Which", Vec::new())
        .await
        .expect_err("a paused machine");
    println!(
        "virtax-try: a call to a paused machine: {:?} {}",
        paused.code(),
        paused.message()
    );
    assert_eq!(paused.code(), tonic::Code::FailedPrecondition);
    vmm.resume(ResumeRequest::default())
        .await
        .expect("the machine resumes");
    let library = which(&mut vmm).await;
    println!("virtax-try: after a pause and a resume: library {library:?}");

    vmm.stop(StopRequest::default())
        .await
        .expect("the machine stops");
    vmm.start(StartRequest::default())
        .await
        .expect("the machine starts again");
    let restarted = Instant::now();
    loop {
        match call(
            &mut vmm,
            "/virtax.init.Root/Which",
            WhichRequest {}.encode_to_vec(),
        )
        .await
        {
            Ok(_) => break,
            Err(status) => {
                assert!(
                    restarted.elapsed() < BOOT,
                    "the machine never answered: {status}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    println!(
        "\nvirtax-try: started again, a new channel answers {:?} after the start",
        restarted.elapsed()
    );
    vmm.stop(StopRequest::default())
        .await
        .expect("the machine stops");
}

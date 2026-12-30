use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, HostFile, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::assets::{Assets, SeenName, Shown};
use virtax_vmm::fitting::{self, Fittings, Saved, SeenFile};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::{Backing, Beginning, Setup, Vm};

const SIZE: u64 = 1 << 30;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

async fn which(vm: &Vm) -> Result<String, String> {
    let channel = virtax_vmm::call::channel(vm.connector(), vm.paused()).channel();
    let mut grpc = tonic::client::Grpc::new(channel);
    let asked = async {
        grpc.ready()
            .await
            .map_err(|error| format!("not ready: {error}"))?;
        grpc.unary(
            tonic::Request::new(virtax_init_proto::init::WhichRequest {}),
            tonic::codegen::http::uri::PathAndQuery::from_static("/virtax.init.Root/Which"),
            tonic_prost::ProstCodec::<
                virtax_init_proto::init::WhichRequest,
                virtax_init_proto::init::WhichAnswer,
            >::default(),
        )
        .await
        .map(|answer| answer.into_inner().library)
        .map_err(|status| format!("{status:?}"))
    };
    tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .map_err(|_| "no answer in 5 s".to_owned())?
}

async fn replace(vm: &Vm, library: &str) -> Result<String, String> {
    let channel = virtax_vmm::call::channel(vm.connector(), vm.paused()).channel();
    let mut grpc = tonic::client::Grpc::new(channel);
    let asked = async {
        grpc.ready()
            .await
            .map_err(|error| format!("not ready: {error}"))?;
        grpc.unary(
            tonic::Request::new(virtax_init_proto::init::ReplaceRequest {
                library: library.to_owned(),
            }),
            tonic::codegen::http::uri::PathAndQuery::from_static("/virtax.init.Root/Replace"),
            tonic_prost::ProstCodec::<
                virtax_init_proto::init::ReplaceRequest,
                virtax_init_proto::init::ReplaceAnswer,
            >::default(),
        )
        .await
        .map(|answer| answer.into_inner().library)
        .map_err(|status| format!("{status:?}"))
    };
    tokio::time::timeout(Duration::from_secs(30), asked)
        .await
        .map_err(|_| "no answer in 30 s".to_owned())?
}

async fn begin(vm: &Vm) -> Result<String, String> {
    let channel = virtax_vmm::call::channel(vm.connector(), vm.paused()).channel();
    let mut grpc = tonic::client::Grpc::new(channel);
    let asked = async {
        grpc.ready()
            .await
            .map_err(|error| format!("not ready: {error}"))?;
        grpc.unary(
            tonic::Request::new(virtax_init_proto::init::BeginRequest {
                run: Some(virtax_init_proto::init::Run {
                    command: vec!["/bin/sh".into(), "-c".into()],
                    args: vec!["while true; do sleep 1; done".into()],
                    ..Default::default()
                }),
                machine: "virtax-across".into(),
                name: Some("virtax-across".into()),
                ..Default::default()
            }),
            tonic::codegen::http::uri::PathAndQuery::from_static("/virtax.init.Init/Begin"),
            tonic_prost::ProstCodec::<
                virtax_init_proto::init::BeginRequest,
                virtax_init_proto::init::BeginAnswer,
            >::default(),
        )
        .await
        .map(|answer| answer.into_inner().began)
        .map_err(|status| format!("{status:?}"))
    };
    tokio::time::timeout(Duration::from_secs(60), asked)
        .await
        .map_err(|_| "no answer in 60 s".to_owned())?
}

fn machine() -> Machine {
    Machine {
        id: MachineId::from("virtax-across"),
        cpus: 2,
        memory: Bytes(SIZE),
        most: Most {
            cpus: 2,
            memory: Bytes(SIZE),
        },
        blocks: Blocks {
            first: Block {
                name: BlockName::from("boot"),
                volume: VolumeName::from("boot"),
            },
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: BlockName::from("boot"),
        },
        nets: Vec::new(),
    }
}

fn fittings(work: &Path, assets: &str, library: &str) -> Fittings {
    Fittings {
        interrupt_controller: fitting::InterruptController::GicV3,
        boot: fitting::Boot::Kernel {
            kernel: wanted("VIRTAX_TRY_KERNEL").into(),
            command_line: format!(
                "console=ttyS0 panic=-1 root=/dev/pmem0 rootfstype=erofs rootflags=dax ro init=/init/root -- --library {library}"
            ),
            initramfs: None,
        },
        taps: Default::default(),
        memory: None,
        files: BTreeMap::from([(
            BlockName::from("boot"),
            HostFile::from(work.join("boot.ext4").display().to_string()),
        )]),
        state: None,
        seen: None,
        assets: Some(Assets {
            from: vec![PathBuf::from(assets)],
        }),
    }
}

async fn started(
    work: &Path,
    fittings: Fittings,
    shown: &Shown,
    state: Option<virtax_vmm::proto::saved::State>,
) -> (Vm, Arc<Mutex<String>>) {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(state.is_none())
        .truncate(false)
        .open(work.join("memory"))
        .expect("the try goes on");
    if state.is_none() {
        file.set_len(2 * SIZE).expect("the try goes on");
    }
    let backing = Backing::File(Arc::new(file));
    let storage = Storage::new(
        &work.join("no-blocks.sock"),
        tokio::runtime::Handle::current(),
    );
    let seen = Arc::new(Mutex::new(String::new()));
    let (out, mut written) = virtax_vmm::vm::serial::output();
    {
        let seen = seen.clone();
        tokio::spawn(async move {
            while let Some(bytes) = written.recv().await {
                let text = String::from_utf8_lossy(&bytes).into_owned();
                print!("{text}");
                seen.lock().expect("not poisoned").push_str(&text);
            }
        });
    }
    let mapping = shown.mapping();
    let vm = tokio::task::spawn_blocking(move || {
        let (endings, _ended) = mpsc::unbounded_channel();
        let machine = machine();
        let setup = Setup {
            machine: &machine,
            fittings: &fittings,
            memory: &backing,
            storage: &storage,
            assets: Some(mapping),
            out,
            endings,
        };
        let beginning = match &state {
            Some(state) => Beginning::Carry(state),
            None => Beginning::Boot,
        };
        Vm::start(setup, beginning).expect("the machine starts")
    })
    .await
    .expect("the try goes on");
    (vm, seen)
}

/// Boots an oci machine on one build of init (VIRTAX_TRY_STEP=save), then
/// carries it on in another process with another build's directory
/// (VIRTAX_TRY_STEP=restore): over the assets it was saved on when they are
/// handed (VIRTAX_TRY_SEEN) or kept, refused naming both otherwise.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots and carries on an oci machine: needs KVM, a guest kernel and init's assets that VIRTAX_TRY_* name"]
async fn a_machine_is_carried_on_over_the_assets_it_was_saved_on_and_never_others() {
    let step = wanted("VIRTAX_TRY_STEP");
    let work = PathBuf::from(wanted("VIRTAX_TRY_WORK"));
    let assets = wanted("VIRTAX_TRY_ASSETS");
    let library = wanted("VIRTAX_TRY_LIBRARY");
    let cache = work.join(format!("cache-{step}"));
    let mut fitted = fittings(&work, &assets, &library);
    if step == "save" {
        let made = Instant::now();
        let mut shown = fitted
            .assets
            .as_ref()
            .expect("the try goes on")
            .shown(&cache)
            .expect("the try goes on");
        println!(
            "virtax-try across: the assets are shown in {:?}",
            made.elapsed()
        );
        let (vm, _) = started(&work, fitted, &shown, None).await;
        let booted = Instant::now();
        let answered = loop {
            match which(&vm).await {
                Ok(answered) => break answered,
                Err(error) => {
                    assert!(
                        booted.elapsed() < Duration::from_secs(90),
                        "init never answered: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        };
        assert_eq!(answered, library);
        if optional("VIRTAX_TRY_BEGIN").is_some() {
            let began = begin(&vm).await;
            println!("virtax-try across: began {began:?}");
            assert!(began.is_ok(), "{began:?}");
        }
        let _ = vm.pause();
        let mut state = vm.save().expect("the try goes on");
        let naming = Instant::now();
        let (name, file) = shown.seen(&cache).expect("the try goes on");
        println!(
            "virtax-try across: the state names the assets {name} ({} bytes, {} on disk) after {:?}",
            std::fs::metadata(&file).expect("the try goes on").len(),
            std::process::Command::new("du")
                .arg("-h")
                .arg(&file)
                .output()
                .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
                .unwrap_or_default(),
            naming.elapsed()
        );
        state.assets = name.to_string();
        std::fs::write(work.join("state"), virtax_vmm::saved::encode(&state))
            .expect("the try goes on");
        std::fs::copy(&file, work.join("pool.assets")).expect("the try goes on");
        tokio::task::spawn_blocking(move || drop(vm))
            .await
            .expect("the try goes on");
        return;
    }
    let state =
        virtax_vmm::saved::decode(&std::fs::read(work.join("state")).expect("the try goes on"))
            .expect("the try goes on");
    let taken: SeenName = state.assets.parse().expect("the try goes on");
    fitted.state = Some(Saved(virtax_vmm::saved::encode(&state)));
    fitted.seen = optional("VIRTAX_TRY_SEEN").map(|file| SeenFile {
        assets: taken.clone(),
        file: file.into(),
    });
    let resolving = Instant::now();
    let carried = virtax_vmm::orders::carried(&fitted, &taken, &cache);
    println!(
        "virtax-try across: the assets were settled in {:?}",
        resolving.elapsed()
    );
    let shown = match carried {
        Ok(shown) => shown,
        Err(status) => {
            println!("virtax-try across: refused: {}", status.message());
            assert!(status.message().contains(taken.as_str()), "{status:?}");
            assert!(optional("VIRTAX_TRY_SEEN").is_none(), "{status:?}");
            return;
        }
    };
    assert_eq!(
        shown.name(),
        &taken,
        "carried on over the assets it was saved on"
    );
    let (vm, console) = started(&work, fitted, &shown, Some(state)).await;
    let mut answers = Vec::new();
    for _ in 0..5 {
        answers.push(which(&vm).await);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    println!("virtax-try across: carried on; init answers {answers:?}");
    let mut shown = shown;
    if let Some(next) = optional("VIRTAX_TRY_NEXT_LIBRARY") {
        let name = std::path::Path::new(&next)
            .file_name()
            .and_then(|name| name.to_str())
            .expect("the library is named by its digest")
            .to_owned();
        shown
            .gain(
                std::path::Path::new(&next),
                &format!("init/{name}")
                    .parse()
                    .expect("a place in the assets"),
            )
            .expect("the carried machine gains this worker's library");
        let replaced = replace(&vm, &name).await;
        println!("virtax-try across: init replaced its library: {replaced:?}");
        let asked = Instant::now();
        let now = loop {
            match which(&vm).await {
                Ok(now) => break Ok(now),
                Err(_) if asked.elapsed() < Duration::from_secs(30) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => break Err(error),
            }
        };
        println!("virtax-try across: init answers {now:?} after the replace");
        assert_eq!(now.as_deref(), Ok(name.as_str()));
        let (gained, _) = shown.seen(&cache).expect("the gained assets are kept");
        assert_ne!(gained, taken);
        println!("virtax-try across: the machine sees the assets {gained} now");
    }
    assert!(
        !console
            .lock()
            .expect("not poisoned")
            .contains("Kernel panic")
    );
    tokio::task::spawn_blocking(move || drop(vm))
        .await
        .expect("the try goes on");
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
}

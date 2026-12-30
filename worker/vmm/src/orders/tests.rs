use std::fs;
use std::path::{Path, PathBuf};

use tokio_util::sync::CancellationToken;
use tonic::Request;
use virtax_machine::proto as machine;

use super::*;
use crate::assets::{Assets, seen};
use crate::proto::vmm_server::Vmm;
use crate::proto::{Fittings as Fitted, KernelBoot, TakeRequest, fittings};

struct Two {
    _first: tempfile::TempDir,
    _second: tempfile::TempDir,
    first: PathBuf,
    second: PathBuf,
}

fn library(root: &Path, build: &str) {
    fs::create_dir_all(root.join("init")).expect("dirs");
    fs::write(root.join("init/root"), vec![7u8; 5000]).expect("write");
    fs::write(
        root.join("init/0123abcd"),
        format!("a library, built in {build}\n").repeat(500),
    )
    .expect("write");
}

fn two() -> Two {
    let first = tempfile::tempdir().expect("a directory");
    let second = tempfile::tempdir().expect("a directory");
    library(first.path(), "/home/one/virtax");
    library(second.path(), "/home/two/virtax");
    Two {
        first: first.path().to_path_buf(),
        second: second.path().to_path_buf(),
        _first: first,
        _second: second,
    }
}

fn orders_in(cache: &Path) -> Orders {
    let storage = Storage::new(
        &cache.join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    Orders::new(storage, cache.to_path_buf(), CancellationToken::new())
}

#[tokio::test]
async fn local_ram_is_exclusive_and_does_not_replace_module_memory() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let cache = dir.path();
    let path = cache.join("ram.raw");
    let file = fs::File::create_new(&path)?;
    file.set_len(1 << 20)?;
    let storage = Storage::new(
        &cache.join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let local = Orders::configured(
        storage,
        cache.into(),
        CancellationToken::new(),
        None,
        Some(path),
    );
    let cluster = orders_in(cache);
    let mut fittings = Fittings::try_from(taking(cache, None, None).fittings.expect("fittings"))?;
    assert!(matches!(cluster.shared.backing(&fittings)?, Backing::Plain));
    let memory = local.shared.backing(&fittings)?;
    assert!(matches!(memory, Backing::File(_)));
    assert!(local.shared.backing(&fittings).is_err());
    assert!(file.try_lock().is_err());
    drop(memory);
    file.try_lock()?;
    file.unlock()?;

    fittings.memory = Some("module-memory".try_into()?);
    assert!(matches!(
        cluster.shared.backing(&fittings)?,
        Backing::Module(_)
    ));
    assert!(local.shared.backing(&fittings).is_err());
    Ok(())
}

fn state(assets: &str) -> proto::Saved {
    proto::Saved {
        bytes: crate::saved::encode(&crate::proto::saved::State {
            cpus: 1,
            memory: 1 << 30,
            assets: assets.to_owned(),
            ..Default::default()
        }),
    }
}

fn taking(from: &Path, saved: Option<proto::Saved>, seen: Option<proto::Seen>) -> TakeRequest {
    TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-carried".into(),
            cpus: 1,
            memory: 1 << 30,
            most: Some(machine::Most {
                cpus: 1,
                memory: 1 << 30,
            }),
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
        fittings: Some(Fitted {
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: "/nowhere/bzImage".into(),
                command_line: String::new(),
                initramfs: None,
            })),
            taps: Vec::new(),
            memory: None,
            files: Vec::new(),
            state: saved,
            seen,
            assets: Some(proto::Assets {
                from: vec![from.display().to_string()],
            }),
            interrupt_controller: crate::proto::saved::InterruptController::GicV3.into(),
        }),
    }
}

fn made(from: &Path, cache: &Path) -> (SeenName, PathBuf) {
    Assets {
        from: vec![from.to_path_buf()],
    }
    .shown(cache)
    .expect("shown")
    .seen(cache)
    .expect("seen")
}

async fn seen_now(orders: &Orders) -> String {
    orders
        .seen(Request::new(proto::SeenRequest {}))
        .await
        .expect("the vmm says what its machine sees")
        .into_inner()
        .assets
}

fn refusal(status: &Status) -> proto::OtherAssets {
    virtax_program::failure_detail::<proto::OtherAssets>(status, "virtax.vmm.OtherAssets")
        .unwrap_or_else(|| panic!("refused with OtherAssets, not {status:?}"))
}

#[tokio::test]
async fn two_builds_of_one_library_are_other_assets() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (first, _) = made(&two.first, cache.path());
    let (second, _) = made(&two.second, cache.path());
    assert_ne!(first, second);
    let (again, _) = made(&two.first, cache.path());
    assert_eq!(again, first);
}

#[tokio::test]
async fn a_state_without_its_assets_at_hand_is_refused_naming_both() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let (handed, _) = made(&two.second, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect_err("a state is not carried on over other assets");
    let other = refusal(&status);
    assert_eq!(other.taken, taken.as_str());
    assert_eq!(other.handed.as_deref(), Some(handed.as_str()));
    assert!(status.message().contains(taken.as_str()), "{status:?}");
    assert!(status.message().contains(handed.as_str()), "{status:?}");
}

#[tokio::test]
async fn a_state_is_carried_on_over_the_assets_handed_with_it() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, file) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            Some(proto::Seen {
                assets: taken.to_string(),
                file: file.display().to_string(),
            }),
        )))
        .await
        .expect("the vmm takes the machine over the assets its state names");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn a_state_is_carried_on_over_the_assets_this_worker_kept() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, cache.path());
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect("the vmm takes the machine over the assets it kept");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn a_state_is_carried_on_over_its_own_directories_when_they_come_out_the_same() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(
            &two.first,
            Some(state(taken.as_str())),
            None,
        )))
        .await
        .expect("the vmm takes the machine over what its directories make");
    assert_eq!(seen_now(&orders).await, taken.as_str());
}

#[tokio::test]
async fn assets_handed_under_a_name_they_do_not_have_are_refused() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (taken, _) = made(&two.first, elsewhere.path());
    let (other, file) = made(&two.second, elsewhere.path());
    let named = elsewhere.path().join("named-wrongly.assets");
    fs::copy(&file, &named).expect("copied");
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(
            &two.second,
            Some(state(taken.as_str())),
            Some(proto::Seen {
                assets: taken.to_string(),
                file: named.display().to_string(),
            }),
        )))
        .await
        .expect_err("assets are known by their bytes, not by what they are called");
    let refused = refusal(&status);
    assert_eq!(refused.taken, taken.as_str());
    assert_eq!(refused.handed.as_deref(), Some(other.as_str()));
}

#[tokio::test]
async fn a_state_that_names_no_assets_is_refused_for_a_machine_with_assets() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let status = orders
        .take(Request::new(taking(&two.second, Some(state("")), None)))
        .await
        .expect_err("a state that names no assets is carried on over no others");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(
        status.message().contains("names no assets"),
        "{}",
        status.message()
    );
}

#[tokio::test]
async fn what_a_machine_gained_is_seen_under_a_new_name_and_carries_on() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    let before = seen_now(&orders).await;
    let gained = two.second.join("init/0123abcd");
    orders
        .gain(Request::new(proto::GainRequest {
            file: gained.display().to_string(),
            at: "init/4567ef01".into(),
        }))
        .await
        .expect("gained");
    let after = seen_now(&orders).await;
    assert_ne!(before, after);
    assert_eq!(seen_now(&orders).await, after);
    let held_as = match &*lock(&orders.shared.holding) {
        Holding::Busy(held) => held.assets.as_ref().map(|shown| shown.name().to_string()),
        Holding::Spare => None,
    };
    assert_eq!(
        held_as.as_deref(),
        Some(after.as_str()),
        "how the vmm says its machine is built names the assets with what it gained, from the gain on"
    );

    let next = tempfile::tempdir().expect("a directory");
    let file = seen::kept(cache.path(), &after.parse().expect("a name"));
    let carried = orders_in(next.path());
    carried
        .take(Request::new(taking(
            &two.second,
            Some(state(&after)),
            Some(proto::Seen {
                assets: after.clone(),
                file: file.display().to_string(),
            }),
        )))
        .await
        .expect("the machine is carried on over what it gained");
    assert_eq!(seen_now(&carried).await, after);
    carried
        .gain(Request::new(proto::GainRequest {
            file: gained.display().to_string(),
            at: "init/89abcdef".into(),
        }))
        .await
        .expect("the carried machine gains this worker's library");
    let later = seen_now(&carried).await;
    assert_ne!(later, after);
    let opened = seen::open(&seen::kept(next.path(), &later.parse().expect("a name")))
        .expect("the gained assets open");
    assert!(opened.image.bytes() > 0);
}

fn shape() -> Shape {
    Shape {
        size: 1 << 30,
        queues: 2,
        room: Room {
            cpus: 4,
            memory: 2 << 30,
        },
        present: vec![true, true, false, true],
        reporting: true,
        blocks: vec![("data".into(), 2), ("root".into(), 1)],
    }
}

#[test]
fn a_machine_s_shape_comes_back_as_it_was_built() {
    let built = as_built(&shape());
    assert_eq!(built.present, vec![0, 1, 3]);
    assert_eq!(shape_of(&built).expect("a shape"), shape());
}

#[test]
fn a_shape_without_processors_or_queues_is_refused() {
    let mut built = as_built(&shape());
    built.room_cpus = 0;
    assert_eq!(
        shape_of(&built).err().map(|status| status.code()),
        Some(tonic::Code::InvalidArgument)
    );
    let mut built = as_built(&shape());
    built.blocks[0].queues = 0;
    assert_eq!(
        shape_of(&built).err().map(|status| status.code()),
        Some(tonic::Code::InvalidArgument)
    );
}

#[tokio::test]
async fn a_machine_taken_but_not_prepared_is_not_restored_nor_throttled() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.second, None, None)))
        .await
        .expect("the machine is taken");
    let restored = orders
        .restore(Request::new(proto::RestoreRequest {
            state: Vec::new(),
            paused: None,
        }))
        .await
        .expect_err("nothing is prepared");
    assert_eq!(restored.code(), tonic::Code::FailedPrecondition);
    let throttled = orders
        .throttle(Request::new(proto::ThrottleRequest { share: 0.5 }))
        .await
        .expect_err("a machine that does not run is not throttled");
    assert_eq!(throttled.code(), tonic::Code::FailedPrecondition);
    for share in [0.0, -1.0, 1.5, f64::NAN] {
        let refused = orders
            .throttle(Request::new(proto::ThrottleRequest { share }))
            .await
            .expect_err("a share out of range is refused");
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{share}");
    }
}

fn preparing(from: &Path, assets: Option<&SeenName>) -> proto::PrepareRequest {
    let taken = taking(from, None, None);
    proto::PrepareRequest {
        machine: taken.machine,
        fittings: taken.fittings,
        built: Some(proto::AsBuilt {
            assets: assets.map(ToString::to_string),
            ..as_built(&Shape {
                blocks: vec![("boot".into(), 1)],
                ..shape()
            })
        }),
    }
}

async fn spare(orders: &Orders) -> bool {
    matches!(
        orders
            .holding(Request::new(proto::HoldingRequest::default()))
            .await
            .expect("the vmm says what it holds")
            .into_inner()
            .holding,
        Some(proto::holding_answer::Holding::Spare(_))
    )
}

#[tokio::test]
async fn a_machine_is_not_prepared_over_other_assets_than_it_sees_where_it_runs() {
    let two = two();
    let elsewhere = tempfile::tempdir().expect("a directory");
    let (sees, _) = made(&two.first, elsewhere.path());
    let cache = tempfile::tempdir().expect("a directory");
    let (handed, _) = made(&two.second, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .prepare(Request::new(preparing(&two.second, Some(&sees))))
        .await
        .expect_err("a machine is not built ahead over assets it does not see");
    let other = refusal(&status);
    assert_eq!(other.taken, sees.as_str());
    assert_eq!(other.handed.as_deref(), Some(handed.as_str()));
    assert!(spare(&orders).await, "nothing is held after the refusal");
}

#[tokio::test]
async fn a_machine_is_prepared_over_the_assets_this_worker_kept_under_the_name_it_sees() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (sees, _) = made(&two.first, cache.path());
    let orders = orders_in(cache.path());
    let status = orders
        .prepare(Request::new(preparing(&two.second, Some(&sees))))
        .await
        .expect_err("plain memory cannot be prepared");
    assert!(
        virtax_program::failure_detail::<proto::OtherAssets>(&status, "virtax.vmm.OtherAssets")
            .is_none(),
        "the assets kept under the name it sees are the ones it is prepared over: {status:?}"
    );
    assert!(
        spare(&orders).await,
        "nothing is held after the machine is not prepared"
    );
}

#[tokio::test]
async fn a_machine_not_prepared_leaves_the_vmm_s_telemetry_naming_no_machine() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let storage = Storage::new(
        &cache.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let sink = virtax_program::telemetry::VmmSink::default();
    let orders = Orders::with_telemetry(
        storage,
        cache.path().to_path_buf(),
        CancellationToken::new(),
        Some(sink.clone()),
    );
    orders
        .prepare(Request::new(preparing(&two.second, None)))
        .await
        .expect_err("plain memory cannot be prepared");
    assert!(
        spare(&orders).await,
        "nothing is held after the machine is not prepared"
    );
    assert_eq!(
        sink.machine(),
        None,
        "the spare vmm's telemetry names no machine"
    );
}

/// What `end` does while it lets go of a machine's disks: it holds what the
/// vmm holds and waits, from a thread of its own, for an answer that only the
/// runtime's I/O brings. An order that looks at the vmm meanwhile must not
/// block the runtime's one worker, or that answer is never read.
#[test]
fn an_order_never_blocks_a_runtime_worker_while_what_the_vmm_holds_waits_on_the_runtime() {
    let (done, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime");
        let outcome = runtime.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let cache = tempfile::tempdir().expect("a directory");
            let orders = Arc::new(orders_in(cache.path()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("a listener");
            let at = listener.local_addr().expect("an address");
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.expect("a caller");
                tokio::time::sleep(Duration::from_millis(300)).await;
                stream.write_all(b"x").await.expect("an answer");
            });
            let (shared, runtime) = (orders.shared.clone(), tokio::runtime::Handle::current());
            let waiting = tokio::task::spawn_blocking(move || {
                let _held = lock(&shared.holding);
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            runtime.block_on(async {
                                let mut stream =
                                    tokio::net::TcpStream::connect(at).await.expect("connected");
                                let mut answer = [0u8; 1];
                                stream.read_exact(&mut answer).await.expect("the answer");
                            });
                        })
                        .join()
                        .expect("the waiting thread");
                });
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let looking = orders.clone();
            let looked = tokio::spawn(async move {
                looking
                    .holding(Request::new(crate::proto::HoldingRequest::default()))
                    .await
                    .map(|_| ())
            });
            waiting.await.expect("the holder let go");
            looked.await.expect("the look ended")
        });
        let _ = done.send(outcome.is_ok());
    });
    let answered = said
        .recv_timeout(Duration::from_secs(10))
        .expect("the vmm deadlocked: an order blocked the runtime's worker while what it holds waited on the runtime");
    assert!(answered, "the look at the vmm failed");
}

/// The window of `end`: the machine ended itself and its disks are being let
/// go. A stop or a start in it waits until `end` has said the machine is
/// stopped, never says so before; a pause, a save or a call says the machine
/// is ending.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_or_start_in_the_instant_a_machine_ends_itself_waits_until_its_disks_are_let_go() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = Arc::new(orders_in(cache.path()));
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.run = 1;
        held.ending = true;
    }
    let stopping = orders.clone();
    let stopped = tokio::spawn(async move {
        stopping
            .stop(Request::new(crate::proto::StopRequest { grace: None }))
            .await
    });
    let starting = orders.clone();
    let started = tokio::spawn(async move {
        starting
            .start(Request::new(crate::proto::StartRequest { paused: None }))
            .await
    });
    let paused = orders
        .pause(Request::new(crate::proto::PauseRequest {}))
        .await
        .expect_err("a machine that is ending is not paused");
    assert!(
        paused.message().contains("is ending"),
        "{}",
        paused.message()
    );
    let saved = orders
        .save(Request::new(crate::proto::SaveRequest {}))
        .await
        .expect_err("a machine that is ending is not saved");
    assert!(saved.message().contains("is ending"), "{}", saved.message());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopped.is_finished(),
        "a stop said the machine is stopped while its disks were still being let go"
    );
    assert!(
        !started.is_finished(),
        "a start went on while the machine's disks were still being let go"
    );
    {
        let shared = orders.shared.clone();
        tokio::task::spawn_blocking(move || {
            let mut holding = lock(&shared.holding);
            if let Holding::Busy(held) = &mut *holding {
                held.ending = false;
                held.phase = Phase::Stopped;
            }
            shared.publish(&holding);
            shared.ended.notify_all();
        })
        .await
        .expect("the end is done");
    }
    let stopped = tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the stop answers once the machine is stopped")
        .expect("the stop ended");
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the start answers once the machine is stopped")
        .expect("the start ended")
        .expect_err("this machine's kernel is nowhere, so it does not start");
    let stopped = stopped.expect_err("the machine was stopped already, by its own end");
    assert!(
        stopped.message().contains("phase it is in"),
        "{}",
        stopped.message()
    );
}

/// What `end` takes of a machine and drops, here one whose drop panics, as a
/// device's or a Lease's may.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        panic!("a device of the machine panics as it is let go");
    }
}

/// A panic while `end` lets go of a machine leaves it stopped, and a stop
/// that waited for the end answers instead of waiting for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_while_a_machine_that_ended_itself_is_let_go_leaves_it_stopped_and_nothing_waiting()
{
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = Arc::new(orders_in(cache.path()));
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.run = 1;
        held.ending = true;
    }
    let stopping = orders.clone();
    let stopped = tokio::spawn(async move {
        stopping
            .stop(Request::new(crate::proto::StopRequest { grace: None }))
            .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!stopped.is_finished(), "the stop waits for the end");
    let shared = orders.shared.clone();
    let panicked = tokio::task::spawn_blocking(move || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shared.let_go(1, PanicsOnDrop);
        }))
        .is_err()
    })
    .await
    .expect("the end ran");
    assert!(panicked, "the drop panicked");
    tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the stop answers after the end panicked")
        .expect("the stop ended")
        .expect_err("the machine is stopped already");
    let holding = lock(&orders.shared.holding);
    let Holding::Busy(held) = &*holding else {
        panic!("the machine is still held");
    };
    assert!(!held.ending, "the machine is no longer ending");
    assert_eq!(held.phase, Phase::Stopped);
}

#[test]
fn a_host_that_shows_less_than_the_machine_was_shown_refuses_it_naming_what_it_lacks() {
    let shown: crate::vm::arch::Shown = SHOWN.parse().expect("it reads");
    let more = MORE.parse().expect("it reads");
    assert!(shows(&shown, &more).is_ok());
    let less = LESS.parse().expect("it reads");
    let refused = shows(&shown, &less).expect_err("the host lacks part of it");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let detail: proto::CannotShow =
        virtax_program::failure_detail(&refused, "virtax.vmm.CannotShow").expect("it says what");
    assert_eq!(detail.lacks, [LACKS]);
}

#[cfg(target_arch = "x86_64")]
const SHOWN: &str = "leaf 0x7.0 Ecx 0x80, leaf 0x80000008.0 Ebx 0x100000";
#[cfg(target_arch = "x86_64")]
const MORE: &str = "leaf 0x7.0 Ecx 0xff, leaf 0x80000008.0 Ebx 0x300000";
#[cfg(target_arch = "x86_64")]
const LESS: &str = "leaf 0x80000008.0 Ebx 0x100000";
#[cfg(target_arch = "x86_64")]
const LACKS: &str = "leaf 0x7.0 Ecx 0x80 (bit 7)";
#[cfg(target_arch = "aarch64")]
const SHOWN: &str = "MIDR_EL1 0x411fd401, ID_AA64ISAR0_EL1 0x20";
#[cfg(target_arch = "aarch64")]
const MORE: &str = "MIDR_EL1 0x411fd402, ID_AA64ISAR0_EL1 0x1120";
#[cfg(target_arch = "aarch64")]
const LESS: &str = "MIDR_EL1 0x411fd401, ID_AA64ISAR0_EL1 0x10";
#[cfg(target_arch = "aarch64")]
const LACKS: &str = "ID_AA64ISAR0_EL1 bits 4..7 0x2 (this host has 0x1)";

/// A later build may write what a machine is shown in a form this one cannot
/// read: it is not compared, and the restore decides.
#[test]
fn what_a_machine_is_shown_that_cannot_be_read_is_not_compared() {
    for later in ["leaf seven", "leaf 0x7.0 Ecx 0x80 avx512f", "cpu model 85"] {
        assert!(shows_here(later).is_ok(), "{later}");
    }
}

/// On arm64 a device is not plugged into or taken from a machine while it
/// runs: refused in the spec's words, with the machine's architecture.
#[cfg(target_arch = "aarch64")]
#[test]
fn a_running_arm64_machine_takes_and_gives_up_no_device() {
    let refused = plugs_while_running(false).expect_err("refused without the module's word");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert_eq!(
        refused.message(),
        "a device is not plugged into or taken from an arm64 machine while it runs yet"
    );
    let detail: machine::NoPlugThere =
        virtax_program::failure_detail(&refused, "virtax.machine.NoPlugThere")
            .expect("it says the architecture");
    assert_eq!(detail.architecture(), machine::Architecture::Arm64);
}

/// On x86-64 a running machine is told of each device: nothing is refused.
#[cfg(target_arch = "x86_64")]
#[test]
fn a_running_x86_64_machine_takes_and_gives_up_devices() {
    assert!(plugs_while_running(true).is_ok());
}

/// A device the machine did not let go of in time is refused in the spec's
/// words, naming it.
#[test]
fn a_device_not_given_up_in_time_is_refused_naming_it() {
    let refused = not_given_up("data");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert_eq!(
        refused.message(),
        "the machine did not give the device up in time: it keeps it, and it may be asked again"
    );
    let detail: proto::NotGivenUp =
        virtax_program::failure_detail(&refused, "virtax.vmm.NotGivenUp").expect("it names it");
    assert_eq!(detail.name, "data");
}

/// A device its machine let go of late, after the vmm answered its unplug
/// NotGivenUp: the vmm's record no longer has it, and the change is told on
/// the vmm's stream. A run before the machine's own changes nothing.
#[tokio::test]
async fn a_device_its_machine_let_go_of_late_leaves_the_record_and_the_change_is_told() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    let mut take = taking(&two.first, None, None);
    if let Some(machine) = take.machine.as_mut() {
        machine.blocks.push(machine::Block {
            name: "late".into(),
            volume: "late".into(),
        });
    }
    orders.take(Request::new(take)).await.expect("taken");
    let blocks = |orders: &Orders| -> Vec<String> {
        match &*lock(&orders.shared.holding) {
            Holding::Busy(held) => held
                .machine
                .blocks
                .iter()
                .map(|block| block.name.as_str().to_owned())
                .collect(),
            Holding::Spare => Vec::new(),
        }
    };
    assert_eq!(blocks(&orders), ["boot", "late"]);
    let run = match &*lock(&orders.shared.holding) {
        Holding::Busy(held) => held.run,
        Holding::Spare => unreachable!(),
    };
    let mut changes = orders.shared.changes.subscribe();
    changes.mark_unchanged();

    orders
        .shared
        .let_go_late(run + 1, crate::proto::saved::Kind::Block, "late");
    assert_eq!(
        blocks(&orders),
        ["boot", "late"],
        "another run's late eject changes nothing"
    );
    assert!(!changes.has_changed().expect("the stream lives"));

    orders
        .shared
        .let_go_late(run, crate::proto::saved::Kind::Block, "late");
    assert_eq!(blocks(&orders), ["boot"], "the record no longer has it");
    assert!(
        changes.has_changed().expect("the stream lives"),
        "the change is told"
    );
}

/// A machine that ended by itself says why in what the vmm holds, while it
/// is stopped after it: a fault in the vmm's words, a switch-off as such.
#[tokio::test]
async fn a_machine_that_ended_by_itself_says_why_while_it_is_stopped() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = orders_in(cache.path());
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    let stopped = i32::from(machine::Phase::Stopped);
    assert_eq!(why_ended(&orders).await, (stopped, None));
    let end = |ending: Ending| {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.why_ended = None;
        super::stopped_by(held, ending);
    };
    end(Ending::Crash(String::from(
        "cannot run a processor: Function not implemented (os error 38)",
    )));
    assert_eq!(
        why_ended(&orders).await,
        (
            stopped,
            Some(String::from(
                "cannot run a processor: Function not implemented (os error 38)"
            ))
        )
    );
    end(Ending::PowerOff);
    assert_eq!(
        why_ended(&orders).await,
        (
            stopped,
            Some(String::from("the machine switched itself off"))
        )
    );
}

/// The phase the vmm says its machine is in, and why its last run ended by
/// itself.
async fn why_ended(orders: &Orders) -> (i32, Option<String>) {
    match orders
        .holding(Request::new(crate::proto::HoldingRequest::default()))
        .await
        .expect("it says what it holds")
        .into_inner()
        .holding
    {
        Some(crate::proto::holding_answer::Holding::Busy(busy)) => (busy.phase, busy.why_ended),
        other => panic!("the machine is held: {other:?}"),
    }
}

/// A Holding that does not ask for the MSRs, as every one but a move's,
/// reads none: nothing of it is on a start's or a wake's path.
#[tokio::test]
async fn a_plain_holding_reads_no_msrs_and_a_move_s_reads_them() {
    let never = || -> Vec<u32> { panic!("a plain Holding read the MSRs") };
    assert!(msrs_asked(false, never).await.is_empty());
    assert_eq!(
        msrs_asked(true, || vec![0x10, 0x1db]).await,
        vec![0x10, 0x1db]
    );
}

/// The MSRs are said only with how a running machine is built: a plain
/// Holding's answer has none, and a machine built without processors yet
/// (one taken, not started) gains none.
#[test]
fn the_msrs_are_said_only_with_a_running_machine_s_build() {
    let busy = |shown: &str| proto::HoldingAnswer {
        holding: Some(proto::holding_answer::Holding::Busy(Box::new(
            proto::Busy {
                built: Some(Box::new(proto::AsBuilt {
                    shown: shown.to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            },
        ))),
    };
    let msrs = |answered: &proto::HoldingAnswer| match &answered.holding {
        Some(proto::holding_answer::Holding::Busy(busy)) => {
            busy.built.as_ref().map(|built| built.msrs.clone())
        }
        _ => None,
    };
    let mut plain = busy("leaf 0x7.0 Ebx 0x1");
    with_msrs(&mut plain, Vec::new());
    assert_eq!(msrs(&plain), Some(Vec::new()));
    let mut moving = busy("leaf 0x7.0 Ebx 0x1");
    with_msrs(&mut moving, vec![0x1db]);
    assert_eq!(msrs(&moving), Some(vec![0x1db]));
    let mut taken = busy("");
    with_msrs(&mut taken, vec![0x1db]);
    assert_eq!(msrs(&taken), Some(Vec::new()));
}

/// How a stream this vmm answers (Console, Changes) ends when the vmm stops:
/// finished when it holds no machine or one that stopped; cut, unavailable,
/// when it lets go of a machine that runs on (a move, a hibernation, the
/// worker's stop), so that its caller asks again where the machine is.
#[tokio::test(flavor = "multi_thread")]
async fn a_vmm_that_stops_ends_its_streams_finished_only_when_its_machine_stopped() {
    let two = two();
    for (held, wanted) in [
        (None, None),
        (Some(Phase::Stopped), None),
        (Some(Phase::Running), Some(Code::Unavailable)),
        (Some(Phase::Paused), Some(Code::Unavailable)),
    ] {
        let cache = tempfile::tempdir().expect("a directory");
        let orders = orders_in(cache.path());
        if let Some(phase) = held {
            orders
                .take(Request::new(taking(&two.first, None, None)))
                .await
                .expect("taken");
            let mut holding = lock(&orders.shared.holding);
            let Holding::Busy(held) = &mut *holding else {
                panic!("the machine is taken");
            };
            held.phase = phase;
        }
        let mut console = until_stopped(
            tokio_stream::pending::<Result<proto::Characters, Status>>(),
            &orders.stopping,
            &orders.shared,
        );
        let mut changes = orders
            .changes(Request::new(proto::ChangesRequest::default()))
            .await
            .expect("its changes are followed")
            .into_inner();
        changes
            .next()
            .await
            .expect("what it holds now")
            .expect("said");
        orders.stopping.cancel();
        let ended = |answer: Option<Result<(), Status>>| {
            answer.and_then(Result::err).map(|status| status.code())
        };
        let console_ended = tokio::time::timeout(Duration::from_secs(5), console.next())
            .await
            .expect("the console ends at once");
        let changes_ended = tokio::time::timeout(Duration::from_secs(5), changes.next())
            .await
            .expect("the changes end at once");
        assert_eq!(
            ended(console_ended.map(|said| said.map(|_| ()))),
            wanted,
            "console, holding {held:?}"
        );
        assert_eq!(
            ended(changes_ended.map(|said| said.map(|_| ()))),
            wanted,
            "changes, holding {held:?}"
        );
        if wanted.is_some() {
            assert!(
                console.next().await.is_none(),
                "nothing after the console was cut"
            );
        }
    }
}

#[tokio::test]
async fn a_state_taken_on_the_assets_before_its_tree_changed_is_not_carried_on_over_the_new_files()
{
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (old, _) = made(&two.first, cache.path());
    std::thread::sleep(crate::assets::look::SETTLED + std::time::Duration::from_millis(50));
    // Shown again, settled: its digest is kept under the tree's look.
    let (again, _) = made(&two.first, cache.path());
    assert_eq!(again, old);
    // An upgrade replaces a file of the tree, and the assets kept of the old
    // files are gone from the cache.
    let new = two.first.join("init/.root.new");
    fs::write(&new, vec![9u8; 5000]).expect("write");
    fs::rename(&new, two.first.join("init/root")).expect("rename");
    fs::remove_file(seen::kept(cache.path(), &old)).expect("the old assets kept");
    let status = orders_in(cache.path())
        .take(Request::new(taking(
            &two.first,
            Some(state(old.as_str())),
            None,
        )))
        .await
        .expect_err("a state is not carried on over files other than it was taken on");
    let other = refusal(&status);
    assert_eq!(other.taken, old.as_str());
    let (now, _) = made(&two.first, cache.path());
    assert_ne!(now, old);
    assert_eq!(
        other.handed.as_deref(),
        Some(now.as_str()),
        "the tree's new assets are named"
    );
}

/// A console typing into a machine that reads none of it: each try is
/// counted, and the bytes are given back untaken.
fn untaken(
    tries: Arc<std::sync::atomic::AtomicUsize>,
) -> impl Fn(Vec<u8>) -> std::future::Ready<(usize, Vec<u8>)> {
    move |bytes| {
        tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::future::ready((0, bytes))
    }
}

fn typed(bytes: &[u8]) -> Result<proto::ConsoleRequest, Status> {
    Ok(proto::ConsoleRequest {
        typed: Some(proto::Characters {
            bytes: bytes.to_vec(),
        }),
    })
}

/// What is typed into a machine that reads none of it waits for the
/// machine, ever longer between tries, and ends once the vmm stops.
#[tokio::test(start_paused = true)]
async fn typing_into_a_machine_that_reads_nothing_waits_for_it_and_ends_with_the_vmm() {
    let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (send, sent) = tokio::sync::mpsc::channel(4);
    send.send(typed(&[b'x'; 4096])).await.unwrap();
    let stopping = CancellationToken::new();
    let typing = tokio::spawn(super::typing(
        tokio_stream::wrappers::ReceiverStream::new(sent),
        stopping.clone(),
        untaken(Arc::clone(&tries)),
    ));
    tokio::time::sleep(Duration::from_secs(10)).await;
    let tried = tries.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        tried <= 60,
        "a machine that reads nothing is tried {tried} times in 10 s"
    );
    stopping.cancel();
    tokio::time::timeout(Duration::from_secs(1), typing)
        .await
        .expect("the typing ends with the vmm")
        .unwrap();
    drop(send);
}

/// What is typed into a machine that reads none of it ends once its console
/// is gone.
#[tokio::test(start_paused = true)]
async fn typing_into_a_machine_that_reads_nothing_ends_with_its_console() {
    let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (send, sent) = tokio::sync::mpsc::channel(4);
    send.send(typed(b"ls\n")).await.unwrap();
    let typing = tokio::spawn(super::typing(
        tokio_stream::wrappers::ReceiverStream::new(sent),
        CancellationToken::new(),
        untaken(Arc::clone(&tries)),
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(send);
    tokio::time::timeout(Duration::from_secs(1), typing)
        .await
        .expect("the typing ends with its console")
        .unwrap();
}

/// What is typed into a machine that reads none of it ends once its console
/// is cut, as a call reset by its client is.
#[tokio::test(start_paused = true)]
async fn typing_into_a_machine_that_reads_nothing_ends_with_its_console_cut() {
    let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (send, sent) = tokio::sync::mpsc::channel(4);
    send.send(typed(b"ls\n")).await.unwrap();
    let typing = tokio::spawn(super::typing(
        tokio_stream::wrappers::ReceiverStream::new(sent),
        CancellationToken::new(),
        untaken(Arc::clone(&tries)),
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    send.send(Err(Status::cancelled("the console's call was reset")))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), typing)
        .await
        .expect("the typing ends with its console cut")
        .unwrap();
    drop(send);
}

/// A stop given while a machine that restarted itself waits for its disks'
/// storage servers to let go of its memory says the machine gone at once,
/// before it waits for the end: the wait then ends, and the stop never
/// waits on a storage server.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_given_while_a_restart_waits_on_its_storage_servers_says_the_machine_gone_at_once() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let orders = Arc::new(orders_in(cache.path()));
    orders
        .take(Request::new(taking(&two.first, None, None)))
        .await
        .expect("taken");
    let leaving = Arc::new(crate::vm::virtio::vhost_user::Leaving::default());
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is taken");
        };
        held.phase = Phase::Running;
        held.run = 1;
        held.ending = true;
        held.leaving = Some(leaving.clone());
    }
    let stopping = orders.clone();
    let stopped = tokio::spawn(async move {
        stopping
            .stop(Request::new(crate::proto::StopRequest { grace: None }))
            .await
    });
    let began = std::time::Instant::now();
    while !leaving.is_gone() && began.elapsed() < Duration::from_millis(500) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let said_gone = leaving.is_gone();
    let waited = !stopped.is_finished();
    // The end is said either way, so that the stop never hangs the test.
    {
        let mut holding = lock(&orders.shared.holding);
        let Holding::Busy(held) = &mut *holding else {
            panic!("the machine is held");
        };
        held.ending = false;
        held.leaving = None;
        held.phase = Phase::Stopped;
    }
    orders.shared.ended.notify_all();
    let answer = tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the stop ends once the end is said")
        .expect("it ran");
    let _ = answer;
    assert!(said_gone, "the stop says the machine gone before it waits");
    assert!(waited, "and waits for the end to be said");
}

/// A vmm built ahead restores a state only over the assets it was taken on,
/// as a start from a state takes it (`taken_on`): a state that names none is
/// not restored over a machine built ahead over some, nor one that names them
/// in words no name has, and a state over the same assets is.
#[tokio::test]
async fn a_vmm_built_ahead_restores_a_state_only_over_the_assets_it_names() {
    let two = two();
    let cache = tempfile::tempdir().expect("a directory");
    let (prepared_on, _) = made(&two.first, cache.path());
    assert!(super::restored_over(prepared_on.as_str(), Some(&prepared_on)).is_ok());
    assert!(super::restored_over("", None).is_ok(), "none over none");
    let none = super::restored_over("", Some(&prepared_on))
        .expect_err("a state naming no assets is not restored over some");
    assert_eq!(refusal(&none).taken, "");
    assert_eq!(refusal(&none).handed.as_deref(), Some(prepared_on.as_str()));
    let wrong = super::restored_over("not a name", Some(&prepared_on))
        .expect_err("a state naming its assets wrongly is not restored");
    assert_eq!(wrong.code(), tonic::Code::InvalidArgument);
}

/// A start or a restore that fails for a register this host does not take
/// says so with the register named (NotTaken), under whatever context it
/// gathered on its way; any other still cannot start.
#[test]
fn a_register_this_host_does_not_take_is_said_as_such_and_any_other_failure_cannot_start() {
    let refused =
        anyhow::Error::new(crate::vm::NotTaken(String::from("MSR 0x3a"))).context("processor 0");
    let status = super::not_started(&refused);
    let not = virtax_program::failure_detail::<proto::NotTaken>(&status, "virtax.vmm.NotTaken")
        .expect("named as a register not taken");
    assert_eq!(not.register, "MSR 0x3a");
    assert!(
        status
            .message()
            .contains("this host does not take the machine's MSR 0x3a")
    );
    let other = super::not_started(&anyhow::anyhow!("no room"));
    assert!(
        virtax_program::failure_detail::<virtax_machine::proto::CannotStart>(
            &other,
            "virtax.machine.CannotStart"
        )
        .is_some()
    );
}

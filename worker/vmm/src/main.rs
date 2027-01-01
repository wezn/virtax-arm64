use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use tonic::transport::Server;
use tower::Layer;
use virtax_program::telemetry::grpc::{GrpcServerLayer, GrpcTrust, orders_trace_mode};
use virtax_vmm::orders::Orders;
use virtax_vmm::storage::Storage;
use virtax_vmm::vmm_server::VmmServer;
use virtax_vmm::{CLOSING, ENDING, SHUTTING};

#[derive(Parser)]
struct Flags {
    #[arg(long)]
    orders: PathBuf,
    /// Local mode only. An exclusive, pre-sized regular file for this machine's RAM.
    #[arg(long)]
    ram_file: Option<PathBuf>,
    /// Private Venus games only. Map a sealed boot template for this one VM.
    #[arg(long, requires = "ram_file")]
    gamecast_base: Option<PathBuf>,
    /// The same private mapping for the machine's data disk. Holds one game's files.
    #[arg(long, requires = "gamecast_base")]
    gamecast_data: Option<PathBuf>,
    /// Local VirGL display restores only. Map the checkpoint's read-only boot disk privately.
    #[arg(long, requires = "ram_file", conflicts_with_all = ["gamecast_base", "gamecast_data"])]
    virgl_checkpoint_base: Option<PathBuf>,
    #[arg(long, default_value = virtax_storage::BLOCKS)]
    storage: PathBuf,
    #[arg(long, default_value = virtax_vmm::assets::CACHE)]
    assets: PathBuf,
}

/// The local gateway supplies these paths for the machine it is restoring.
/// A regular boot, a headless worker, and a remote volume cannot select this mode.
fn display_restore(ram: Option<&Path>, directory: Option<&Path>, helper: Option<&Path>) -> bool {
    let (Some(ram), Some(dir), Some(helper)) = (ram, directory, helper) else {
        return false;
    };
    dir.is_absolute()
        && helper.is_absolute()
        && ram == dir.join("ram.raw")
        && ["ram.raw", "pending.bin", "virgl.restore", "virgl.display"]
            .iter()
            .all(|file| {
                dir.join(file).symlink_metadata().is_ok_and(|entry| {
                    entry.is_file() && (*file == "virgl.display" || entry.len() > 0)
                })
            })
}

/// For tests: how long the closing waits before it closes the telemetry (VIRTAX_VMM_TEST_CLOSE_DELAY_MS), so that
/// a test can hold the close open while the vmm ends.
fn close_delay() -> Option<Duration> {
    std::env::var("VIRTAX_VMM_TEST_CLOSE_DELAY_MS")
        .ok()?
        .parse()
        .ok()
        .map(Duration::from_millis)
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("the vmm's runtime does not start: {error}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(async {
        let telemetry = virtax_program::telemetry::init_vmm();
        let (ran, closing) = run(Flags::parse(), telemetry.clone()).await;
        let code = match ran {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!("{error:#}");
                ExitCode::FAILURE
            }
        };
        if closing == Closing::Closed {
            let shutting = tokio::task::spawn_blocking(move || telemetry.shutdown());
            if tokio::time::timeout(SHUTTING, shutting).await.is_err() {
                tracing::warn!(after = ?SHUTTING, "the vmm's telemetry did not shut down in time; it ends without it");
            }
        }
        code
    });
    runtime.shutdown_timeout(ENDING);
    code
}

/// Whether the vmm's last telemetry was closed in time once it stopped serving.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Closing {
    Closed,
    LeftOpen,
}

/// Serves until stopped, then closes: answers how serving ended, and how its last telemetry's close ended.
async fn run(
    flags: Flags,
    telemetry: virtax_program::telemetry::VmmTelemetry,
) -> (anyhow::Result<()>, Closing) {
    let stop = match virtax_program::stop_on_signals() {
        Ok(stop) => stop,
        Err(error) => return (Err(error.into()), Closing::Closed),
    };
    let mut storage = Storage::new(&flags.storage, tokio::runtime::Handle::current());
    if let Some(path) = flags.gamecast_base {
        if std::env::var_os("VIRTAX_GAMECAST").is_none_or(|v| v != "1")
            || std::env::var_os("VIRTAX_VENUS_SERVER").is_none()
        {
            return (
                Err(anyhow::anyhow!(
                    "a private boot disk needs a local Venus game"
                )),
                Closing::Closed,
            );
        }
        storage = storage.with_gamecast_images(path, flags.gamecast_data);
    } else if let Some(path) = flags.virgl_checkpoint_base {
        let directory = std::env::var_os("VIRTAX_VIRGL_DIR").map(PathBuf::from);
        let helper = std::env::var_os("VIRTAX_VIRGL_BIN").map(PathBuf::from);
        if !display_restore(
            flags.ram_file.as_deref(),
            directory.as_deref(),
            helper.as_deref(),
        ) {
            return (
                Err(anyhow::anyhow!(
                    "a private checkpoint disk needs a local VirGL display restore"
                )),
                Closing::Closed,
            );
        }
        // Reuse the same one-sector identity check and MAP_PRIVATE device as
        // Venus. No other disk or saved guest memory is shared.
        storage = storage.with_gamecast_images(path, None);
    }
    let orders = Orders::configured(
        storage,
        flags.assets,
        stop.clone(),
        Some(telemetry.sink()),
        flags.ram_file,
    );
    let layer = GrpcServerLayer::new(
        GrpcTrust::Internal,
        virtax_vmm::proto::METHODS,
        orders_trace_mode,
    )
    .without_metrics();
    let closing = {
        let (orders, stop) = (orders.clone(), stop.clone());
        tokio::spawn(async move {
            stop.cancelled().await;
            orders.finish().await;
            let delay = close_delay();
            let _ = tokio::task::spawn_blocking(move || {
                if let Some(delay) = delay {
                    std::thread::sleep(delay);
                }
                telemetry.close()
            })
            .await;
        })
    };
    let served = virtax_program::serve_unix(
        Server::builder().add_service(layer.layer(virtax_program::passed::CutIsFailure(
            VmmServer::new(orders.clone()),
        ))),
        &flags.orders,
        stop.clone(),
    )
    .await;
    // Serving may end without the stop (an error): the stop is given, so that the closing runs. The closing is
    // waited for, never cut off: its flush is answered by the runtime's own tasks, which a runtime that ends while
    // it waits never runs again.
    stop.cancel();
    let closed = match tokio::time::timeout(CLOSING, closing).await {
        Ok(_) => Closing::Closed,
        Err(_) => {
            tracing::warn!(after = ?CLOSING, "the vmm's last telemetry was not closed in time; it ends without it");
            Closing::LeftOpen
        }
    };
    orders.finish().await;
    (served.map_err(Into::into), closed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_private_checkpoint_disk_requires_local_ram_and_excludes_the_venus_flags() {
        let base = [
            "virtax-vmm",
            "--orders",
            "vmm.sock",
            "--virgl-checkpoint-base",
            "/clean/boot.ext4",
        ];
        assert!(Flags::try_parse_from(base).is_err());
        let local = base.into_iter().chain(["--ram-file", "/local/ram.raw"]);
        assert!(Flags::try_parse_from(local.clone()).is_ok());
        for flag in ["--gamecast-base", "--gamecast-data"] {
            assert!(Flags::try_parse_from(local.clone().chain([flag, "/other"])).is_err());
        }
    }

    #[test]
    fn only_a_display_restore_with_its_own_ram_can_use_a_checkpoint_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let ram = dir.join("ram.raw");
        let helper = Path::new("/private/virtax-virgl");
        let ready = || display_restore(Some(&ram), Some(dir), Some(helper));
        assert!(!ready());
        std::fs::write(dir.join("virgl.display"), []).unwrap();
        assert!(!ready());
        std::fs::write(dir.join("pending.bin"), [1]).unwrap();
        assert!(!ready());
        std::fs::write(&ram, [2]).unwrap();
        std::fs::write(dir.join("virgl.restore"), [3]).unwrap();
        assert!(ready());
        assert!(!display_restore(
            Some(&ram),
            Some(dir),
            Some(Path::new("relative"))
        ));
        assert!(!display_restore(Some(&ram), Some(dir), None));
        assert!(!display_restore(None, Some(dir), Some(helper)));
        assert!(!display_restore(Some(&ram), None, Some(helper)));
        assert!(!display_restore(
            Some(Path::new("/other/ram.raw")),
            Some(dir),
            Some(helper)
        ));
        std::fs::remove_file(dir.join("virgl.display")).unwrap();
        assert!(!ready());
        std::os::unix::fs::symlink(&ram, dir.join("virgl.display")).unwrap();
        assert!(!ready());
    }
}

//! These administrative channels are never forwarded to guests. Each kind of
//! GPU state has a distinct point format, so that a worker which does not know
//! about it cannot resume the machine without it.
use super::catalog::{MIB, Network};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::{Instant, sleep, timeout},
};

/// A point with CUDA state.
pub(super) const FORMAT: u32 = 2;
/// A point with CUDA state and a VirGL PCI device.
pub(super) const VIRGL_FORMAT: u32 = 3;
/// A point with a connected monitor. An older worker must refuse it.
pub(super) const DISPLAY_FORMAT: u32 = 4;

pub(super) fn has_graphics(format: u32) -> bool {
    matches!(format, VIRGL_FORMAT | DISPLAY_FORMAT)
}

/// The CUDA limit of each machine unless its network has another one. Networks
/// and points from before the setting existed ran with this limit.
const DEFAULT_LIMIT_MIB: u64 = 8192;
/// The network keeper reserves page handles for 16 machines of this size.
const MAX_LIMIT_MIB: u64 = 8192;
/// CUDA memory is mapped in pages of this size.
const PAGE_MIB: u64 = 2;

pub(super) fn saved_limit(mib: Option<u64>) -> u64 {
    mib.unwrap_or(DEFAULT_LIMIT_MIB)
}

/// Check a requested or saved limit. It has a value exactly on vGPU networks.
pub(super) fn limit(vgpu: bool, mib: Option<u64>) -> Result<Option<u64>> {
    ensure!(vgpu || mib.is_none(), "a CUDA memory limit requires vGPU");
    if !vgpu {
        return Ok(None);
    }
    let mib = saved_limit(mib);
    ensure!(
        (PAGE_MIB..=MAX_LIMIT_MIB).contains(&mib) && mib.is_multiple_of(PAGE_MIB),
        "the CUDA memory limit must be {PAGE_MIB}–{MAX_LIMIT_MIB} MiB in steps of {PAGE_MIB} MiB"
    );
    Ok(Some(mib))
}

/// A backend with state outside the VMM. Its files share one stem. The backend
/// writes STEM.save beside a paused machine, a point keeps it as STEM.bin, and
/// a clone holds STEM.restore and STEM.required until its first start.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Part {
    Cuda,
    Virgl,
}
const PARTS: [Part; 2] = [Part::Cuda, Part::Virgl];

impl Part {
    fn file(self, dir: &Path, suffix: &str) -> PathBuf {
        let stem = match self {
            Self::Cuda => "gpu",
            Self::Virgl => "virgl",
        };
        dir.join(format!("{stem}.{suffix}"))
    }
    fn label(self) -> &'static str {
        match self {
            Self::Cuda => "vGPU",
            Self::Virgl => "VirGL",
        }
    }
}

pub(super) fn format(net: &Network) -> u32 {
    if net.display {
        return DISPLAY_FORMAT;
    }
    match (net.vgpu, net.virgl) {
        (_, true) => VIRGL_FORMAT,
        (true, false) => FORMAT,
        (false, false) => 1,
    }
}

fn parts(format: u32) -> Result<&'static [Part]> {
    Ok(match format {
        1 => &[],
        FORMAT => &PARTS[..1],
        VIRGL_FORMAT | DISPLAY_FORMAT => &PARTS,
        _ => bail!("this worker does not support snapshot format {format}"),
    })
}

fn has_state(path: &Path) -> bool {
    path.metadata().is_ok_and(|m| m.is_file() && m.len() > 0)
}

/// The saved VMM state names its PCI devices. It fits only a machine with the
/// same ones, so a VirGL point and a VirGL network always go together. Its
/// CUDA backend refuses a checkpoint saved with a larger limit than its own.
pub(super) fn validate_point(
    point: &Path,
    format: u32,
    saved_mib: Option<u64>,
    net: &Network,
) -> Result<()> {
    let parts = parts(format)?;
    ensure!(
        parts.is_empty() || net.vgpu,
        "a GPU point requires a vGPU-enabled network"
    );
    ensure!(
        net.display == (format == DISPLAY_FORMAT),
        "the network and snapshot must have the same virtual monitor setting"
    );
    if has_graphics(format) {
        ensure!(
            net.virgl,
            "this point has a VirGL device, choose a network with both vGPU and VirGL"
        );
    } else {
        ensure!(
            !net.virgl,
            "this point has no VirGL device, choose a network without VirGL"
        );
    }
    if !parts.is_empty() {
        let saved = limit(true, saved_mib)?.unwrap_or_default();
        let allowed = limit(net.vgpu, net.vgpu_memory_mib)?.unwrap_or_default();
        ensure!(
            saved <= allowed,
            "this point needs a vGPU network with a CUDA limit of at least {saved} MiB, {} has {allowed} MiB",
            net.name
        );
    }
    for part in parts {
        ensure!(
            has_state(&part.file(point, "bin")),
            "GPU point is incomplete, its {} state is missing",
            part.label()
        );
    }
    Ok(())
}

/// Backends restore only when both the pending VMM state and their marker
/// exist. Never cold-boot a partial restore or discard its RAM.
pub(super) fn validate_restore(machine: &Path, net: &Network) -> Result<()> {
    let pending = machine.join("pending.bin").try_exists()?;
    for (part, enabled) in [(Part::Cuda, net.vgpu), (Part::Virgl, net.virgl)] {
        let marker = part.file(machine, "required");
        let checkpoint = part.file(machine, "restore");
        // A CPU-only point can start on a vGPU network, which adds no device
        // to the VMM. State pending on a VirGL network always needs both.
        if (net.virgl && pending) || marker.try_exists()? || checkpoint.try_exists()? {
            ensure!(
                enabled
                    && marker.is_file()
                    && has_state(&checkpoint)
                    && machine.join("pending.bin").is_file(),
                "missing required {label} state or {label}-enabled network",
                label = part.label()
            );
        }
    }
    Ok(())
}

/// Bind the pending VM to its mandatory checkpoints, even if somebody deletes
/// a file between clone and the first start.
pub(super) fn stage_restore(point: &Path, machine: &Path, format: u32) -> Result<()> {
    for part in parts(format)? {
        super::catalog::copy(&part.file(point, "bin"), &part.file(machine, "restore"))?;
        File::create(part.file(machine, "required"))?.sync_all()?;
    }
    Ok(())
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(e).with_context(|| format!("cannot remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// The machine has taken over its restored state.
pub(super) fn finish_restore(machine: &Path) -> Result<()> {
    for part in PARTS {
        remove(&part.file(machine, "restore"))?;
        remove(&part.file(machine, "required"))?;
    }
    Ok(())
}

/// Drop what an unfinished capture left beside the machine.
pub(super) fn discard(machine: &Path) -> Result<()> {
    PARTS
        .iter()
        .try_for_each(|part| remove(&part.file(machine, "save")))
}

/// Move every checkpoint of one capture into a point which is being built.
pub(super) fn collect(machine: &Path, point: &Path, format: u32) -> Result<()> {
    for part in parts(format)? {
        let saved = part.file(machine, "save");
        ensure!(
            has_state(&saved),
            "{} checkpoint was not written",
            part.label()
        );
        let kept = part.file(point, "bin");
        fs::rename(saved, &kept)?;
        File::open(kept)?.sync_all()?;
    }
    Ok(())
}

async fn request(machine: &Path, part: Part, command: &[u8], wait: Duration) -> Result<Value> {
    let label = part.label();
    timeout(wait, async {
        let mut socket = UnixStream::connect(part.file(machine, "ctrl"))
            .await
            .with_context(|| format!("cannot reach this VM's {label} backend"))?;
        socket.write_all(command).await?;
        let mut answer = Vec::new();
        socket.take(16384).read_to_end(&mut answer).await?;
        let status: Value = serde_json::from_slice(&answer)
            .with_context(|| format!("invalid answer from the {label} backend"))?;
        ensure!(
            status["ok"] == true,
            "{label} backend error: {}",
            status["error"]
        );
        Ok(status)
    })
    .await
    .with_context(|| format!("{label} control request timed out"))?
}

/// The machine must be paused. Every backend has to save, or none counts.
/// Returns the CUDA limit in the checkpoint. A restored machine keeps its
/// point's limit, which can be smaller than the limit of its network.
pub(super) async fn capture(machine: &Path, format: u32) -> Result<Option<u64>> {
    let parts = parts(format)?;
    // A file of an earlier attempt must never pass for this one.
    discard(machine)?;
    for part in parts {
        request(machine, *part, b"S", Duration::from_secs(90)).await?;
        ensure!(
            has_state(&part.file(machine, "save")),
            "{} checkpoint was not written",
            part.label()
        );
    }
    if parts.is_empty() {
        return Ok(None);
    }
    let status = request(machine, Part::Cuda, b"I", Duration::from_secs(5)).await?;
    let bytes = status["limit_bytes"]
        .as_u64()
        .filter(|n| n.is_multiple_of(MIB))
        .context("the vGPU backend did not report its memory limit")?;
    limit(true, Some(bytes / MIB))
}

pub(super) async fn graphics(machine: &Path) -> Result<Value> {
    request(machine, Part::Virgl, b"I", Duration::from_millis(350)).await
}

pub(super) async fn stats(machine: &Path) -> Result<Value> {
    request(machine, Part::Cuda, b"I", Duration::from_millis(350)).await
}

/// The VMM starts the VirGL helper together with the PCI device. Without an
/// answer the guest would run without the graphics device it was promised.
pub(super) async fn virgl_ready(machine: &Path, display: bool) -> Result<()> {
    let started = Instant::now();
    let deadline = started + Duration::from_secs(5);
    loop {
        match request(machine, Part::Virgl, b"I", Duration::from_secs(2)).await {
            Ok(info) => {
                ensure!(
                    info["display"]["enabled"].as_bool().unwrap_or(false) == display,
                    "the renderer did not apply the requested virtual monitor setting"
                );
                return Ok(());
            }
            Err(e) if Instant::now() >= deadline => {
                return Err(e.context("the VirGL device did not start"));
            }
            // The guest is held until the monitor answers. Poll more often
            // during normal startup, backing off on a slow driver load.
            Err(_) if display && started.elapsed() < Duration::from_millis(500) => {
                sleep(Duration::from_millis(5)).await;
            }
            Err(_) => sleep(Duration::from_millis(50)).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    fn network(vgpu: bool, virgl: bool) -> Network {
        Network {
            name: "lab".into(),
            serial: String::new(),
            index: 0,
            gpu: false,
            vgpu,
            virgl,
            display: false,
            vgpu_memory_mib: None,
            internet: false,
            created: 0,
        }
    }

    #[test]
    fn a_gpu_restore_needs_both_checkpoints_and_the_marker() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let machine = temp.path();
        let (plain, vgpu) = (network(false, false), network(true, false));
        validate_restore(machine, &plain)?;
        fs::write(machine.join("pending.bin"), b"cpu")?;
        validate_restore(machine, &vgpu)?; // A CPU-only point on a new GPU network.
        fs::write(machine.join("gpu.required"), [])?;
        assert!(validate_restore(machine, &vgpu).is_err());
        fs::write(machine.join("gpu.restore"), b"gpu")?;
        validate_restore(machine, &vgpu)?;
        assert!(validate_restore(machine, &plain).is_err());
        fs::remove_file(machine.join("pending.bin"))?;
        assert!(validate_restore(machine, &vgpu).is_err());
        fs::remove_file(machine.join("gpu.required"))?;
        assert!(validate_restore(machine, &vgpu).is_err());
        Ok(())
    }

    #[test]
    fn a_virgl_restore_needs_every_file_and_the_same_devices() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let machine = temp.path();
        let both = network(true, true);
        validate_restore(machine, &both)?; // A fresh boot.
        let files = [
            "pending.bin",
            "gpu.required",
            "gpu.restore",
            "virgl.required",
            "virgl.restore",
        ];
        for f in files {
            fs::write(machine.join(f), b"state")?;
        }
        validate_restore(machine, &both)?;
        assert!(validate_restore(machine, &network(true, false)).is_err());
        assert!(validate_restore(machine, &network(false, false)).is_err());
        for f in files {
            fs::remove_file(machine.join(f))?;
            assert!(validate_restore(machine, &both).is_err(), "without {f}");
            fs::write(machine.join(f), b"state")?;
        }
        // Losing the marker and the checkpoint together is still noticed.
        for part in PARTS {
            for suffix in ["required", "restore"] {
                fs::remove_file(part.file(machine, suffix))?;
            }
            assert!(validate_restore(machine, &both).is_err());
            for suffix in ["required", "restore"] {
                fs::write(part.file(machine, suffix), b"state")?;
            }
        }
        fs::write(machine.join("virgl.restore"), [])?;
        assert!(validate_restore(machine, &both).is_err());
        finish_restore(machine)?;
        fs::remove_file(machine.join("pending.bin"))?;
        validate_restore(machine, &both)?;
        assert_eq!(fs::read_dir(machine)?.count(), 0);
        Ok(())
    }

    #[test]
    fn a_point_restores_only_onto_the_devices_it_was_taken_with() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let point = temp.path();
        let nets = [
            network(false, false),
            network(true, false),
            network(true, true),
        ];
        assert_eq!(nets.each_ref().map(format), [1, FORMAT, VIRGL_FORMAT]);
        let fits = |format| {
            nets.each_ref()
                .map(|net| validate_point(point, format, None, net).is_ok())
        };
        assert_eq!(fits(1), [true, true, false]);
        assert_eq!(fits(FORMAT), [false; 3]);
        fs::write(point.join("gpu.bin"), b"gpu")?;
        assert_eq!(fits(FORMAT), [false, true, false]);
        assert_eq!(fits(VIRGL_FORMAT), [false; 3]);
        fs::write(point.join("virgl.bin"), [])?;
        assert_eq!(fits(VIRGL_FORMAT), [false; 3]);
        fs::write(point.join("virgl.bin"), b"virgl")?;
        assert_eq!(fits(VIRGL_FORMAT), [false, false, true]);
        let mut screen = network(true, true);
        screen.display = true;
        assert_eq!(format(&screen), DISPLAY_FORMAT);
        assert_eq!(fits(DISPLAY_FORMAT), [false; 3]);
        assert!(validate_point(point, VIRGL_FORMAT, None, &screen).is_err());
        validate_point(point, DISPLAY_FORMAT, None, &screen)?;
        fs::remove_file(point.join("gpu.bin"))?;
        assert_eq!(fits(VIRGL_FORMAT), [false; 3]);
        assert_eq!(fits(99), [false; 3]);
        Ok(())
    }

    #[test]
    fn a_point_never_restores_below_its_saved_limit() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let point = temp.path();
        for f in ["gpu.bin", "virgl.bin"] {
            fs::write(point.join(f), b"state")?;
        }
        for (format, virgl) in [(FORMAT, false), (VIRGL_FORMAT, true)] {
            for (saved, allowed, fits) in [
                (None, None, true),
                (None, Some(8192), true),
                (None, Some(8190), false),
                (Some(8192), None, true),
                (Some(4096), Some(4096), true),
                (Some(4096), Some(4094), false),
                (Some(2), Some(4096), true),
                (Some(3), None, false),
                (Some(2), Some(3), false),
            ] {
                let mut net = network(true, virgl);
                net.vgpu_memory_mib = allowed;
                assert_eq!(
                    validate_point(point, format, saved, &net).is_ok(),
                    fits,
                    "{saved:?} on {allowed:?}"
                );
            }
        }
        // Without CUDA state any limit will do.
        let mut net = network(true, false);
        net.vgpu_memory_mib = Some(2);
        validate_point(point, 1, None, &net)
    }

    /// Answers one save request per entry and reports a limit in between. A backend may claim success and write
    /// nothing, so what it writes is separate from what it says.
    fn backend(machine: &Path, part: Part, turns: Vec<(&'static str, Option<&'static [u8]>)>) {
        let listener = UnixListener::bind(part.file(machine, "ctrl")).unwrap();
        let save = part.file(machine, "save");
        tokio::spawn(async move {
            for (answer, contents) in turns {
                let mut stream = loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    match stream.read_u8().await.unwrap() {
                        b'I' => stream.write_all(STATS.as_bytes()).await.unwrap(),
                        command => {
                            assert_eq!(command, b'S');
                            break stream;
                        }
                    }
                };
                if let Some(contents) = contents {
                    fs::write(&save, contents).unwrap();
                }
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
            while let Ok((mut stream, _)) = listener.accept().await {
                assert_eq!(stream.read_u8().await.unwrap(), b'I');
                stream.write_all(STATS.as_bytes()).await.unwrap();
            }
        });
    }

    const STATS: &str = r#"{"ok":true,"limit_bytes":2147483648}"#;

    #[tokio::test]
    async fn a_capture_records_the_limit_of_the_running_backend() -> Result<()> {
        const OK: &str = r#"{"ok":true}"#;
        let temp = tempfile::tempdir()?;
        assert_eq!(capture(temp.path(), 1).await?, None);
        backend(temp.path(), Part::Cuda, vec![(OK, Some(b"cuda")); 2]);
        assert_eq!(capture(temp.path(), FORMAT).await?, Some(2048));
        // Without a known limit the point could not be checked on restore.
        fs::remove_file(temp.path().join("gpu.ctrl"))?;
        let listener = UnixListener::bind(temp.path().join("gpu.ctrl"))?;
        let save = temp.path().join("gpu.save");
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                stream.read_u8().await.unwrap();
                fs::write(&save, b"cuda").unwrap();
                stream.write_all(OK.as_bytes()).await.unwrap();
            }
        });
        let error = capture(temp.path(), FORMAT).await.unwrap_err();
        assert!(error.to_string().contains("memory limit"), "{error:#}");
        Ok(())
    }

    #[tokio::test]
    async fn a_capture_counts_only_when_every_backend_has_saved() -> Result<()> {
        const OK: &str = r#"{"ok":true}"#;
        let temp = tempfile::tempdir()?;
        let (machine, point) = (temp.path().join("vm"), temp.path().join("point"));
        fs::create_dir(&machine)?;
        fs::create_dir(&point)?;
        backend(&machine, Part::Cuda, vec![(OK, Some(b"cuda")); 5]);
        // The VirGL helper is not running.
        let error = capture(&machine, VIRGL_FORMAT).await.unwrap_err();
        assert!(format!("{error:#}").contains("VirGL backend"), "{error:#}");
        // An earlier attempt left a checkpoint, and this one writes none.
        fs::write(machine.join("virgl.save"), b"stale")?;
        backend(
            &machine,
            Part::Virgl,
            vec![
                (OK, None),
                (r#"{"ok":false,"error":"lost context"}"#, Some(b"bad")),
                ("", Some(b"cut")),
                (OK, Some(b"virgl")),
            ],
        );
        assert!(capture(&machine, VIRGL_FORMAT).await.is_err());
        assert!(!machine.join("virgl.save").exists());
        assert!(collect(&machine, &point, VIRGL_FORMAT).is_err());
        let error = capture(&machine, VIRGL_FORMAT).await.unwrap_err();
        assert!(format!("{error:#}").contains("lost context"), "{error:#}");
        assert!(capture(&machine, VIRGL_FORMAT).await.is_err());
        discard(&machine)?;
        assert!(!machine.join("gpu.save").exists() && !machine.join("virgl.save").exists());
        capture(&machine, VIRGL_FORMAT).await?;
        fs::remove_file(point.join("gpu.bin"))?;
        collect(&machine, &point, VIRGL_FORMAT)?;
        assert_eq!(fs::read(point.join("gpu.bin"))?, b"cuda");
        assert_eq!(fs::read(point.join("virgl.bin"))?, b"virgl");
        validate_point(&point, VIRGL_FORMAT, None, &network(true, true))?;
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_virgl_helper_is_an_error() {
        let temp = tempfile::tempdir().unwrap();
        tokio::time::pause();
        let error = virgl_ready(temp.path(), false).await.unwrap_err();
        assert!(format!("{error:#}").contains("VirGL device did not start"));
    }
}

//! These administrative channels are never forwarded to guests. Each kind of
//! GPU state has a distinct point format, so that a worker which does not know
//! about it cannot resume the machine without it.
use super::catalog::Network;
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
        VIRGL_FORMAT => &PARTS,
        _ => bail!("this worker does not support snapshot format {format}"),
    })
}

fn has_state(path: &Path) -> bool {
    path.metadata().is_ok_and(|m| m.is_file() && m.len() > 0)
}

/// The saved VMM state names its PCI devices. It fits only a machine with the
/// same ones, so a VirGL point and a VirGL network always go together.
pub(super) fn validate_point(point: &Path, format: u32, net: &Network) -> Result<()> {
    let parts = parts(format)?;
    ensure!(
        parts.is_empty() || net.vgpu,
        "a GPU point requires a vGPU-enabled network"
    );
    if format == VIRGL_FORMAT {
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
pub(super) async fn capture(machine: &Path, format: u32) -> Result<()> {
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
    Ok(())
}

pub(super) async fn stats(machine: &Path) -> Result<Value> {
    request(machine, Part::Cuda, b"I", Duration::from_millis(350)).await
}

/// The VMM starts the VirGL helper together with the PCI device. Without an
/// answer the guest would run without the graphics device it was promised.
pub(super) async fn virgl_ready(machine: &Path) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match request(machine, Part::Virgl, b"I", Duration::from_secs(2)).await {
            Ok(_) => return Ok(()),
            Err(e) if Instant::now() >= deadline => {
                return Err(e.context("the VirGL device did not start"));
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
                .map(|net| validate_point(point, format, net).is_ok())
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
        fs::remove_file(point.join("gpu.bin"))?;
        assert_eq!(fits(VIRGL_FORMAT), [false; 3]);
        assert_eq!(fits(4), [false; 3]);
        Ok(())
    }

    /// Answers one request per entry. A backend may claim success and write
    /// nothing, so what it writes is separate from what it says.
    fn backend(machine: &Path, part: Part, turns: Vec<(&'static str, Option<&'static [u8]>)>) {
        let listener = UnixListener::bind(part.file(machine, "ctrl")).unwrap();
        let save = part.file(machine, "save");
        tokio::spawn(async move {
            for (answer, contents) in turns {
                let (mut stream, _) = listener.accept().await.unwrap();
                assert_eq!(stream.read_u8().await.unwrap(), b'S');
                if let Some(contents) = contents {
                    fs::write(&save, contents).unwrap();
                }
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
        });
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
        validate_point(&point, VIRGL_FORMAT, &network(true, true))?;
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_virgl_helper_is_an_error() {
        let temp = tempfile::tempdir().unwrap();
        tokio::time::pause();
        let error = virgl_ready(temp.path()).await.unwrap_err();
        assert!(format!("{error:#}").contains("VirGL device did not start"));
    }
}

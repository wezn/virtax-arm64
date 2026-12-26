//! This administrative channel is never forwarded to guests. A point with a
//! GPU has a distinct format so older workers cannot resume it without VRAM.
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::timeout,
};

pub(super) const FORMAT: u32 = 2;

/// The keeper restores VRAM only when both the pending VMM state and the
/// GPU marker exist. Never cold-boot a partial restore or discard its RAM.
pub(super) fn validate_restore(machine: &Path, vgpu: bool) -> Result<()> {
    let marker = machine.join("gpu.required");
    let checkpoint = machine.join("gpu.restore");
    if marker.try_exists()? || checkpoint.try_exists()? {
        ensure!(
            vgpu && marker.is_file()
                && checkpoint.is_file()
                && machine.join("pending.bin").is_file(),
            "missing required vGPU state or vGPU-enabled network"
        );
    }
    Ok(())
}

async fn request(machine: &Path, command: &[u8], wait: Duration) -> Result<Value> {
    timeout(wait, async {
        let mut socket = UnixStream::connect(machine.join("gpu.ctrl"))
            .await
            .context("cannot reach this VM's GPU backend")?;
        socket.write_all(command).await?;
        let mut answer = Vec::new();
        socket.take(16384).read_to_end(&mut answer).await?;
        let status: Value = serde_json::from_slice(&answer)?;
        ensure!(
            status["ok"] == true,
            "GPU backend error: {}",
            status["error"]
        );
        Ok(status)
    })
    .await
    .context("GPU control request timed out")?
}

pub(super) async fn capture(machine: &Path) -> Result<()> {
    let _ = request(machine, b"S", Duration::from_secs(90)).await?;
    ensure!(
        machine.join("gpu.save").is_file(),
        "GPU checkpoint was not written"
    );
    Ok(())
}

pub(super) async fn stats(machine: &Path) -> Result<Value> {
    request(machine, b"I", Duration::from_millis(350)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn a_gpu_restore_needs_both_checkpoints_and_the_marker() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let machine = temp.path();
        validate_restore(machine, false)?;
        fs::write(machine.join("pending.bin"), b"cpu")?;
        validate_restore(machine, true)?; // A CPU-only point on a new GPU network.
        fs::write(machine.join("gpu.required"), [])?;
        assert!(validate_restore(machine, true).is_err());
        fs::write(machine.join("gpu.restore"), b"gpu")?;
        validate_restore(machine, true)?;
        assert!(validate_restore(machine, false).is_err());
        fs::remove_file(machine.join("pending.bin"))?;
        assert!(validate_restore(machine, true).is_err());
        fs::remove_file(machine.join("gpu.required"))?;
        assert!(validate_restore(machine, true).is_err());
        Ok(())
    }
}

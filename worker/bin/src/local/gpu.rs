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

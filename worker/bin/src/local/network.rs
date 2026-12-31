use super::catalog::{Catalog, Network};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{fs::File, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::Command,
    time::{Instant, sleep, timeout},
};

const SETUP: &str = include_str!("../../../local/network.sh");

impl Catalog {
    pub async fn gateway(&self, net: &Network, request: Value) -> Result<Value> {
        let socket = self.dir("networks", &net.name)?.join("control.sock");
        // A cold GPU restore may include driver initialization and JIT work.
        let wait = if net.vgpu && request.get("launch").is_some() {
            90
        } else {
            5
        };
        timeout(Duration::from_secs(wait), async {
            let mut stream = UnixStream::connect(&socket).await?;
            stream.write_all(&serde_json::to_vec(&request)?).await?;
            stream.write_all(b"\n").await?;
            let mut bytes = Vec::new();
            stream.take(65536).read_to_end(&mut bytes).await?;
            let answer: Value = serde_json::from_slice(&bytes)?;
            if let Some(reason) = answer.get("error") {
                bail!("network keeper: {reason}")
            }
            Ok(answer)
        })
        .await
        .context("network keeper timed out")?
    }

    pub fn has_egress(&self) -> bool {
        self.home.join("slirp/slirp4netns").is_file()
            && self.home.join("slirp/libslirp.so.0").is_file()
            && std::path::Path::new("/usr/sbin/nft").is_file()
    }

    pub fn has_vgpu(&self) -> bool {
        self.home.join("bin/virtax-gpud").is_file() && self.home.join("bin/keeper.py").is_file()
    }

    /// The host helper and its library, and a guest image with the DRM driver.
    pub fn has_virgl(&self) -> bool {
        self.has_vgpu()
            && [
                "bin/virtax-virgl",
                "bin/libvirglrenderer.so.1",
                "guest/virgl",
            ]
            .iter()
            .all(|f| self.home.join(f).is_file())
    }

    pub async fn ensure_net(&self, net: &Network) -> Result<()> {
        // Also when its keeper is already up: the machine needs all of them.
        ensure!(
            !net.display || net.virgl,
            "the virtual monitor requires VirGL"
        );
        ensure!(!net.virgl || net.vgpu, "a VirGL network requires vGPU");
        super::gpu::limit(net.vgpu, net.vgpu_memory_mib)?;
        ensure!(
            !net.virgl || self.has_virgl(),
            "VirGL support is not installed, run worker/local/install --gpu --virgl"
        );
        if self.gateway(net, json!({})).await.is_ok() {
            return Ok(());
        }
        ensure!(net.index < 255, "invalid network number");
        ensure!(
            !net.vgpu || self.has_vgpu(),
            "the vGPU backend is not installed"
        );
        if net.gpu {
            ensure!(
                self.home.join("bin/libvirtax-gpu.so").is_file(),
                "the CUDA bridge is not installed"
            );
        }
        let path = self.dir("networks", &net.name)?;
        let log = File::create(path.join("gateway.log"))?;
        // Only namespace setup runs as root. The fixed setup script drops
        // privilege before it opens the operator's files or starts a VMM.
        let mut uplink = if net.internet {
            ensure!(self.has_egress(), "outbound networking is not installed");
            let slirp = self.home.join("slirp");
            let process = Command::new(slirp.join("slirp4netns"))
                .args([
                    "--target-type=bess",
                    "--disable-host-loopback",
                    "--enable-seccomp",
                    "--exit-fd=0",
                ])
                .arg(path.join("uplink.sock"))
                .env_clear()
                .env("LD_LIBRARY_PATH", &slirp)
                .stdin(Stdio::piped())
                .stdout(log.try_clone()?)
                .stderr(log.try_clone()?)
                .kill_on_drop(true)
                .spawn()?;
            Some(process)
        } else {
            None
        };
        let mut child = Command::new("/usr/bin/sudo")
            .args([
                "-n",
                "/usr/bin/unshare",
                "--net",
                "/bin/bash",
                "-ec",
                SETUP,
                "virtax-net",
            ])
            .arg(nix::unistd::getuid().to_string())
            .arg(net.index.to_string())
            .arg(&self.home)
            .arg(&net.name)
            .arg(if net.internet { "internet" } else { "private" })
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()?;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(5) {
            if self.gateway(net, json!({})).await.is_ok() {
                tokio::spawn(async move {
                    let _ = child.wait().await;
                    if let Some(mut uplink) = uplink.take() {
                        let _ = uplink.kill().await;
                    }
                });
                return Ok(());
            }
            if let Some(status) = child.try_wait()? {
                bail!(
                    "could not create private network ({status}), see {}",
                    path.join("gateway.log").display()
                );
            }
            // A one-off game creates a fresh network on each launch.
            // Check early while its local gateway normally comes up.
            let early = net.display && started.elapsed() < Duration::from_millis(500);
            sleep(Duration::from_millis(if early { 5 } else { 50 })).await;
        }
        let _ = child.kill().await;
        bail!("timed out creating private network")
    }
}

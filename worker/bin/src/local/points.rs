use super::{
    catalog::{Catalog, Disk, Point, copy, now, publish, stage, write},
    gpu,
    run::phase,
};
use crate::vmm;
use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, File},
    path::Path,
    time::Duration,
};
use tokio::time::timeout;

fn kernel() -> Result<String> {
    Ok(fs::read_to_string("/proc/sys/kernel/osrelease")?
        .trim()
        .to_owned())
}

impl Catalog {
    // The VMM must be paused while taking the state and copying its memory.
    // Saving the ITS writes its pending table into RAM, so save first.
    pub async fn capture(&self, id: &str, point: &str) -> Result<()> {
        let machine = self.machine(id)?;
        let dest = self.dir("points", point)?;
        ensure!(!dest.exists(), "point {point} already exists");
        let socket = self.socket(id)?;
        let before = phase(&socket).await?;
        ensure!(
            matches!(before, "paused" | "running"),
            "capture needs a running or paused machine"
        );
        if before == "running" {
            self.pause(id).await?;
        }
        let result = async {
            let saved = timeout(
                Duration::from_secs(30),
                vmm::orders(&socket).save(virtax_vmm::SaveRequest {}),
            )
            .await??
            .into_inner();
            // Paused vCPUs cannot submit further work. The backend serializes
            // capture with execution and checkpoints the last RPC reply. A
            // request in transit at this boundary can therefore be retried.
            let network = self.network(&machine.network)?;
            let source = self.dir("machines", id)?;
            if network.vgpu {
                gpu::capture(&source).await?;
            }
            let meta = Point {
                name: point.to_owned(),
                network_serial: network.serial,
                disk: self.disk(&machine.disk)?,
                data: machine
                    .data
                    .as_deref()
                    .map(|id| self.disk(id))
                    .transpose()?,
                machine,
                created: now(),
                kernel: kernel()?,
                format: if network.vgpu { gpu::FORMAT } else { 1 },
                serial: getrandom::u64().map_err(|e| anyhow::anyhow!("{e}"))?,
            };
            let store = self.clone();
            tokio::task::spawn_blocking(move || {
                let t = stage(&store.home.join("points"))?;
                if meta.format == gpu::FORMAT {
                    fs::rename(source.join("gpu.save"), t.path().join("gpu.bin"))?;
                }
                let state = t.path().join("state.bin");
                fs::write(&state, saved.bytes)?;
                File::open(state)?.sync_all()?;
                copy(
                    &store.dir("machines", &meta.machine.name)?.join("ram.raw"),
                    &t.path().join("ram.raw"),
                )?;
                copy(&store.volume(&meta.disk.name)?, &t.path().join("boot.ext4"))?;
                if let Some(data) = &meta.data {
                    copy(&store.volume(&data.name)?, &t.path().join("data.ext4"))?;
                }
                write(t.path(), &meta)?;
                publish(t, &dest)
            })
            .await?
        }
        .await;
        if before == "running" {
            self.resume(id)
                .await
                .context("source machine could not resume after capture")?;
        }
        result
    }

    pub(super) fn disk_from(
        &self,
        source: &Path,
        meta: &Disk,
        id: &str,
    ) -> Result<tempfile::TempDir> {
        ensure!(!self.dir("disks", id)?.exists(), "disk {id} already exists");
        let t = stage(&self.home.join("disks"))?;
        let disk = Disk {
            name: id.to_owned(),
            created: now(),
            ..meta.clone()
        };
        copy(source, &t.path().join("volume.ext4"))?;
        write(t.path(), &disk)?;
        Ok(t)
    }
    pub fn clone_point(
        &self,
        point: &str,
        id: &str,
        network: Option<String>,
        network_serial: Option<String>,
        boot_copy: Option<String>,
    ) -> Result<()> {
        let dest = self.dir("machines", id)?;
        ensure!(!dest.exists(), "machine {id} already exists");
        let parent = self.dir("points", point)?;
        let meta = self.point(point)?;
        ensure!(
            matches!(meta.format, 1 | gpu::FORMAT) && meta.kernel == kernel()?,
            "this point requires the original ARM64 host kernel {}",
            meta.kernel
        );
        let mut m = meta.machine;
        m.name = id.to_owned();
        m.origin = Some(point.to_owned());
        m.created = now();
        (m.network, m.host) = match network {
            Some(ref chosen) => self.attachment(Some(chosen), network_serial.as_deref())?,
            None => self.attachment(Some(&m.network), Some(&meta.network_serial))?,
        };
        if meta.format == gpu::FORMAT {
            ensure!(
                self.network(&m.network)?.vgpu,
                "a GPU point requires a vGPU-enabled network"
            );
            ensure!(parent.join("gpu.bin").is_file(), "GPU point is incomplete");
        }
        let boot = if let Some(disk) = boot_copy {
            self.unused(&disk)?;
            let existing = self.disk(&disk)?;
            ensure!(
                existing
                    .restore
                    .as_ref()
                    .is_some_and(|(source, serial)| source == point && *serial == meta.serial),
                "use a fresh disk copy of point.{point}.boot"
            );
            m.disk = disk;
            None
        } else {
            m.disk = id.to_owned();
            Some(self.disk_from(&parent.join("boot.ext4"), &meta.disk, id)?)
        };
        let data = if let Some(data) = meta.data {
            let label = format!("{id}-data");
            let staged = self.disk_from(&parent.join("data.ext4"), &data, &label)?;
            m.data = Some(label.clone());
            Some((staged, self.dir("disks", &label)?))
        } else {
            None
        };
        let t = stage(&self.home.join("machines"))?;
        copy(&parent.join("ram.raw"), &t.path().join("ram.raw"))?;
        copy(&parent.join("state.bin"), &t.path().join("pending.bin"))?;
        if meta.format == gpu::FORMAT {
            // Bind the pending VM to a mandatory checkpoint, even if somebody
            // deletes a file between clone and the first start.
            copy(&parent.join("gpu.bin"), &t.path().join("gpu.restore"))?;
            File::create(t.path().join("gpu.required"))?.sync_all()?;
        }
        write(t.path(), &m)?;
        // All copies are complete before any resource is visible. The
        // catalog mutation lock prevents another attach until publication.
        if let Some(boot) = boot {
            publish(boot, &self.dir("disks", id)?)?;
        }
        if let Some((volume, path)) = data {
            publish(volume, &path)?;
        }
        publish(t, &dest)
    }
}

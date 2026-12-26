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

pub(super) fn kernel() -> Result<String> {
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
        let source = self.dir("machines", id)?;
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
            let format = gpu::format(&network);
            let vgpu_memory_mib = gpu::capture(&source, format).await?;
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
                format,
                vgpu_memory_mib,
                serial: getrandom::u64().map_err(|e| anyhow::anyhow!("{e}"))?,
            };
            let store = self.clone();
            let source = source.clone();
            tokio::task::spawn_blocking(move || {
                let t = stage(&store.home.join("points"))?;
                gpu::collect(&source, t.path(), meta.format)?;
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
        if result.is_err() {
            // One backend may have saved before another one failed.
            let _ = gpu::discard(&source);
        }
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
            meta.kernel == kernel()?,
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
        gpu::validate_point(
            &parent,
            meta.format,
            meta.vgpu_memory_mib,
            &self.network(&m.network)?,
        )?;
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
        gpu::stage_restore(&parent, t.path(), meta.format)?;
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

#[cfg(test)]
mod tests {
    use super::super::catalog::{Machine, Network, Process, list, read};
    use super::*;

    fn catalog() -> Result<(tempfile::TempDir, Catalog)> {
        let temp = tempfile::tempdir()?;
        let store = Catalog {
            home: temp.path().into(),
        };
        for kind in ["networks", "machines", "disks", "points"] {
            fs::create_dir(store.home.join(kind))?;
        }
        for (index, (name, vgpu, virgl)) in [
            ("plain", false, false),
            ("cuda", true, false),
            ("desktop", true, true),
        ]
        .into_iter()
        .enumerate()
        {
            let net = Network {
                name: name.into(),
                serial: name.into(),
                index: u8::try_from(index)?,
                gpu: false,
                vgpu,
                virgl,
                display: false,
                vgpu_memory_mib: None,
                internet: false,
                created: 0,
            };
            let dir = store.dir("networks", name)?;
            fs::create_dir(&dir)?;
            write(&dir, &net)?;
        }
        Ok((temp, store))
    }

    fn save(store: &Catalog, name: &str, network: &str) -> Result<std::path::PathBuf> {
        let net = store.network(network)?;
        let disk = Disk {
            name: "source".into(),
            size_mib: 64,
            image: None,
            restore: None,
            created: 0,
        };
        let point = Point {
            name: name.into(),
            network_serial: net.serial.clone(),
            machine: Machine {
                name: "source".into(),
                disk: disk.name.clone(),
                data: None,
                network: network.into(),
                host: 2,
                cpus: 1,
                memory_mib: 256,
                command: vec![],
                created: 0,
                origin: None,
                process: Process::default(),
            },
            disk,
            data: None,
            created: 0,
            kernel: kernel()?,
            format: gpu::format(&net),
            vgpu_memory_mib: net.vgpu_memory_mib,
            serial: 1,
        };
        let dir = store.dir("points", name)?;
        fs::create_dir(&dir)?;
        for f in ["boot.ext4", "ram.raw", "state.bin"] {
            fs::write(dir.join(f), f)?;
        }
        write(&dir, &point)?;
        Ok(dir)
    }

    #[test]
    fn a_clone_gets_all_the_state_of_its_point_or_does_not_appear() -> Result<()> {
        let (_temp, store) = catalog()?;
        let clone = |point: &str, id: &str, network: &str| {
            store.clone_point(point, id, Some(network.into()), None, None)
        };
        save(&store, "old", "plain")?;
        fs::write(save(&store, "compute", "cuda")?.join("gpu.bin"), b"cuda")?;
        let graphics = save(&store, "graphics", "desktop")?;
        fs::write(graphics.join("gpu.bin"), b"cuda")?;
        assert_eq!(store.point("graphics")?.format, gpu::VIRGL_FORMAT);
        assert!(clone("graphics", "copy", "desktop").is_err());
        fs::write(graphics.join("virgl.bin"), b"virgl")?;
        for (point, network) in [
            ("old", "desktop"),
            ("compute", "plain"),
            ("compute", "desktop"),
            ("graphics", "plain"),
            ("graphics", "cuda"),
        ] {
            assert!(
                clone(point, "copy", network).is_err(),
                "{point} on {network}"
            );
        }
        let mut unknown: Point = read(&graphics)?;
        unknown.format = 99;
        write(&graphics, &unknown)?;
        let error = clone("graphics", "copy", "desktop").unwrap_err();
        assert!(error.to_string().contains("snapshot format 99"));
        unknown.format = gpu::VIRGL_FORMAT;
        write(&graphics, &unknown)?;
        assert!(list::<Machine>(&store.home.join("machines"))?.is_empty());
        assert!(list::<Disk>(&store.home.join("disks"))?.is_empty());

        clone("old", "first", "plain")?;
        clone("old", "second", "cuda")?;
        clone("compute", "third", "cuda")?;
        clone("graphics", "fourth", "desktop")?;
        for (id, expected) in [
            ("first", [false, false]),
            ("second", [false, false]),
            ("third", [true, false]),
            ("fourth", [true, true]),
        ] {
            let dir = store.dir("machines", id)?;
            let net = store.network(&store.machine(id)?.network)?;
            gpu::validate_restore(&dir, &net)?;
            for (stem, present) in ["gpu", "virgl"].into_iter().zip(expected) {
                for suffix in ["restore", "required"] {
                    let file = dir.join(format!("{stem}.{suffix}"));
                    assert_eq!(file.is_file(), present, "{}", file.display());
                }
            }
        }

        // The network's own limit decides, and a refused clone leaves nothing.
        let mut small = store.network("cuda")?;
        small.vgpu_memory_mib = Some(4096);
        write(&store.dir("networks", "cuda")?, &small)?;
        let error = clone("compute", "fifth", "cuda").unwrap_err();
        assert!(error.to_string().contains("at least 8192 MiB"), "{error}");
        assert!(!store.dir("machines", "fifth")?.exists());
        assert!(!store.dir("disks", "fifth")?.exists());
        let compute = store.dir("points", "compute")?;
        let mut fits: Point = read(&compute)?;
        fits.vgpu_memory_mib = Some(4096);
        write(&compute, &fits)?;
        clone("compute", "fifth", "cuda")?;

        let fourth = store.dir("machines", "fourth")?;
        assert_eq!(fs::read(fourth.join("virgl.restore"))?, b"virgl");
        assert_eq!(fs::read(graphics.join("virgl.bin"))?, b"virgl");
        Ok(())
    }
}

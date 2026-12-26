//! Transfer a complete local point without shipping sparse holes or trusting
//! filenames from the sender. The digest detects corruption, not provenance.
//! Like a VM image, a point must come from a trusted source.
use super::{
    Service,
    catalog::{self, Catalog, MIB, Network, Point},
    gpu, points,
};
use anyhow::{Context, Result, ensure};
use axum::body::Body;
use bytes::Bytes;
use nix::{
    errno::Errno,
    unistd::{Whence, lseek},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{self, BufWriter, Read, Seek, SeekFrom, Write},
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tokio::{sync::mpsc, task::spawn_blocking};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::io::{StreamReader, SyncIoBridge};

const MAGIC: &[u8; 8] = b"VX64PT\x01\0";
const BLOCK: usize = 1024 * 1024;
const MAX_META: usize = 4 * BLOCK;
const STALL: Duration = Duration::from_secs(120);

struct Part {
    file: &'static str,
    size: std::ops::RangeInclusive<u64>,
}

// The set and order of files is fixed by the point. The archive has no paths,
// ownership, permissions, symlinks or entries outside this set.
fn layout(p: &Point) -> Result<Vec<Part>> {
    catalog::name(&p.name)?;
    let m = &p.machine;
    catalog::name(&m.name)?;
    catalog::name(&m.network)?;
    catalog::name(&m.disk)?;
    ensure!(
        (1..=8).contains(&m.cpus) && (256..=16384).contains(&m.memory_mib),
        "invalid VM size"
    );
    ensure!(
        m.disk == p.disk.name && p.disk.image.is_some(),
        "invalid boot disk"
    );
    ensure!(
        m.data.as_ref() == p.data.as_ref().map(|d| &d.name),
        "invalid data disk"
    );
    ensure!(
        (0..=2).contains(&m.process.restart),
        "invalid restart policy"
    );
    ensure!(
        m.command.iter().all(|arg| !arg.contains('\0'))
            && m.process
                .env
                .iter()
                .all(|(k, v)| !k.is_empty() && !k.contains(['=', '\0']) && !v.contains('\0')),
        "invalid guest command or environment"
    );
    let fixed = |file, mib| Part {
        file,
        size: mib * MIB..=mib * MIB,
    };
    let disk = |file, d: &catalog::Disk| -> Result<Part> {
        catalog::name(&d.name)?;
        ensure!((64..=65536).contains(&d.size_mib), "invalid disk size");
        Ok(fixed(file, d.size_mib))
    };
    let mut parts = vec![
        Part {
            file: "state.bin",
            size: 1..=64 * MIB,
        },
        fixed("ram.raw", m.memory_mib),
        disk("boot.ext4", &p.disk)?,
    ];
    if let Some(data) = &p.data {
        ensure!(
            data.image.is_none() && data.name != m.disk,
            "invalid data disk"
        );
        parts.push(disk("data.ext4", data)?);
    }
    match p.format {
        1 => {}
        gpu::FORMAT | gpu::VIRGL_FORMAT | gpu::DISPLAY_FORMAT => {
            // The backends apply their own, tighter limits and validate state
            // when a new machine is started from the imported point.
            parts.push(Part {
                file: "gpu.bin",
                size: 33..=34 * 1024 * MIB,
            });
            if gpu::has_graphics(p.format) {
                parts.push(Part {
                    file: "virgl.bin",
                    size: 33..=34 * 1024 * MIB,
                });
            }
        }
        _ => anyhow::bail!("unsupported point format {}", p.format),
    }
    Ok(parts)
}

struct Archive {
    metadata: Vec<u8>,
    files: Vec<(File, u64)>,
}

impl Archive {
    // Hold opened descriptors, not the catalog lock, for the duration of a
    // download. Removing a point cannot change the bytes being sent.
    fn open(store: &Catalog, id: &str) -> Result<Self> {
        let dir = store.dir("points", id)?;
        let p = store.point(id)?;
        ensure!(p.name == id, "wrong point directory");
        let metadata = serde_json::to_vec(&p)?;
        ensure!(metadata.len() <= MAX_META, "point metadata is too large");
        let mut files = Vec::new();
        for part in layout(&p)? {
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(dir.join(part.file))
                .with_context(|| format!("cannot open {}", part.file))?;
            let stat = file.metadata()?;
            ensure!(
                stat.is_file() && part.size.contains(&stat.len()),
                "invalid {}",
                part.file
            );
            files.push((file, stat.len()));
        }
        Ok(Self { metadata, files })
    }

    // Unsigned little-endian u64 lengths and offsets. Each file starts with
    // its logical size, followed by (offset, length, bytes) records. A lone
    // offset equal to the size ends that file. Omitted bytes are all zero.
    fn send(self, mut stream: impl Write) -> Result<()> {
        let mut hash = Sha256::new();
        let mut emit = |data: &[u8]| -> io::Result<()> {
            stream.write_all(data)?;
            hash.update(data);
            Ok(())
        };
        emit(MAGIC)?;
        emit(&(self.metadata.len() as u64).to_le_bytes())?;
        emit(&self.metadata)?;
        let mut buf = vec![0; BLOCK];
        for (file, size) in self.files {
            emit(&size.to_le_bytes())?;
            let mut pos = 0;
            while pos < size {
                pos = match lseek(&file, pos as i64, Whence::SeekData) {
                    Ok(start) => start as u64,
                    Err(Errno::ENXIO) => break,
                    Err(Errno::EINVAL) => pos, // filesystem without SEEK_DATA
                    Err(e) => return Err(e.into()),
                };
                let end = match lseek(&file, pos as i64, Whence::SeekHole) {
                    Ok(end) => end as u64,
                    Err(Errno::EINVAL) => size,
                    Err(e) => return Err(e.into()),
                };
                ensure!(pos < end && end <= size, "bad extent in point");
                while pos < end {
                    let len = (end - pos).min(BLOCK as u64);
                    let chunk = &mut buf[..len as usize];
                    file.read_exact_at(chunk, pos)?;
                    if chunk.iter().any(|byte| *byte != 0) {
                        emit(&pos.to_le_bytes())?;
                        emit(&len.to_le_bytes())?;
                        emit(chunk)?;
                    }
                    pos += len;
                }
            }
            ensure!(
                file.metadata()?.len() == size,
                "point file changed during export"
            );
            emit(&size.to_le_bytes())?;
        }
        stream.write_all(&hash.finalize())?;
        stream.flush()?;
        Ok(())
    }
}

struct Input<R> {
    stream: R,
    hash: Sha256,
}
impl<R: Read> Input<R> {
    fn take(&mut self, bytes: &mut [u8]) -> Result<()> {
        self.stream
            .read_exact(bytes)
            .context("incomplete point archive")?;
        self.hash.update(bytes);
        Ok(())
    }
    fn number(&mut self) -> Result<u64> {
        let mut buf = [0; 8];
        self.take(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }
    fn receive(mut self, dir: &Path, net: &Network) -> Result<Point> {
        let mut magic = [0; 8];
        self.take(&mut magic)?;
        ensure!(magic == *MAGIC, "unsupported ARM64 point archive");
        let size = self.number()?;
        ensure!(size <= MAX_META as u64, "point metadata is too large");
        let mut json = vec![0; size as usize];
        self.take(&mut json)?;
        let p: Point = serde_json::from_slice(&json)?;
        ensure!(
            p.kernel == points::kernel()?,
            "point needs the ARM64 host kernel {}",
            p.kernel
        );
        // Never change device presentation on transfer, including adding a
        // GPU to a point that had no channel.
        ensure!(
            p.format == gpu::format(net),
            "destination network has different GPU devices"
        );
        let mut buf = vec![0; BLOCK];
        for part in layout(&p)? {
            let size = self.number()?;
            ensure!(part.size.contains(&size), "invalid size for {}", part.file);
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dir.join(part.file))?;
            file.set_len(size)?;
            let mut pos = 0;
            loop {
                let start = self.number()?;
                if start == size {
                    break;
                }
                ensure!(
                    (pos..size).contains(&start),
                    "invalid extent in {}",
                    part.file
                );
                let len = self.number()?;
                ensure!(
                    (1..=BLOCK as u64).contains(&len) && len <= size - start,
                    "invalid length in {}",
                    part.file
                );
                let chunk = &mut buf[..len as usize];
                self.take(chunk)?;
                if start != pos {
                    file.seek(SeekFrom::Start(start))?;
                }
                file.write_all(chunk)?;
                pos = start + len;
            }
            file.sync_all()?;
        }
        let mut digest = [0; 32];
        self.stream
            .read_exact(&mut digest)
            .context("incomplete archive digest")?;
        ensure!(
            self.hash.finalize().as_slice() == digest,
            "point archive checksum mismatch"
        );
        ensure!(
            self.stream.read(&mut [0])? == 0,
            "trailing bytes in point archive"
        );
        Ok(p)
    }
}

// A failed export must abort the HTTP stream rather than reporting a
// successful, shorter file. A slow reader holds at most a few buffers.
struct Download(mpsc::Sender<io::Result<Bytes>>);

impl Write for Download {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        tokio::runtime::Handle::current()
            .block_on(async {
                self.0
                    .send_timeout(Ok(Bytes::copy_from_slice(data)), STALL)
                    .await
            })
            .map_err(|err| match err {
                mpsc::error::SendTimeoutError::Timeout(_) => {
                    io::Error::from(io::ErrorKind::TimedOut)
                }
                mpsc::error::SendTimeoutError::Closed(_) => {
                    io::Error::from(io::ErrorKind::BrokenPipe)
                }
            })?;
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) async fn export(service: Arc<Service>, id: String) -> Result<Body> {
    let permit = Arc::clone(&service.transfers)
        .try_acquire_owned()
        .context("point transfer capacity reached")?;
    let archive = service
        .mutate(move |store| async move { Archive::open(&store, &id) })
        .await?;
    let (send, receive) = mpsc::channel(3);
    tokio::spawn(async move {
        let output = BufWriter::with_capacity(128 * 1024, Download(send.clone()));
        let sent = spawn_blocking(move || {
            let _permit = permit;
            archive.send(output)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|sent| sent);
        if let Err(error) = sent {
            // Keep this final send asynchronous. A stalled download should
            // never tie up a blocking thread, even on worker shutdown.
            let _ = send.send(Err(io::Error::other(error))).await;
        }
    });
    Ok(Body::from_stream(ReceiverStream::new(receive)))
}

struct Incoming {
    temp: TempDir,
    point: Point,
    network: Network,
}

impl Incoming {
    fn publish(mut self, store: &Catalog, id: String) -> Result<()> {
        let dest = store.dir("points", &id)?;
        let net = store.network(&self.network.name)?;
        ensure!(
            net.serial == self.network.serial,
            "destination network changed during transfer"
        );
        gpu::validate_point(
            self.temp.path(),
            self.point.format,
            self.point.vgpu_memory_mib,
            &net,
        )?;
        self.point.name = id;
        self.point.machine.network = net.name;
        self.point.network_serial = net.serial;
        self.point.serial = getrandom::u64().map_err(|error| anyhow::anyhow!("{error}"))?;
        self.point.disk.restore = None;
        if let Some(data) = &mut self.point.data {
            data.restore = None;
        }
        catalog::write(self.temp.path(), &self.point)?;
        catalog::publish(self.temp, &dest)
    }
}

pub(super) async fn import(
    service: Arc<Service>,
    id: String,
    network: String,
    body: Body,
) -> Result<()> {
    let permit = Arc::clone(&service.transfers)
        .try_acquire_owned()
        .context("point transfer capacity reached")?;
    let dest = service.store.dir("points", &id)?;
    ensure!(!dest.exists(), "point {id} already exists");
    let network = service.store.network(&network)?;
    let temp = catalog::stage(&service.store.home.join("points"))?;
    let data = body
        .into_data_stream()
        .timeout(STALL)
        .map(|result| result.map_err(io::Error::other)?.map_err(io::Error::other));
    let stream = SyncIoBridge::new(StreamReader::new(Box::pin(data)));
    let incoming = spawn_blocking(move || {
        let _permit = permit;
        let point = Input {
            stream,
            hash: Sha256::new(),
        }
        .receive(temp.path(), &network)?;
        anyhow::Ok(Incoming {
            temp,
            point,
            network,
        })
    })
    .await??;
    // Only publication serializes with the rest of the worker. The transfer
    // cannot stall another machine's pause, stop, or capture.
    service
        .mutate(move |store| async move { incoming.publish(&store, id) })
        .await
}

#[cfg(test)]
mod tests;

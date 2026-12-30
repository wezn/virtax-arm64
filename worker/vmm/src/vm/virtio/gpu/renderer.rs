//! One renderer per trusted local machine. Only this side chooses the
//! executable, working directory, memory map and command outside the queues.

use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use anyhow::{Context, ensure};
use vm_memory::{GuestMemoryBackend, GuestMemoryMmap};

use crate::vm::memory::{self, Backing};

pub(super) const LIMIT: usize = 32 << 20;
const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub(super) enum Op {
    Hello = 0,
    Control = 1,
    Cursor = 2,
    Reset = 3,
    Restore = 4,
}

pub(super) struct Renderer {
    child: Child,
    pub socket: UnixStream,
    pub failed: bool,
    pub(super) venus: Option<super::venus::Venus>,
}

impl Drop for Renderer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Renderer {
    pub fn configured(backing: &Backing, memory: &GuestMemoryMmap) -> anyhow::Result<Option<Self>> {
        let binary = std::env::var_os("VIRTAX_VIRGL_BIN").map(PathBuf::from);
        let directory = std::env::var_os("VIRTAX_VIRGL_DIR").map(PathBuf::from);
        Self::from_paths(binary, directory, backing, memory)
    }

    pub(super) fn from_paths(
        binary: Option<PathBuf>,
        directory: Option<PathBuf>,
        backing: &Backing,
        memory: &GuestMemoryMmap,
    ) -> anyhow::Result<Option<Self>> {
        match (binary, directory) {
            (None, None) => Ok(None),
            (Some(binary), Some(directory)) => {
                ensure!(
                    cfg!(target_arch = "aarch64"),
                    "virgl requires a local ARM64 machine"
                );
                // SAFETY: geteuid takes no arguments and cannot fail.
                let uid = unsafe { libc::geteuid() };
                ensure!(uid != 0, "virgl requires an unprivileged VMM");
                Self::start(&binary, &directory, backing, memory).map(Some)
            }
            _ => anyhow::bail!("VIRTAX_VIRGL_BIN and VIRTAX_VIRGL_DIR must be set together"),
        }
    }

    pub(super) fn start(
        binary: &Path,
        directory: &Path,
        backing: &Backing,
        memory: &GuestMemoryMmap,
    ) -> anyhow::Result<Self> {
        ensure!(
            binary.is_absolute() && directory.is_absolute(),
            "virgl paths must be absolute"
        );
        let Backing::File(file) = backing else {
            anyhow::bail!("virgl requires file-backed local RAM");
        };
        let ram = file.metadata()?;
        let local = directory.join("ram.raw").symlink_metadata()?;
        ensure!(
            local.is_file() && (ram.dev(), ram.ino()) == (local.dev(), local.ino()),
            "virgl must open the machine's own ram.raw"
        );
        let hello = hello(memory, ram.len())?;

        let (socket, peer) = UnixStream::pair()?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        let child = Command::new(binary)
            .current_dir(directory)
            .stdin(OwnedFd::from(peer.try_clone()?))
            .stdout(OwnedFd::from(peer))
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| format!("cannot start {}", binary.display()))?;
        let mut renderer = Self {
            child,
            socket,
            failed: false,
            venus: None,
        };
        renderer.call(Op::Hello, &hello)?;
        Ok(renderer)
    }

    pub fn check(&mut self) -> anyhow::Result<()> {
        ensure!(!self.failed, "the virgl renderer failed");
        if let Some(status) = self.child.try_wait()? {
            anyhow::bail!("the virgl renderer exited with {status}");
        }
        if let Some(venus) = &mut self.venus {
            venus.check()?;
        }
        Ok(())
    }

    pub fn call(&mut self, op: Op, payload: &[u8]) -> anyhow::Result<Vec<u8>> {
        ensure!(!self.failed, "the virgl renderer failed");
        // Never reuse the stream or checkpoint after an incomplete exchange.
        self.failed = true;
        let mut standard = |bytes: &[u8]| {
            exchange(&mut self.socket, op, bytes).with_context(|| format!("virgl {op:?} failed"))
        };
        let reply = match (&mut self.venus, op) {
            (Some(venus), Op::Control) => venus.control(payload, standard)?,
            (Some(venus), Op::Reset) => {
                venus.reset()?;
                standard(payload)?
            }
            (Some(_), Op::Restore) => anyhow::bail!("cannot restore Vulkan state"),
            _ => standard(payload)?,
        };
        self.failed = false;
        Ok(reply)
    }
}

fn hello(memory: &GuestMemoryMmap, size: u64) -> anyhow::Result<Vec<u8>> {
    let regions = memory::shared(memory);
    ensure!(
        !regions.is_empty()
            && regions.len() == memory.num_regions()
            && regions.len() <= (LIMIT - 4) / 24,
        "invalid virgl RAM map"
    );
    let mut bytes = u32::try_from(regions.len())?.to_le_bytes().to_vec();
    let mut guest_end = 0;
    let mut file_end = 0;
    for region in regions {
        let at = region.guest_phys_addr;
        let len = region.memory_size;
        let offset = region.mmap_offset;
        ensure!(
            len > 0 && at >= guest_end && offset >= file_end,
            "empty or overlapping virgl RAM regions"
        );
        guest_end = at.checked_add(len).context("virgl RAM address overflows")?;
        file_end = offset
            .checked_add(len)
            .filter(|end| *end <= size)
            .context("virgl RAM lies outside ram.raw")?;
        for field in [at, len, offset] {
            bytes.extend_from_slice(&field.to_le_bytes());
        }
    }
    Ok(bytes)
}

fn exchange(socket: &mut UnixStream, op: Op, payload: &[u8]) -> anyhow::Result<Vec<u8>> {
    ensure!(payload.len() <= LIMIT, "virgl request too large");
    let mut header = [0; 8];
    header[..4].copy_from_slice(&(op as u32).to_le_bytes());
    header[4..].copy_from_slice(&u32::try_from(payload.len())?.to_le_bytes());
    socket.write_all(&header)?;
    socket.write_all(payload)?;
    socket.read_exact(&mut header)?;
    let status = u32::from_le_bytes(header[..4].try_into()?);
    let length = u32::from_le_bytes(header[4..].try_into()?) as usize;
    ensure!(length <= LIMIT, "virgl response too large");
    let mut reply = vec![0; length];
    socket.read_exact(&mut reply)?;
    ensure!(
        status == 0,
        "virgl status {status}: {}",
        String::from_utf8_lossy(&reply[..length.min(512)])
    );
    if op == Op::Control {
        ensure!(
            reply.len() >= size_of::<virtio_bindings::virtio_gpu::virtio_gpu_ctrl_hdr>(),
            "short virgl control response"
        );
    } else {
        ensure!(reply.is_empty(), "unexpected virgl response body");
    }
    Ok(reply)
}

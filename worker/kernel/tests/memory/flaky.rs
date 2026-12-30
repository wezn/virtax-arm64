//! A disk whose writes fail where a test says, for a put-away file: a loop
//! device over a file on the tests' disk, a device mapper device over it
//! (linear, with the kernel's own `error` target where writes are to fail),
//! and a node for it made on the tests' disk, where the host module takes
//! it as a file on a disk (a node in /dev is on devtmpfs, which it refuses
//! as memory). All of it is the kernel's own, built into the rig's kernel:
//! no tool and no module more.

use std::ffi::CString;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::path::PathBuf;

use virtax_host_module::PAGE;
use virtax_machine::HostFile;

use crate::common::away_directory;

const LOOP_SET_FD: libc::c_ulong = 0x4c00;
const LOOP_CLR_FD: libc::c_ulong = 0x4c01;
const LOOP_CTL_GET_FREE: libc::c_ulong = 0x4c82;

/// struct dm_ioctl (linux/dm-ioctl.h), 312 bytes.
#[repr(C)]
#[derive(Clone, Copy)]
struct DmIoctl {
    version: [u32; 3],
    data_size: u32,
    data_start: u32,
    target_count: u32,
    open_count: i32,
    flags: u32,
    event_nr: u32,
    padding: u32,
    dev: u64,
    name: [u8; 128],
    uuid: [u8; 129],
    data: [u8; 7],
}

/// struct dm_target_spec, 40 bytes, followed by its parameters.
#[repr(C)]
#[derive(Clone, Copy)]
struct DmTargetSpec {
    sector_start: u64,
    length: u64,
    status: i32,
    next: u32,
    target_type: [u8; 16],
}

const DM_HEADER: usize = std::mem::size_of::<DmIoctl>();
const DM_SPEC: usize = std::mem::size_of::<DmTargetSpec>();
const DM_SUSPEND_FLAG: u32 = 1 << 1;
/// No freeze of the device on suspend: that would write its dirty pages
/// back, the put-away's batches among them, which the test orders itself.
const DM_SKIP_LOCKFS_FLAG: u32 = 1 << 10;

const fn dm_command(number: libc::c_ulong) -> libc::c_ulong {
    (3 << 30) | ((DM_HEADER as libc::c_ulong) << 16) | (0xfd << 8) | number
}

const DM_DEV_CREATE: libc::c_ulong = dm_command(3);
const DM_DEV_REMOVE: libc::c_ulong = dm_command(4);
const DM_DEV_SUSPEND: libc::c_ulong = dm_command(6);
const DM_TABLE_LOAD: libc::c_ulong = dm_command(9);

/// One piece of a table: `sectors` from `start`, linear onto the loop device
/// at the same sector, or the error target.
struct Piece {
    start: u64,
    sectors: u64,
    fails: bool,
}

pub(crate) struct Flaky {
    backing: PathBuf,
    node: PathBuf,
    name: String,
    loop_device: std::fs::File,
    loop_path: String,
    sectors: u64,
}

impl Flaky {
    /// A disk of `size` bytes, every write taken, its node on the tests' disk.
    pub(crate) fn made(label: &str, size: u64) -> Self {
        let run = std::process::id();
        let backing = away_directory().join(format!("virtax-flaky-{label}-{run}.img"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&backing)
            .expect("the test machine can do this");
        file.set_len(size).expect("the test machine can do this");
        let control = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/loop-control")
            .expect("the rig's kernel has loop devices");
        // SAFETY: LOOP_CTL_GET_FREE takes no argument and answers a number.
        let number = unsafe { libc::ioctl(control.as_raw_fd(), LOOP_CTL_GET_FREE) };
        assert!(
            number >= 0,
            "a free loop device: {}",
            std::io::Error::last_os_error()
        );
        let loop_path = format!("/dev/loop{number}");
        let loop_device = (0..100)
            .find_map(|_| {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&loop_path)
                    .ok()
                    .or_else(|| {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                        None
                    })
            })
            .expect("the loop device's node comes");
        // SAFETY: LOOP_SET_FD takes the backing file's descriptor, open for the call.
        let set = unsafe { libc::ioctl(loop_device.as_raw_fd(), LOOP_SET_FD, file.as_raw_fd()) };
        assert_eq!(
            set,
            0,
            "the loop device takes the file: {}",
            std::io::Error::last_os_error()
        );
        let name = format!("virtax-flaky-{label}-{run}");
        let sectors = size / 512;
        let mut flaky = Self {
            backing,
            node: away_directory().join(format!("virtax-flaky-{label}-{run}.dev")),
            name,
            loop_device,
            loop_path,
            sectors,
        };
        let dev = flaky.dm(DM_DEV_CREATE, 0, &[]).dev;
        flaky.load(&[Piece {
            start: 0,
            sectors,
            fails: false,
        }]);
        let major = (dev & 0xfff00) >> 8;
        let minor = (dev & 0xff) | ((dev >> 12) & 0xfff00);
        let node = CString::new(flaky.node.as_os_str().as_encoded_bytes()).expect("no NUL");
        // SAFETY: a NUL-terminated path, and a device number the kernel gave.
        let made = unsafe {
            libc::mknod(
                node.as_ptr(),
                libc::S_IFBLK | 0o600,
                libc::makedev(major as u32, minor as u32),
            )
        };
        assert_eq!(
            made,
            0,
            "the disk's node is made: {}",
            std::io::Error::last_os_error()
        );
        flaky
    }

    pub(crate) fn host(&self) -> HostFile {
        HostFile::from(self.node.clone())
    }

    /// Writes to every page from `page` on fail, as a disk refuses them.
    pub(crate) fn fail_from(&mut self, page: u64) {
        let from = page * PAGE / 512;
        self.load(&[
            Piece {
                start: 0,
                sectors: from,
                fails: false,
            },
            Piece {
                start: from,
                sectors: self.sectors - from,
                fails: true,
            },
        ]);
    }

    /// Every write taken again.
    pub(crate) fn heal(&mut self) {
        self.load(&[Piece {
            start: 0,
            sectors: self.sectors,
            fails: false,
        }]);
    }

    /// The table `pieces`, made live: loaded, the device suspended (its I/O
    /// on the way finished) and resumed with it.
    fn load(&mut self, pieces: &[Piece]) {
        let mut targets = Vec::new();
        for (at, piece) in pieces.iter().enumerate() {
            let parameters = match piece.fails {
                true => String::new(),
                false => format!("{} {}", self.loop_path, piece.start),
            };
            let mut text = parameters.into_bytes();
            text.push(0);
            text.resize(text.len().next_multiple_of(8), 0);
            let mut kind = [0u8; 16];
            let named: &[u8] = if piece.fails { b"error" } else { b"linear" };
            kind[..named.len()].copy_from_slice(named);
            let spec = DmTargetSpec {
                sector_start: piece.start,
                length: piece.sectors,
                status: 0,
                next: if at + 1 == pieces.len() {
                    0
                } else {
                    u32::try_from(DM_SPEC + text.len()).expect("a small table")
                },
                target_type: kind,
            };
            // SAFETY: a plain struct of integers and bytes, read as its bytes.
            targets.extend_from_slice(unsafe {
                std::slice::from_raw_parts((&raw const spec).cast::<u8>(), DM_SPEC)
            });
            targets.extend_from_slice(&text);
        }
        let count = u32::try_from(pieces.len()).expect("a small table");
        self.dm(DM_TABLE_LOAD, count, &targets);
        self.suspend(true);
        self.suspend(false);
    }

    fn suspend(&mut self, suspended: bool) {
        let mut header = self.header(0, 0);
        if suspended {
            header.flags |= DM_SUSPEND_FLAG | DM_SKIP_LOCKFS_FLAG;
        }
        self.call(DM_DEV_SUSPEND, header, &[]);
    }

    fn header(&self, count: u32, data: usize) -> DmIoctl {
        let mut name = [0u8; 128];
        name[..self.name.len()].copy_from_slice(self.name.as_bytes());
        DmIoctl {
            version: [4, 0, 0],
            data_size: u32::try_from(DM_HEADER + data.max(4096)).expect("a small call"),
            data_start: u32::try_from(DM_HEADER).expect("a small call"),
            target_count: count,
            open_count: 0,
            flags: 0,
            event_nr: 0,
            padding: 0,
            dev: 0,
            name,
            uuid: [0; 129],
            data: [0; 7],
        }
    }

    fn dm(&mut self, command: libc::c_ulong, count: u32, data: &[u8]) -> DmIoctl {
        let header = self.header(count, data.len());
        self.call(command, header, data)
    }

    fn call(&mut self, command: libc::c_ulong, header: DmIoctl, data: &[u8]) -> DmIoctl {
        let mut buffer = vec![0u8; header.data_size as usize];
        // SAFETY: the buffer holds the header at its start, and is at least its size.
        unsafe {
            buffer
                .as_mut_ptr()
                .cast::<DmIoctl>()
                .write_unaligned(header)
        };
        buffer[DM_HEADER..DM_HEADER + data.len()].copy_from_slice(data);
        let control = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/mapper/control")
            .expect("the rig's kernel has the device mapper");
        // SAFETY: the call takes the buffer, a dm_ioctl and its data, of the size it says.
        let answer = unsafe { libc::ioctl(control.as_raw_fd(), command, buffer.as_mut_ptr()) };
        assert_eq!(
            answer,
            0,
            "the device mapper takes {command:#x}: {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: the kernel wrote the header back at the buffer's start.
        unsafe { buffer.as_ptr().cast::<DmIoctl>().read_unaligned() }
    }
}

impl Drop for Flaky {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.node);
        let header = self.header(0, 0);
        let mut buffer = vec![0u8; header.data_size as usize];
        // SAFETY: as in `call`.
        unsafe {
            buffer
                .as_mut_ptr()
                .cast::<DmIoctl>()
                .write_unaligned(header)
        };
        if let Ok(control) = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/mapper/control")
        {
            // SAFETY: as in `call`; a failure leaves the device for the rig's end.
            unsafe { libc::ioctl(control.as_raw_fd(), DM_DEV_REMOVE, buffer.as_mut_ptr()) };
        }
        // SAFETY: LOOP_CLR_FD takes no argument.
        unsafe { libc::ioctl(self.loop_device.as_raw_fd(), LOOP_CLR_FD) };
        let _ = std::fs::remove_file(&self.backing);
    }
}

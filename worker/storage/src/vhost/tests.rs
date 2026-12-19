use std::fs::File;
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use vhost::vhost_user::message::{VhostUserConfigFlags, VhostUserProtocolFeatures};
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use virtax_host_module::{Control, MemoryLayerName, MemoryName};
use virtax_machine::Bytes as Size;
use vm_memory::mmap::MmapRegion;
use vm_memory::{Bytes, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap};
use vmm_sys_util::eventfd::EventFd;

use super::{Block, VERSION_1, id, serve};

const MEMORY: usize = 1 << 20;
const SIZE: u16 = 16;
const TABLE: u64 = 0x0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const BUFFERS: u64 = 0x10000;
const WRITE: u16 = 2;
const NEXT: u16 = 1;

#[derive(Default)]
struct Gated {
    open: Mutex<bool>,
    opened: Condvar,
    started: AtomicUsize,
}

impl Gated {
    fn wait(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.opened.wait(open).unwrap();
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.opened.notify_all();
    }
}

impl Block for Gated {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        1 << 30
    }

    fn read(&self, _: u64, into: &mut [u8]) -> std::io::Result<()> {
        self.wait();
        into.fill(0x5a);
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> std::io::Result<()> {
        self.wait();
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn memfd() -> File {
    memfd_named(c"virtax-test")
}

fn memfd_named(name: &std::ffi::CStr) -> File {
    // SAFETY: memfd_create takes a nul-terminated name and flags and returns a new descriptor.
    let fd = unsafe { libc::memfd_create(name.as_ptr(), 0) };
    assert!(fd >= 0);
    // SAFETY: the descriptor was just created and nothing else owns it.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(MEMORY as u64).unwrap();
    file
}

fn descriptor(memory: &GuestMemoryMmap, index: u16, at: u64, len: u32, flags: u16, next: u16) {
    let base = GuestAddress(TABLE + u64::from(index) * 16);
    memory.write_obj(at, base).unwrap();
    memory.write_obj(len, GuestAddress(base.0 + 8)).unwrap();
    memory.write_obj(flags, GuestAddress(base.0 + 12)).unwrap();
    memory.write_obj(next, GuestAddress(base.0 + 14)).unwrap();
}

fn read_request(memory: &GuestMemoryMmap, request: u16, sector: u64) {
    let first = request * 3;
    let header = BUFFERS + u64::from(request) * 0x2000;
    memory.write_obj(0u32, GuestAddress(header)).unwrap();
    memory.write_obj(sector, GuestAddress(header + 8)).unwrap();
    memory
        .write_obj(0xffu8, GuestAddress(header + 0x1fff))
        .unwrap();
    descriptor(memory, first, header, 16, NEXT, first + 1);
    descriptor(
        memory,
        first + 1,
        header + 0x1000,
        4096,
        NEXT | WRITE,
        first + 2,
    );
    descriptor(memory, first + 2, header + 0x1fff, 1, WRITE, 0);
    memory
        .write_obj(first, GuestAddress(AVAILABLE + 4 + u64::from(request) * 2))
        .unwrap();
}

#[test]
fn the_ring_base_is_given_only_once_every_request_taken_is_answered() {
    check_ring(&memfd(), || {});
}

fn check_ring(file: &File, before_kick: impl FnOnce()) {
    let region =
        MmapRegion::from_file(FileOffset::new(file.try_clone().unwrap(), 0), MEMORY).unwrap();
    let user = region.as_ptr() as u64;
    let memory =
        GuestMemoryMmap::from_regions(vec![GuestRegionMmap::new(region, GuestAddress(0)).unwrap()])
            .unwrap();

    let block = Arc::new(Gated::default());
    let mapped: Arc<super::Mapped> = Arc::default();
    let (ours, theirs) = UnixStream::pair().unwrap();
    let serving = std::thread::spawn({
        let block = block.clone();
        let mapped = mapped.clone();
        move || {
            serve(
                theirs,
                block,
                id("gated"),
                1,
                super::Around {
                    channel: &super::Channel::default(),
                    watcher: &watcher(),
                    volume: "gated",
                    mapped: &mapped,
                },
            )
        }
    });
    let mut frontend = Frontend::from_stream(ours, 1);
    frontend.set_owner().unwrap();
    let offered = frontend.get_features().unwrap();
    let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
    assert_eq!(offered & (VERSION_1 | protocol), VERSION_1 | protocol);
    frontend.set_features(VERSION_1 | protocol).unwrap();
    let features = frontend.get_protocol_features().unwrap();
    assert!(features.contains(VhostUserProtocolFeatures::CONFIG));
    frontend
        .set_protocol_features(VhostUserProtocolFeatures::CONFIG | VhostUserProtocolFeatures::MQ)
        .unwrap();
    let (_, config) = frontend
        .get_config(0, 8, VhostUserConfigFlags::WRITABLE, &[0; 8])
        .unwrap();
    assert_eq!(config.as_slice(), &((1u64 << 30) / 512).to_le_bytes());
    frontend
        .set_mem_table(&[VhostUserMemoryRegionInfo {
            guest_phys_addr: 0,
            memory_size: MEMORY as u64,
            userspace_addr: user,
            mmap_offset: 0,
            mmap_handle: file.as_raw_fd(),
        }])
        .unwrap();
    frontend.set_vring_num(0, SIZE).unwrap();
    frontend
        .set_vring_addr(
            0,
            &VringConfigData {
                queue_max_size: SIZE,
                queue_size: SIZE,
                flags: 0,
                desc_table_addr: user + TABLE,
                used_ring_addr: user + USED,
                avail_ring_addr: user + AVAILABLE,
                log_addr: None,
            },
        )
        .unwrap();
    frontend.set_vring_base(0, 0).unwrap();
    let call = EventFd::new(0).unwrap();
    let kick = EventFd::new(0).unwrap();
    frontend.set_vring_call(0, &call).unwrap();
    frontend.set_vring_kick(0, &kick).unwrap();
    frontend.set_vring_enable(0, true).unwrap();

    read_request(&memory, 0, 8);
    read_request(&memory, 1, 16);
    memory.write_obj(2u16, GuestAddress(AVAILABLE + 2)).unwrap();
    before_kick();
    kick.write(1).unwrap();
    while block.started.load(Ordering::SeqCst) < 2 {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(mapped.rings(), 1, "a queue that serves is counted");

    let (based, base) = channel();
    let stopping = std::thread::spawn(move || {
        let _ = based.send(frontend.get_vring_base(0));
        frontend
    });
    assert!(
        base.recv_timeout(Duration::from_millis(300)).is_err(),
        "the base is given while requests are in flight"
    );
    assert_eq!(memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(), 0);
    assert_eq!(
        mapped.rings(),
        1,
        "a queue whose requests are still in flight is counted as running"
    );
    block.open();
    assert_eq!(
        base.recv_timeout(Duration::from_secs(5)).unwrap().unwrap(),
        2
    );
    assert_eq!(mapped.rings(), 0, "a stopped queue is no longer counted");
    assert_eq!(memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(), 2);
    for request in 0..2u64 {
        let header = BUFFERS + request * 0x2000;
        assert_eq!(
            memory
                .read_obj::<u8>(GuestAddress(header + 0x1fff))
                .unwrap(),
            0
        );
        assert_eq!(
            memory
                .read_obj::<u8>(GuestAddress(header + 0x1000))
                .unwrap(),
            0x5a
        );
    }
    drop(stopping.join().unwrap());
    serving.join().unwrap().unwrap();
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn the_host_module_s_memory_is_served_and_what_the_server_writes_is_counted_as_written() {
    let control = Control::open().unwrap();
    let own = MemoryLayerName::try_from(format!("virtax-blk-{}", std::process::id())).unwrap();
    let region = control
        .create(Size(MEMORY as u64), &[], &own)
        .unwrap()
        .unwrap();
    let name = MemoryName::try_from(format!("virtax-blk-{}", std::process::id())).unwrap();
    control.map(&region.name, &name, Size(0)).unwrap().unwrap();
    let memory = virtax_host_module::Memory::take(&name).unwrap().unwrap();
    let size = Size(MEMORY as u64);
    check_ring(memory.file(), || {
        control.written(&region.name, size).unwrap().unwrap();
    });
    let written: Vec<(u64, u64)> = control
        .written(&region.name, size)
        .unwrap()
        .unwrap()
        .iter()
        .map(|run| (run.from.0, run.size.0))
        .collect();
    for page in [USED, BUFFERS + 0x1000, BUFFERS + 0x3000] {
        assert!(
            written
                .iter()
                .any(|(from, size)| *from <= page && page < from + size),
            "page {page:#x} is counted as written: {written:?}"
        );
    }
    drop(memory);
    control.remove(&region.name).unwrap().unwrap();
}

struct Growing(AtomicU64);

impl Block for Growing {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    fn read(&self, _: u64, into: &mut [u8]) -> std::io::Result<()> {
        into.fill(0);
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> std::io::Result<()> {
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capacity(frontend: &mut Frontend) -> u64 {
    let (_, config) = frontend
        .get_config(0, 8, VhostUserConfigFlags::WRITABLE, &[0; 8])
        .unwrap();
    u64::from_le_bytes(config.as_slice().try_into().unwrap())
}

#[test]
fn a_frontend_that_gave_a_channel_is_told_on_it_when_the_disk_grows_and_reads_the_new_size() {
    let block = Arc::new(Growing(AtomicU64::new(1 << 30)));
    let told = Arc::new(super::Channel::default());
    assert!(!told.config_changed().unwrap());
    let (ours, theirs) = UnixStream::pair().unwrap();
    let serving = std::thread::spawn({
        let (block, told) = (block.clone(), told.clone());
        move || {
            serve(
                theirs,
                block,
                id("growing"),
                1,
                super::Around {
                    channel: &told,
                    watcher: &watcher(),
                    volume: "growing",
                    mapped: &Arc::default(),
                },
            )
        }
    });
    let mut frontend = Frontend::from_stream(ours, 1);
    frontend.set_owner().unwrap();
    frontend.get_features().unwrap();
    let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
    frontend.set_features(VERSION_1 | protocol).unwrap();
    let offered = frontend.get_protocol_features().unwrap();
    assert!(offered.contains(VhostUserProtocolFeatures::BACKEND_REQ));
    frontend
        .set_protocol_features(
            VhostUserProtocolFeatures::CONFIG
                | VhostUserProtocolFeatures::BACKEND_REQ
                | VhostUserProtocolFeatures::REPLY_ACK,
        )
        .unwrap();
    let (mut listening, given) = UnixStream::pair().unwrap();
    frontend.set_backend_request_fd(&given).unwrap();
    assert_eq!(capacity(&mut frontend), (1 << 30) / 512);

    block.0.store(3 << 30, Ordering::Release);
    assert!(told.config_changed().unwrap());
    let mut message = [0u8; 12];
    listening.read_exact(&mut message).unwrap();
    assert_eq!(u32::from_le_bytes(message[..4].try_into().unwrap()), 2);
    assert_eq!(u32::from_le_bytes(message[8..].try_into().unwrap()), 0);
    assert_eq!(capacity(&mut frontend), (3 << 30) / 512);

    drop(frontend);
    serving.join().unwrap().unwrap();
}

struct Plenty;

impl super::Room for Plenty {
    fn free(&self) -> std::io::Result<super::Free> {
        Ok(super::Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

fn watcher() -> Arc<super::Watcher> {
    super::Watcher::start(Arc::new(Plenty), super::BUDGET).unwrap()
}

struct Space(AtomicU64);

impl super::Room for Space {
    fn free(&self) -> std::io::Result<super::Free> {
        Ok(super::Free {
            free: self.0.load(Ordering::SeqCst),
            total: 1 << 40,
        })
    }
}

#[derive(Default)]
struct Recorded {
    done: Mutex<Vec<String>>,
    unpushed: AtomicU64,
}

impl Recorded {
    fn done(&self) -> Vec<String> {
        self.done.lock().unwrap().clone()
    }
}

impl Block for Recorded {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        1 << 30
    }

    fn read(&self, _: u64, into: &mut [u8]) -> std::io::Result<()> {
        into.fill(0x5a);
        Ok(())
    }

    fn write(&self, at: u64, _: &[u8]) -> std::io::Result<()> {
        self.done.lock().unwrap().push(format!("write {at}"));
        Ok(())
    }

    fn write_zeroes(&self, at: u64, _: u64) -> std::io::Result<()> {
        self.done.lock().unwrap().push(format!("zeroes {at}"));
        Ok(())
    }

    fn discard(&self, at: u64, _: u64) -> std::io::Result<()> {
        self.done.lock().unwrap().push(format!("discard {at}"));
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        self.done.lock().unwrap().push("flush".into());
        Ok(())
    }

    fn unpushed(&self) -> u64 {
        self.unpushed.load(Ordering::SeqCst)
    }
}

struct Ring {
    frontend: Frontend,
    memory: GuestMemoryMmap,
    kick: EventFd,
    _call: EventFd,
    _file: File,
    serving: std::thread::JoinHandle<std::io::Result<()>>,
}

fn ring<B: Block>(block: Arc<B>, watcher: Arc<super::Watcher>) -> Ring {
    ring_with(block, watcher, c"virtax-ring", Arc::default())
}

fn ring_with<B: Block>(
    block: Arc<B>,
    watcher: Arc<super::Watcher>,
    name: &std::ffi::CStr,
    mapped: Arc<super::Mapped>,
) -> Ring {
    let file = memfd_named(name);
    let region =
        MmapRegion::from_file(FileOffset::new(file.try_clone().unwrap(), 0), MEMORY).unwrap();
    let user = region.as_ptr() as u64;
    let memory =
        GuestMemoryMmap::from_regions(vec![GuestRegionMmap::new(region, GuestAddress(0)).unwrap()])
            .unwrap();
    let (ours, theirs) = UnixStream::pair().unwrap();
    let serving = std::thread::spawn(move || {
        serve(
            theirs,
            block,
            id("held"),
            1,
            super::Around {
                channel: &super::Channel::default(),
                watcher: &watcher,
                volume: "held",
                mapped: &mapped,
            },
        )
    });
    let mut frontend = Frontend::from_stream(ours, 1);
    frontend.set_owner().unwrap();
    frontend.get_features().unwrap();
    let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
    frontend.set_features(VERSION_1 | protocol).unwrap();
    frontend.get_protocol_features().unwrap();
    frontend
        .set_protocol_features(VhostUserProtocolFeatures::CONFIG | VhostUserProtocolFeatures::MQ)
        .unwrap();
    frontend
        .set_mem_table(&[VhostUserMemoryRegionInfo {
            guest_phys_addr: 0,
            memory_size: MEMORY as u64,
            userspace_addr: user,
            mmap_offset: 0,
            mmap_handle: file.as_raw_fd(),
        }])
        .unwrap();
    frontend.set_vring_num(0, SIZE).unwrap();
    frontend
        .set_vring_addr(
            0,
            &VringConfigData {
                queue_max_size: SIZE,
                queue_size: SIZE,
                flags: 0,
                desc_table_addr: user + TABLE,
                used_ring_addr: user + USED,
                avail_ring_addr: user + AVAILABLE,
                log_addr: None,
            },
        )
        .unwrap();
    frontend.set_vring_base(0, 0).unwrap();
    let call = EventFd::new(0).unwrap();
    let kick = EventFd::new(0).unwrap();
    frontend.set_vring_call(0, &call).unwrap();
    frontend.set_vring_kick(0, &kick).unwrap();
    frontend.set_vring_enable(0, true).unwrap();
    Ring {
        frontend,
        memory,
        kick,
        _call: call,
        _file: file,
        serving,
    }
}

const OUT: u32 = 1;
const FLUSH: u32 = 4;

impl Ring {
    fn header(&self, request: u16) -> u64 {
        BUFFERS + u64::from(request) * 0x2000
    }

    fn change(&self, request: u16, kind: u32, sector: u64) {
        let memory = &self.memory;
        let first = request * 3;
        let header = self.header(request);
        memory.write_obj(kind, GuestAddress(header)).unwrap();
        memory.write_obj(sector, GuestAddress(header + 8)).unwrap();
        memory
            .write_obj(0xffu8, GuestAddress(header + 0x1fff))
            .unwrap();
        match kind {
            OUT => {
                descriptor(memory, first, header, 16, NEXT, first + 1);
                descriptor(memory, first + 1, header + 0x1000, 4096, NEXT, first + 2);
                descriptor(memory, first + 2, header + 0x1fff, 1, WRITE, 0);
            }
            _ => {
                descriptor(memory, first, header, 16, NEXT, first + 2);
                descriptor(memory, first + 2, header + 0x1fff, 1, WRITE, 0);
            }
        }
        memory
            .write_obj(first, GuestAddress(AVAILABLE + 4 + u64::from(request) * 2))
            .unwrap();
    }

    fn submit(&self, count: u16) {
        self.memory
            .write_obj(count, GuestAddress(AVAILABLE + 2))
            .unwrap();
        self.kick.write(1).unwrap();
    }

    fn answered(&self) -> u16 {
        self.memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap()
    }

    fn status(&self, request: u16) -> u8 {
        self.memory
            .read_obj::<u8>(GuestAddress(self.header(request) + 0x1fff))
            .unwrap()
    }

    fn until_answered(&self, count: u16, within: Duration) {
        let started = std::time::Instant::now();
        while self.answered() < count {
            assert!(
                started.elapsed() < within,
                "{} of {count} requests answered",
                self.answered()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

const ROOM: Duration = Duration::from_millis(300);

#[test]
fn writes_wait_unfailed_while_reads_go_on_and_complete_in_order_once_there_is_room() {
    let block = Arc::new(Recorded::default());
    block.unpushed.store(2 << 20, Ordering::SeqCst);
    let ring = ring(
        block.clone(),
        super::Watcher::start(Arc::new(Plenty), 1 << 20).unwrap(),
    );
    std::thread::sleep(ROOM);
    ring.change(0, OUT, 8);
    read_request(&ring.memory, 1, 16);
    ring.change(2, FLUSH, 0);
    ring.change(3, OUT, 24);
    ring.submit(4);
    ring.until_answered(1, Duration::from_secs(2));
    assert_eq!(ring.status(1), 0, "the read is answered");
    std::thread::sleep(ROOM);
    assert_eq!(
        ring.answered(),
        1,
        "only the read is answered while writes wait"
    );
    for request in [0, 2, 3] {
        assert_eq!(
            ring.status(request),
            0xff,
            "request {request} is left as it was"
        );
    }
    assert!(
        block.done().is_empty(),
        "nothing is written: {:?}",
        block.done()
    );

    block.unpushed.store(0, Ordering::SeqCst);
    ring.until_answered(4, Duration::from_secs(3));
    for request in [0, 2, 3] {
        assert_eq!(
            ring.status(request),
            0,
            "request {request} is done, not failed"
        );
    }
    let done = block.done();
    let first = done.iter().position(|seen| seen == "write 4096").unwrap();
    let flush = done.iter().position(|seen| seen == "flush").unwrap();
    assert!(
        first < flush,
        "the flush waits behind the write before it: {done:?}"
    );
    assert!(done.contains(&"write 12288".to_owned()), "{done:?}");
    drop(ring.frontend);
    ring.serving.join().unwrap().unwrap();
}

#[test]
fn writes_wait_while_the_worker_s_disk_is_short_of_room_and_go_on_once_it_is_not() {
    let space = Arc::new(Space(AtomicU64::new(1 << 30)));
    let block = Arc::new(Recorded::default());
    let ring = ring(
        block.clone(),
        super::Watcher::start(space.clone(), super::BUDGET).unwrap(),
    );
    std::thread::sleep(ROOM);
    ring.change(0, OUT, 8);
    ring.submit(1);
    std::thread::sleep(ROOM);
    assert_eq!(ring.answered(), 0);
    space.0.store(100 << 30, Ordering::SeqCst);
    ring.until_answered(1, Duration::from_secs(2));
    assert_eq!(ring.status(0), 0);
    assert_eq!(block.done(), ["write 4096"]);
    drop(ring.frontend);
    ring.serving.join().unwrap().unwrap();
}

#[test]
fn a_disk_whose_writes_wait_holds_up_no_other_disk() {
    let watcher = super::Watcher::start(Arc::new(Plenty), 1 << 20).unwrap();
    let full = Arc::new(Recorded::default());
    full.unpushed.store(2 << 20, Ordering::SeqCst);
    let other = Arc::new(Recorded::default());
    let waiting = ring(full.clone(), watcher.clone());
    let going = ring(other.clone(), watcher);
    std::thread::sleep(ROOM);
    waiting.change(0, OUT, 8);
    waiting.submit(1);
    going.change(0, OUT, 8);
    going.change(1, FLUSH, 0);
    going.submit(2);
    going.until_answered(2, Duration::from_secs(1));
    assert_eq!(going.status(0), 0);
    assert_eq!(going.status(1), 0);
    assert_eq!(waiting.answered(), 0);
    assert!(full.done().is_empty());
    for ring in [waiting, going] {
        drop(ring.frontend);
        ring.serving.join().unwrap().unwrap();
    }
}

#[test]
fn a_disk_whose_vmm_is_gone_with_writes_waiting_ends_without_touching_the_machine_s_memory() {
    let block = Arc::new(Recorded::default());
    block.unpushed.store(2 << 20, Ordering::SeqCst);
    let ring = ring(
        block.clone(),
        super::Watcher::start(Arc::new(Plenty), 1 << 20).unwrap(),
    );
    std::thread::sleep(ROOM);
    ring.change(0, OUT, 8);
    ring.change(1, FLUSH, 0);
    ring.submit(2);
    std::thread::sleep(ROOM);
    let (ended, end) = channel();
    let Ring {
        frontend,
        serving,
        memory,
        ..
    } = ring;
    drop(frontend);
    std::thread::spawn(move || {
        let _ = ended.send(serving.join().unwrap());
    });
    end.recv_timeout(Duration::from_secs(2))
        .expect("serving ends though writes wait")
        .unwrap();
    assert_eq!(memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(), 0);
    for request in 0..2u64 {
        assert_eq!(
            memory
                .read_obj::<u8>(GuestAddress(BUFFERS + request * 0x2000 + 0x1fff))
                .unwrap(),
            0xff
        );
    }
    assert!(block.done().is_empty());
}

#[test]
fn a_vmm_that_stops_the_queues_to_save_or_stop_its_machine_gets_every_waiting_write_done() {
    let block = Arc::new(Recorded::default());
    block.unpushed.store(2 << 20, Ordering::SeqCst);
    let ring = ring(
        block.clone(),
        super::Watcher::start(Arc::new(Plenty), 1 << 20).unwrap(),
    );
    std::thread::sleep(ROOM);
    ring.change(0, OUT, 8);
    ring.change(1, FLUSH, 0);
    ring.change(2, OUT, 24);
    ring.submit(3);
    std::thread::sleep(ROOM);
    assert_eq!(ring.answered(), 0);
    let Ring {
        frontend,
        serving,
        memory,
        ..
    } = ring;
    let (based, base) = channel();
    let stopping = std::thread::spawn(move || {
        let _ = based.send(frontend.get_vring_base(0));
        frontend
    });
    assert_eq!(
        base.recv_timeout(Duration::from_secs(5))
            .expect("the base is given though the disk is still short of room")
            .unwrap(),
        3
    );
    assert_eq!(memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(), 3);
    for request in 0..3u64 {
        assert_eq!(
            memory
                .read_obj::<u8>(GuestAddress(BUFFERS + request * 0x2000 + 0x1fff))
                .unwrap(),
            0
        );
    }
    let done = block.done();
    let first = done.iter().position(|seen| seen == "write 4096").unwrap();
    let flush = done.iter().position(|seen| seen == "flush").unwrap();
    assert!(
        first < flush,
        "the flush waits behind the write before it: {done:?}"
    );
    assert!(done.contains(&"write 12288".to_owned()), "{done:?}");
    drop(stopping.join().unwrap());
    serving.join().unwrap().unwrap();
}

fn seen(name: &str) -> (usize, usize) {
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let mapped = maps.lines().filter(|line| line.contains(name)).count();
    let open = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|entry| std::fs::read_link(entry.path()).ok())
        .filter(|target| target.to_string_lossy().contains(name))
        .count();
    (mapped, open)
}

fn until_seen(name: &str, wanted: (usize, usize), within: Duration) {
    let started = std::time::Instant::now();
    while seen(name) != wanted {
        assert!(
            started.elapsed() < within,
            "{name} is mapped and open {:?} times, not {wanted:?}",
            seen(name)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn stuck(name: &std::ffi::CStr) -> (Ring, Arc<Gated>, Arc<super::Mapped>, (usize, usize)) {
    stuck_as(name, false)
}

/// As [`stuck`], the request stuck in the disk a write when `write`.
fn stuck_as(
    name: &std::ffi::CStr,
    write: bool,
) -> (Ring, Arc<Gated>, Arc<super::Mapped>, (usize, usize)) {
    let block = Arc::new(Gated::default());
    let mapped = Arc::new(super::Mapped::default());
    let ring = ring_with(block.clone(), watcher(), name, mapped.clone());
    match write {
        true => ring.change(0, OUT, 8),
        false => read_request(&ring.memory, 0, 8),
    }
    ring.submit(1);
    while block.started.load(Ordering::SeqCst) < 1 {
        std::thread::sleep(Duration::from_millis(5));
    }
    let before = seen(&format!("memfd:{}", name.to_str().unwrap()));
    assert_eq!(
        before,
        (2, 3),
        "the test and the server each map the memory"
    );
    (ring, block, mapped, before)
}

#[test]
fn a_vmm_gone_with_a_request_stuck_in_flight_has_its_machine_s_memory_let_go_at_once() {
    let (ring, block, _, (mapped, open)) = stuck(c"virtax-gone");
    let Ring {
        frontend,
        serving,
        memory,
        ..
    } = ring;
    drop(frontend);
    until_seen(
        "memfd:virtax-gone",
        (mapped - 1, open - 1),
        Duration::from_secs(2),
    );
    assert!(!serving.is_finished(), "the request is still in flight");
    block.open();
    serving.join().unwrap().unwrap();
    assert_eq!(memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(), 0);
    assert_eq!(
        memory
            .read_obj::<u8>(GuestAddress(BUFFERS + 0x1000))
            .unwrap(),
        0,
        "what the stuck request read went to memory of the server's own"
    );
}

/// As a stuck read, a write stuck in the disk (waiting for room, or behind
/// the log's bound) holds nothing of the machine's memory: it is let go at
/// once when the vmm goes.
#[test]
fn a_vmm_gone_with_a_write_stuck_in_flight_has_its_machine_s_memory_let_go_at_once() {
    let (ring, block, _, (mapped, open)) = stuck_as(c"virtax-write-stuck", true);
    let Ring {
        frontend, serving, ..
    } = ring;
    drop(frontend);
    until_seen(
        "memfd:virtax-write-stuck",
        (mapped - 1, open - 1),
        Duration::from_secs(2),
    );
    assert!(!serving.is_finished(), "the write is still in flight");
    block.open();
    serving.join().unwrap().unwrap();
}

#[test]
fn a_vmm_seen_gone_before_its_connection_ends_has_its_machine_s_memory_let_go_at_once() {
    let (ring, block, mapped_memory, (mapped, open)) = stuck(c"virtax-seen-gone");
    mapped_memory.let_go();
    until_seen(
        "memfd:virtax-seen-gone",
        (mapped - 1, open - 1),
        Duration::from_millis(500),
    );
    block.open();
    drop(ring.frontend);
    ring.serving.join().unwrap().unwrap();
}

#[path = "broken.rs"]
mod broken;

/// A write kicked as the vmm takes the ring's base for a save, while the
/// worker's disk is short of room: taken after the gate was forced, it is
/// sent all the same once the queue stops taking, so the base is answered,
/// the write in it, rather than the save waiting for room.
#[test]
fn a_write_taken_as_the_base_is_asked_is_answered_though_the_disk_is_short() {
    let mut taken = 0;
    for round in 0..60u32 {
        let space = Arc::new(Space(AtomicU64::new(1 << 30)));
        let block = Arc::new(Recorded::default());
        let mut ring = ring(
            block.clone(),
            super::Watcher::start(space, super::BUDGET).unwrap(),
        );
        std::thread::sleep(ROOM);
        ring.change(0, OUT, 8);
        let (based, base) = channel();
        let frontend = ring.frontend;
        let stopping = std::thread::spawn(move || {
            let _ = based.send(frontend.get_vring_base(0));
            frontend
        });
        // Kicked while the base is being asked: some rounds it is taken
        // before the gate is forced, some after.
        std::thread::sleep(Duration::from_micros(u64::from(round % 10) * 20));
        ring.memory
            .write_obj(1u16, GuestAddress(AVAILABLE + 2))
            .unwrap();
        ring.kick.write(1).unwrap();
        let answered = base.recv_timeout(Duration::from_secs(5));
        assert!(
            answered.is_ok(),
            "round {round}: the base is answered, the write in it or not, not held for room"
        );
        ring.frontend = stopping.join().unwrap();
        match answered {
            Ok(Ok(1)) => {
                assert_eq!(ring.status(0), 0, "round {round}");
                assert_eq!(block.done(), ["write 4096"], "round {round}");
                taken += 1;
            }
            Ok(Ok(0)) => assert!(block.done().is_empty(), "round {round}"),
            other => {
                panic!("round {round}: the base is answered, the write in it or not: {other:?}")
            }
        }
        drop(ring.frontend);
        ring.serving.join().unwrap().unwrap();
    }
    assert!(
        taken > 0,
        "some rounds took the write before the queue stopped"
    );
}

/// A request at the gate that says what became of it.
struct Told {
    name: &'static str,
    told: Arc<Mutex<Vec<String>>>,
}

impl super::room::Waiting for Told {
    fn flush(&self) -> bool {
        false
    }

    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>) {
        self.told
            .lock()
            .unwrap()
            .push(format!("{} carried out", self.name));
        done();
    }

    fn drop_unanswered(self: Box<Self>) {
        self.told
            .lock()
            .unwrap()
            .push(format!("{} dropped", self.name));
    }
}

/// A session's end abandons its gate while the disk is short of room: what
/// is held then, and what comes to the gate after, is dropped unanswered,
/// and a force after it carries out nothing, as the machine's memory is no
/// longer mapped. A gate not abandoned carries out what it holds when forced.
#[test]
fn an_abandoned_gate_carries_out_nothing_held_even_when_forced() {
    let short =
        super::Watcher::start(Arc::new(Space(AtomicU64::new(1 << 30))), super::BUDGET).unwrap();
    let told = Arc::new(Mutex::new(Vec::new()));
    let request = |name| {
        Box::new(Told {
            name,
            told: told.clone(),
        }) as Box<dyn super::room::Waiting>
    };
    let saved = short.gate("saved".into(), || 0);
    let ended = short.gate("ended".into(), || 0);
    std::thread::sleep(ROOM);
    assert!(saved.admit(request("saved")).is_none(), "held while short");
    assert!(ended.admit(request("held")).is_none(), "held while short");
    ended.abandon();
    assert!(ended.admit(request("late")).is_none());
    ended.force();
    saved.force();
    assert_eq!(
        *told.lock().unwrap(),
        ["held dropped", "late dropped", "saved carried out"]
    );
}

/// A disk whose writes wait at a gate, then keep a copy of the bytes they
/// were given: a copy taken late, as a write carried out after its session's
/// memory may have been let go.
#[derive(Default)]
struct LateCopy {
    open: Mutex<bool>,
    opened: Condvar,
    started: AtomicUsize,
    copied: Mutex<Vec<Vec<u8>>>,
}

impl Block for LateCopy {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        1 << 30
    }

    fn read(&self, _: u64, into: &mut [u8]) -> std::io::Result<()> {
        into.fill(0);
        Ok(())
    }

    fn write(&self, _: u64, data: &[u8]) -> std::io::Result<()> {
        self.started.fetch_add(1, Ordering::SeqCst);
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.opened.wait(open).unwrap();
        }
        drop(open);
        self.copied.lock().unwrap().push(data.to_vec());
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A vmm that goes while one of its machine's writes is being carried out:
/// the disk is given the machine's bytes whole, never the zeroes the storage
/// server's own memory holds once the machine's is let go.
#[test]
fn a_write_carried_out_as_its_session_ends_writes_the_machines_bytes() {
    let block = Arc::new(LateCopy::default());
    let ring = ring(block.clone(), watcher());
    std::thread::sleep(ROOM);
    ring.memory
        .write_slice(&[0x5a; 4096], GuestAddress(ring.header(0) + 0x1000))
        .unwrap();
    ring.change(0, OUT, 8);
    ring.submit(1);
    while block.started.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let Ring {
        frontend, serving, ..
    } = ring;
    drop(frontend);
    std::thread::sleep(Duration::from_millis(100));
    *block.open.lock().unwrap() = true;
    block.opened.notify_all();
    serving.join().unwrap().unwrap();
    let copied = block.copied.lock().unwrap();
    assert_eq!(copied.len(), 1);
    assert!(
        // The ring's status byte is the data's last: the bytes before it.
        copied[0][..4095].iter().all(|byte| *byte == 0x5a),
        "the disk was given the machine's bytes, not zeroes: {:?}",
        &copied[0][..8]
    );
}

/// A session of a volume that ends while one of its writes, copied, waits in
/// the disk: the volume's next session starts its rings only once that write
/// has reached the disk, so it can never land after the new session's.
#[test]
fn a_new_session_starts_only_once_the_writes_of_the_one_before_have_landed() {
    let landing = Arc::new(super::Landing::default());
    let block = Arc::new(Gated::default());
    let first = ring_with(
        block.clone(),
        watcher(),
        c"virtax-landing-first",
        Arc::new(super::Mapped::of_volume(landing.clone())),
    );
    first.change(0, OUT, 8);
    first.submit(1);
    while block.started.load(Ordering::SeqCst) < 1 {
        std::thread::sleep(Duration::from_millis(5));
    }
    let Ring {
        frontend, serving, ..
    } = first;
    drop(frontend);
    let (started, start) = channel();
    let second = std::thread::spawn({
        let block = block.clone();
        move || {
            let ring = ring_with(
                block,
                watcher(),
                c"virtax-landing-second",
                Arc::new(super::Mapped::of_volume(landing)),
            );
            // A message answered only once the server has handled every one
            // before it, the ring's start among them.
            ring.frontend.get_features().unwrap();
            let _ = started.send(());
            ring
        }
    });
    assert!(
        start.recv_timeout(Duration::from_millis(500)).is_err(),
        "the new session's ring waits for the write of the one before"
    );
    block.open();
    start
        .recv_timeout(Duration::from_secs(5))
        .expect("the new session's ring starts once the write has landed");
    serving.join().unwrap().unwrap();
    let second = second.join().unwrap();
    drop(second.frontend);
    second.serving.join().unwrap().unwrap();
}

/// A new session of a volume waiting for a write of the one before that
/// never reaches the disk ends when the session is ended: its serve returns,
/// its rings never started, while the write is still held.
#[test]
fn a_session_waiting_for_the_writes_before_it_ends_when_it_is_ended() {
    let landing = Arc::new(super::Landing::default());
    let block = Arc::new(Gated::default());
    let first = ring_with(
        block.clone(),
        watcher(),
        c"virtax-landing-held",
        Arc::new(super::Mapped::of_volume(landing.clone())),
    );
    first.change(0, OUT, 8);
    first.submit(1);
    while block.started.load(Ordering::SeqCst) < 1 {
        std::thread::sleep(Duration::from_millis(5));
    }
    let Ring {
        frontend, serving, ..
    } = first;
    drop(frontend);
    let mapped = Arc::new(super::Mapped::of_volume(landing));
    let (started, start) = channel();
    let second = std::thread::spawn({
        let (block, mapped) = (block.clone(), mapped.clone());
        move || {
            let ring = ring_with(block, watcher(), c"virtax-landing-ended", mapped);
            let _ = ring.frontend.get_features();
            let _ = started.send(());
            ring
        }
    });
    assert!(
        start.recv_timeout(Duration::from_millis(300)).is_err(),
        "it waits"
    );
    mapped.let_go();
    start
        .recv_timeout(Duration::from_secs(5))
        .expect("its end ends the wait");
    let second = second.join().unwrap();
    assert_eq!(mapped.rings(), 0, "no ring of it started");
    drop(second.frontend);
    // Its serve returns, whatever it says of the session.
    let _ = second.serving.join().unwrap();
    assert_eq!(
        block.started.load(Ordering::SeqCst),
        1,
        "the held write is still held"
    );
    block.open();
    serving.join().unwrap().unwrap();
}

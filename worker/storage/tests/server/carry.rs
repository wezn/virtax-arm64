//! A machine saved while many of its writes are in flight and carried on by
//! another vmm over the same memory, again and again: every write the
//! machine handed over is answered once, done, in the session that took it,
//! and the ring's base each save is answered says so.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;

use vhost::vhost_user::message::VhostUserProtocolFeatures;
use vhost::vhost_user::{Frontend, VhostUserFrontend};
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use vm_memory::mmap::MmapRegion;
use vm_memory::{Bytes as _, FileOffset, GuestAddress, GuestMemoryMmap, GuestRegionMmap};
use vmm_sys_util::eventfd::EventFd;

use super::*;

const MEMORY: usize = 1 << 20;
/// Room in the ring for every request at once: three descriptors each.
const SIZE: u16 = 64;
/// How many writes the machine keeps in flight.
const DEPTH: u16 = 16;
const TABLE: u64 = 0x0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const BUFFERS: u64 = 0x10000;
const NEXT: u16 = 1;
const WRITE: u16 = 2;
const VERSION_1: u64 = 1 << 32;
const OUT: u32 = 1;

fn memfd() -> File {
    // SAFETY: memfd_create takes a nul-terminated name and flags and returns a new descriptor.
    let fd = unsafe { libc::memfd_create(c"virtax-carry".as_ptr(), 0) };
    assert!(fd >= 0);
    // SAFETY: the descriptor was just created and nothing else owns it.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(MEMORY as u64).expect("the memory is sized");
    file
}

/// The machine: its memory, which every vmm of it maps, and what it keeps
/// of its own ring, as a driver does.
struct Machine {
    file: File,
    memory: GuestMemoryMmap,
    user: u64,
    /// The next available index it gives, and the used index it has read to.
    available: u16,
    used: u16,
    /// The requests in flight, by their chain's head: which write it is, or
    /// none for a read.
    in_flight: BTreeMap<u16, Option<u64>>,
    free: Vec<u16>,
    /// Every write answered, counted by which it is.
    answered: BTreeMap<u64, u32>,
    next_write: u64,
    /// The region of what is in flight its vmm asked the storage server for
    /// on its device's first start, given to every session after.
    region: Option<(vhost::vhost_user::message::VhostUserInflight, File)>,
}

impl Machine {
    fn new() -> Self {
        let file = memfd();
        let region = MmapRegion::from_file(
            FileOffset::new(file.try_clone().expect("a copy"), 0),
            MEMORY,
        )
        .expect("mapped");
        let user = region.as_ptr() as u64;
        let memory = GuestMemoryMmap::from_regions(vec![
            GuestRegionMmap::new(region, GuestAddress(0)).expect("a region"),
        ])
        .expect("the memory");
        Self {
            file,
            memory,
            user,
            available: 0,
            used: 0,
            in_flight: BTreeMap::new(),
            free: (0..DEPTH).map(|slot| slot * 3).collect(),
            answered: BTreeMap::new(),
            next_write: 0,
            region: None,
        }
    }

    fn descriptor(&self, index: u16, at: u64, len: u32, flags: u16, next: u16) {
        let base = TABLE + u64::from(index) * 16;
        let memory = &self.memory;
        memory.write_obj(at, GuestAddress(base)).expect("written");
        memory
            .write_obj(len, GuestAddress(base + 8))
            .expect("written");
        memory
            .write_obj(flags, GuestAddress(base + 12))
            .expect("written");
        memory
            .write_obj(next, GuestAddress(base + 14))
            .expect("written");
    }

    /// Hands over writes until `DEPTH` are in flight; whether any was.
    fn hand_over(&mut self) -> bool {
        let mut any = false;
        while let Some(head) = self.free.pop() {
            let write = self.next_write;
            self.next_write += 1;
            let header = BUFFERS + u64::from(head / 3) * 0x2000;
            let memory = &self.memory;
            memory
                .write_obj(OUT, GuestAddress(header))
                .expect("written");
            memory
                .write_obj(0u32, GuestAddress(header + 4))
                .expect("written");
            memory
                .write_obj((write % 512) * 8, GuestAddress(header + 8))
                .expect("written");
            memory
                .write_slice(&[(write % 251) as u8; 4096], GuestAddress(header + 0x1000))
                .expect("written");
            memory
                .write_obj(0xffu8, GuestAddress(header + 16))
                .expect("written");
            self.descriptor(head, header, 16, NEXT, head + 1);
            self.descriptor(head + 1, header + 0x1000, 4096, NEXT, head + 2);
            self.descriptor(head + 2, header + 16, 1, WRITE, 0);
            self.memory
                .write_obj(
                    head,
                    GuestAddress(AVAILABLE + 4 + u64::from(self.available % SIZE) * 2),
                )
                .expect("written");
            self.available = self.available.wrapping_add(1);
            self.memory
                .write_obj(self.available, GuestAddress(AVAILABLE + 2))
                .expect("written");
            self.in_flight.insert(head, Some(write));
            any = true;
        }
        any
    }

    /// What the machine holds at `sector`, read through `vmm` alone, with
    /// nothing else in flight.
    fn read_back(&mut self, vmm: &Vmm, sector: u64) -> Vec<u8> {
        assert!(self.in_flight.is_empty());
        let head = self.free.pop().expect("a free slot");
        let header = BUFFERS + u64::from(head / 3) * 0x2000;
        let memory = &self.memory;
        memory
            .write_obj(0u32, GuestAddress(header))
            .expect("written");
        memory
            .write_obj(0u32, GuestAddress(header + 4))
            .expect("written");
        memory
            .write_obj(sector, GuestAddress(header + 8))
            .expect("written");
        memory
            .write_obj(0xffu8, GuestAddress(header + 16))
            .expect("written");
        self.descriptor(head, header, 16, NEXT, head + 1);
        self.descriptor(head + 1, header + 0x1000, 4096, NEXT | WRITE, head + 2);
        self.descriptor(head + 2, header + 16, 1, WRITE, 0);
        self.memory
            .write_obj(
                head,
                GuestAddress(AVAILABLE + 4 + u64::from(self.available % SIZE) * 2),
            )
            .expect("written");
        self.available = self.available.wrapping_add(1);
        self.memory
            .write_obj(self.available, GuestAddress(AVAILABLE + 2))
            .expect("written");
        self.in_flight.insert(head, None);
        vmm.kick.write(1).expect("kicked");
        let asked = std::time::Instant::now();
        while !self.in_flight.is_empty() {
            assert!(asked.elapsed() < PATIENCE, "a read is answered");
            std::thread::sleep(Duration::from_micros(100));
            self.reap();
        }
        let mut bytes = vec![0u8; 4096];
        self.memory
            .read_slice(&mut bytes, GuestAddress(header + 0x1000))
            .expect("read");
        bytes
    }

    /// What `sector` holds once every write handed over is written: the
    /// bytes of the last write to it, or zeroes.
    fn expected(&self, sector: u64) -> Vec<u8> {
        let slot = sector / 8;
        (0..self.next_write)
            .rev()
            .find(|write| write % 512 == slot)
            .map_or(vec![0; 4096], |write| vec![(write % 251) as u8; 4096])
    }

    /// Reads what the used ring has answered since it last looked.
    fn reap(&mut self) {
        let used: u16 = self.memory.read_obj(GuestAddress(USED + 2)).expect("read");
        while self.used != used {
            let entry = USED + 4 + u64::from(self.used % SIZE) * 8;
            let head: u32 = self.memory.read_obj(GuestAddress(entry)).expect("read");
            let head = u16::try_from(head).expect("a head");
            let write = self
                .in_flight
                .remove(&head)
                .unwrap_or_else(|| panic!("an answer for head {head}, which is not in flight"));
            let header = BUFFERS + u64::from(head / 3) * 0x2000;
            let status: u8 = self
                .memory
                .read_obj(GuestAddress(header + 16))
                .expect("read");
            assert_eq!(status, 0, "request {write:?} is answered done");
            if let Some(write) = write {
                *self.answered.entry(write).or_default() += 1;
            }
            self.free.push(head);
            self.used = self.used.wrapping_add(1);
        }
    }
}

/// A vmm of the machine: a vhost-user session of its disk, its ring set up
/// from `base`.
struct Vmm {
    frontend: Frontend,
    kick: EventFd,
    _call: EventFd,
}

impl Vmm {
    /// A session that keeps track of what is in flight, as the vmm does: the
    /// region asked for on the device's first start, and given, before the
    /// features, the memory and any ring, on every start.
    fn connect(socket: &Path, machine: &mut Machine, base: u16) -> Self {
        let mut frontend =
            Frontend::from_stream(UnixStream::connect(socket).expect("connected"), 1);
        frontend.set_owner().expect("owned");
        let protocol = vhost::vhost_user::VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();
        frontend.get_features().expect("features offered");
        frontend
            .set_features(VERSION_1 | protocol)
            .expect("features");
        let offered = frontend.get_protocol_features().expect("protocol features");
        assert!(offered.contains(VhostUserProtocolFeatures::INFLIGHT_SHMFD));
        frontend
            .set_protocol_features(
                VhostUserProtocolFeatures::CONFIG
                    | VhostUserProtocolFeatures::MQ
                    | VhostUserProtocolFeatures::INFLIGHT_SHMFD,
            )
            .expect("protocol features set");
        if machine.region.is_none() {
            let (given, file) = frontend
                .get_inflight_fd(&vhost::vhost_user::message::VhostUserInflight {
                    mmap_size: 0,
                    mmap_offset: 0,
                    num_queues: 1,
                    queue_size: SIZE,
                })
                .expect("a region of what is in flight");
            machine.region = Some((given, file));
        }
        let (given, file) = machine.region.as_ref().expect("a region");
        frontend
            .set_inflight_fd(given, file.as_raw_fd())
            .expect("the region is taken");
        frontend
            .set_mem_table(&[VhostUserMemoryRegionInfo {
                guest_phys_addr: 0,
                memory_size: MEMORY as u64,
                userspace_addr: machine.user,
                mmap_offset: 0,
                mmap_handle: machine.file.as_raw_fd(),
            }])
            .expect("the memory table");
        frontend.set_vring_num(0, SIZE).expect("the ring's size");
        frontend
            .set_vring_addr(
                0,
                &VringConfigData {
                    queue_max_size: SIZE,
                    queue_size: SIZE,
                    flags: 0,
                    desc_table_addr: machine.user + TABLE,
                    used_ring_addr: machine.user + USED,
                    avail_ring_addr: machine.user + AVAILABLE,
                    log_addr: None,
                },
            )
            .expect("the ring");
        frontend.set_vring_base(0, base).expect("the base");
        let call = EventFd::new(libc::EFD_NONBLOCK).expect("an eventfd");
        let kick = EventFd::new(0).expect("an eventfd");
        frontend.set_vring_call(0, &call).expect("call");
        frontend.set_vring_kick(0, &kick).expect("kick");
        frontend.set_vring_enable(0, true).expect("enabled");
        Self {
            frontend,
            kick,
            _call: call,
        }
    }

    /// Takes the ring's base for a save, which answers only once every
    /// request taken is answered.
    fn save(self) -> u16 {
        let base = self.frontend.get_vring_base(0).expect("the base");
        u16::try_from(base).expect("a base")
    }
}

/// Serves the disk to this process's vmm, as a new attachment: its number.
fn attach(runtime: &tokio::runtime::Handle, storage: &StorageClient<Channel>) -> u64 {
    runtime
        .block_on(storage.clone().attach(AttachRequest {
            volume: "disk-carry".to_owned(),
            r#as: "data".to_owned(),
        }))
        .expect("the disk is served")
        .into_inner()
        .attachment
}

/// Saves and carries the machine on, `rounds` times, each save made while
/// writes are in flight (handed over and kicked just before): at each save
/// the base the server answers is the ring's used index, every request it
/// took answered; over all of them every write is answered exactly once.
#[tokio::test]
async fn a_machine_saved_with_writes_in_flight_and_carried_on_loses_none() {
    const ROUNDS: usize = 40;
    let server = Server::start().await;
    let worker = server.talk().await;
    let answering = tokio::spawn(answer_everything(worker, 256 << 20));
    let socket = virtax_storage::vhost_socket(&server.blocks(), &"disk-carry".into());
    let handed = tokio::task::spawn_blocking({
        let storage = server.storage();
        let socket = socket.clone();
        move || {
            let runtime = tokio::runtime::Handle::current();
            let mut machine = Machine::new();
            let mut base = 0u16;
            let mut in_flight_at_saves = 0usize;
            for round in 0..ROUNDS {
                let number = attach(&runtime, &storage);
                let vmm = Vmm::connect(&socket, &mut machine, base);
                // Some rounds run a while, the last writes always just
                // handed over when the save comes.
                for _ in 0..(round % 4) * 20 {
                    machine.reap();
                    if machine.hand_over() {
                        vmm.kick.write(1).expect("kicked");
                    }
                    std::thread::sleep(Duration::from_micros(200));
                }
                machine.reap();
                machine.hand_over();
                vmm.kick.write(1).expect("kicked");
                in_flight_at_saves += machine.in_flight.len();
                base = vmm.save();
                let used: u16 = machine.memory.read_obj(GuestAddress(USED + 2)).expect("read");
                assert_eq!(
                    base, used,
                    "round {round}: the base answered is the used index: nothing taken is unanswered"
                );
                machine.reap();
                // The vmm that saved ends, as one does once another carries
                // the machine on: the storage server ends its session.
                drop(runtime.block_on(storage.clone().detach(DetachRequest {
                    volume: "disk-carry".to_owned(),
                    attachment: number,
                })));
            }
            // The last vmm takes what the last save left in the ring.
            attach(&runtime, &storage);
            let vmm = Vmm::connect(&socket, &mut machine, base);
            vmm.kick.write(1).expect("kicked");
            let waited = std::time::Instant::now();
            while !machine.in_flight.is_empty() {
                assert!(
                    waited.elapsed() < PATIENCE,
                    "writes still in flight: {:?}",
                    machine.in_flight
                );
                std::thread::sleep(Duration::from_millis(1));
                machine.reap();
            }
            vmm.save();
            (machine, in_flight_at_saves)
        }
    })
    .await
    .expect("the machine ran");
    let (machine, in_flight_at_saves) = handed;
    answering.abort();
    let twice: Vec<(&u64, &u32)> = machine.answered.iter().filter(|(_, n)| **n != 1).collect();
    eprintln!(
        "{} writes over {ROUNDS} saves, {in_flight_at_saves} in flight as the saves came",
        machine.next_write
    );
    assert!(twice.is_empty(), "answered more than once: {twice:?}");
    assert_eq!(
        machine.answered.len() as u64,
        machine.next_write,
        "every write handed over is answered"
    );
    assert!(
        in_flight_at_saves > ROUNDS,
        "the saves came with writes in flight"
    );
    server.stop().await;
}

const KILLED: &str = "VIRTAX_TEST_KILLED";
/// Where the killed server kills itself, as `written:N` or `answered:N`:
/// the Nth time a request reaches that point.
const KILL_AT: &str = "VIRTAX_TEST_KILL_AT";
/// The reserve the killed server's test keeps, so that its writes go on
/// wherever it runs.
const ROOM_KEPT: u64 = 1 << 20;

/// The pool's configuration of a server over `directory`.
fn pool_under(directory: &Path) -> String {
    format!(
        "[pools.scratch]\nfile = \"{}\"\nsize = {POOL}\n",
        directory.join("pool").display()
    )
}

/// Runs a storage server over the local store and pool under the directory
/// `VIRTAX_TEST_KILLED` names, says where its sockets are, and serves until
/// it is killed.
#[tokio::test]
#[ignore = "run by a_server_killed_under_writes_loses_none_of_them, as a process of its own"]
async fn helper_server_to_kill() {
    let Some(directory) = std::env::var_os(KILLED) else {
        return;
    };
    let directory = PathBuf::from(directory);
    virtax_storage::reserve_for_tests(ROOM_KEPT);
    if let Ok(at) = std::env::var(KILL_AT) {
        let (point, nth) = at.split_once(':').expect("point:nth");
        let point = match point {
            "written" => virtax_storage::vhost_ending::Point::Written,
            "answered" => virtax_storage::vhost_ending::Point::Answered,
            other => panic!("no point {other}"),
        };
        virtax_storage::vhost_ending::kill_at(point, nth.parse().expect("a count"));
    }
    let module = FakeModule::default();
    let server = Server::start_in(
        module.clone(),
        Arc::new(module),
        Some(pool_under(&directory)),
        Some(directory.join("local")),
    )
    .await;
    println!("BLOCKS {}", server.blocks().display());
    println!("LINK {}", server.link().display());
    use std::io::Write as _;
    std::io::stdout().flush().expect("said");
    tokio::time::sleep(Duration::from_secs(3600)).await;
}

/// A storage server killed (not stopped) while a machine's writes are in
/// flight, a new one started over the same local store: the machine's vmm
/// carries on from the ring's used index, so that what was taken and not
/// answered is taken again. Every write is answered once, and the disk
/// holds every one exactly as written.
async fn killed_once(kill: Option<(&'static str, u32)>) -> usize {
    // This test is of the kill, not of the room: writes go on.
    virtax_storage::reserve_for_tests(ROOM_KEPT);
    let directory = tempfile::tempdir().expect("a directory");
    let local = directory.path().join("local");
    std::fs::create_dir_all(&local).expect("the fixture works");
    std::fs::write(
        local.join("store"),
        "id = \"a-store-the-worker-knows\"\nfresh = false\n\n[behind]\n",
    )
    .expect("the fixture works");
    let mut helper = helper("carry::helper_server_to_kill");
    helper.arg("--nocapture").env(KILLED, directory.path());
    if let Some((point, nth)) = kill {
        helper.env(KILL_AT, format!("{point}:{nth}"));
    }
    let mut child = helper
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("the first server runs");
    let (mut blocks, mut link) = (None, None);
    {
        use std::io::BufRead as _;
        let mut said = std::io::BufReader::new(child.stdout.take().expect("its output"));
        while blocks.is_none() || link.is_none() {
            let mut line = String::new();
            assert!(
                said.read_line(&mut line).expect("read") > 0,
                "the server said where it is"
            );
            if let Some(path) = line.trim().strip_prefix("BLOCKS ") {
                blocks = Some(PathBuf::from(path));
            }
            if let Some(path) = line.trim().strip_prefix("LINK ") {
                link = Some(PathBuf::from(path));
            }
        }
    }
    let (blocks, link) = (blocks.expect("blocks"), link.expect("link"));
    let worker = FakeWorker::open(&link).await;
    let cluster = worker.cluster.clone();
    let answering = tokio::spawn(answer_everything(worker, 256 << 20));
    let storage = StorageClient::new(virtax_program::unix_channel(&blocks));
    let socket = virtax_storage::vhost_socket(&blocks, &"disk-carry".into());
    let mut machine = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        let mut machine = Machine::new();
        attach(&runtime, &storage);
        let vmm = Vmm::connect(&socket, &mut machine, 0);
        let started = std::time::Instant::now();
        let mut rounds = 0;
        loop {
            machine.reap();
            if machine.hand_over() {
                let _ = vmm.kick.write(1);
            }
            std::thread::sleep(Duration::from_micros(200));
            rounds += 1;
            match kill {
                None if rounds >= 400 => {
                    machine.hand_over();
                    let _ = vmm.kick.write(1);
                    child.kill().expect("the server is killed");
                    break;
                }
                Some(_) if child.try_wait().expect("the server").is_some() => break,
                _ => {}
            }
            assert!(
                started.elapsed() < PATIENCE,
                "the server killed itself at its point"
            );
        }
        child.wait().expect("it ended");
        drop(vmm);
        machine.reap();
        machine
    })
    .await
    .expect("the machine ran");
    answering.abort();
    let in_flight_at_kill = machine.in_flight.len();

    let module = FakeModule::default();
    let second = Server::start_in(
        module.clone(),
        Arc::new(module),
        Some(pool_under(directory.path())),
        Some(local.clone()),
    )
    .await;
    let mut again = second.talk().await;
    again.cluster = cluster;
    let answering = tokio::spawn(answer_everything(again, 256 << 20));
    let storage = second.storage();
    let socket = virtax_storage::vhost_socket(&second.blocks(), &"disk-carry".into());
    let (machine, wrong) = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        attach(&runtime, &storage);
        // The vmm carries on from what the machine's memory says was
        // answered: what lies between it and the available index is taken
        // again.
        let used: u16 = machine
            .memory
            .read_obj(GuestAddress(USED + 2))
            .expect("read");
        let vmm = Vmm::connect(&socket, &mut machine, used);
        vmm.kick.write(1).expect("kicked");
        let waited = std::time::Instant::now();
        while !machine.in_flight.is_empty() {
            assert!(
                waited.elapsed() < PATIENCE,
                "still in flight: {:?}",
                machine.in_flight
            );
            std::thread::sleep(Duration::from_millis(1));
            machine.reap();
        }
        let wrong: Vec<u64> = (0..512u64)
            .map(|slot| slot * 8)
            .filter(|sector| machine.read_back(&vmm, *sector) != machine.expected(*sector))
            .collect();
        vmm.save();
        (machine, wrong)
    })
    .await
    .expect("the machine ran on");
    answering.abort();
    eprintln!(
        "{} writes, {in_flight_at_kill} in flight as the server was killed",
        machine.next_write
    );
    let twice: Vec<(&u64, &u32)> = machine.answered.iter().filter(|(_, n)| **n != 1).collect();
    assert!(twice.is_empty(), "answered more than once: {twice:?}");
    assert_eq!(
        machine.answered.len() as u64,
        machine.next_write,
        "every write is answered"
    );
    assert!(wrong.is_empty(), "sectors not as last written: {wrong:?}");
    second.stop().await;
    in_flight_at_kill
}

/// A storage server killed under a machine's writes, fifty times: by a kill
/// from outside, and by its own at a point forced between a write done and
/// its answer, and between its answer in the used ring and its mark cleared.
/// Each time the vmm carries on from the ring's used index with its region
/// of what was in flight: every write is answered once, and the disk holds
/// each sector's last write whole.
#[tokio::test]
async fn a_server_killed_under_writes_loses_none_of_them() {
    let mut in_flight = 0;
    for round in 0..50u32 {
        let nth = 50 + (round * 37) % 400;
        let kill = match round % 3 {
            0 => None,
            1 => Some(("written", nth)),
            _ => Some(("answered", nth)),
        };
        in_flight += killed_once(kill).await;
    }
    assert!(
        in_flight > 0,
        "the servers were killed with writes in flight"
    );
}

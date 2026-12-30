//! A worker's programs and an ingress node's programs, loaded beside each
//! other with pins of their own and run on packets with BPF_PROG_TEST_RUN:
//! the world both tests of public ports share.

#![allow(dead_code, reason = "each test file uses its own part of the bench")]

use std::ffi::CString;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::ffi::OsStrExt;
use std::process::Command;

use aya::maps::{Array, HashMap, MapData};
use aya::programs::SchedClassifier;
use aya::{Ebpf, EbpfLoader, Pod};
use tempfile::TempDir;
use virtax_network_maps::{
    Address, Block, Config, Egress, Hardware, Host, MOST_BLOCKS, MOST_NAME_SERVERS, MOST_RULES,
    Net, PortKey, Public, Rule, Tap, Trace, flags, host, names, node, place, protocol, verdict,
};

/// The verdict a worker writes for a net with no rules: everything leaves.
fn everything() -> Egress {
    let none = Rule {
        block: Block {
            address: [0; 4],
            mask: [0; 4],
        },
        first: 0,
        last: 0,
        protocol: protocol::ANY,
        allow: 0,
        _pad: [0; 2],
    };
    Egress {
        verdict: verdict::EVERYTHING,
        count: 0,
        _pad: [0; 2],
        rules: [none; MOST_RULES],
    }
}

// BPF_PROG_TEST_RUN in the bpf command enum of linux/bpf.h.
const TEST_RUN: libc::c_long = 10;

pub const TUNNEL: u32 = 99;
pub const DEVICE: u32 = 98;
pub const CARD: u32 = 7;
pub const MACHINE_TAP: u32 = 1;
pub const LOCAL_TAP: u32 = 42;
pub const CARD_HARDWARE: Hardware = [0x02, 0, 0, 0, 0, 0x01];
pub const CALLER_HARDWARE: Hardware = [0x02, 0, 0, 0, 0, 0x09];

pub const GATEWAY: Address = [10, 255, 255, 1];
pub const WORKER: Address = [192, 168, 0, 10];
pub const OTHER_WORKER: Address = [192, 168, 0, 11];
pub const NEW_WORKER: Address = [192, 168, 0, 12];
pub const INGRESS: Address = [192, 168, 0, 20];
pub const STRANGER: Address = [192, 168, 0, 99];

pub const MACHINE: Address = [10, 0, 0, 2];
pub const LOCAL_MACHINE: Address = [10, 0, 0, 3];
pub const REMOTE: Address = [10, 0, 0, 4];
pub const MOVED: Address = [10, 0, 0, 5];
pub const FOREIGN: Address = [10, 0, 1, 2];
pub const MACHINE_PORT: u16 = 8080;

pub const PUBLIC: Address = [203, 0, 113, 10];
pub const OTHER_PUBLIC: Address = [203, 0, 113, 20];
pub const GUARDED_PORT: u16 = 443;
pub const OPEN_PORT: u16 = 80;
pub const SAME_TARGET_PORT: u16 = 8000;
pub const LOCAL_PORT: u16 = 8443;

pub const CALLER: Address = [198, 51, 100, 9];
/// The address [`outside_network`] gives the host's card, kept from the
/// machines as the worker keeps every address of the host's.
pub const CARD_ADDRESS: Address = [198, 51, 100, 1];
pub const OTHER_CALLER: Address = [192, 0, 2, 33];
pub const UNREACHABLE: Address = [100, 64, 0, 9];
pub const CALLER_PORT: u16 = 40000;
pub const CALLERS: Block = Block {
    address: [198, 51, 100, 0],
    mask: [255, 255, 255, 0],
};

/// The map of the caps on the largest segment, named as the programs name
/// it: a build before the cap does not have it.
const SEGMENTS: &str = "VIRTAX_SEGMENTS";

/// The largest segment a range that says nothing lets a caller offer.
pub const DEFAULT_SEGMENT: u16 = 1360;

const UNTOUCHED: Trace = Trace {
    action: u32::MAX,
    ifindex: u32::MAX,
    remote: [0xff; 4],
    wrapped: u32::MAX,
    reason: u32::MAX,
    ingress: [0xff; 4],
};

#[derive(Clone, Copy, Debug)]
pub enum Program {
    AtTheMachine,
    FromOtherHosts,
    FromThisHost,
    AtTheEdge,
    BackOut,
}

impl Program {
    fn name(self) -> &'static str {
        match self {
            Self::AtTheMachine => "at_the_machine",
            Self::FromOtherHosts => "from_other_hosts",
            Self::FromThisHost => "from_this_host",
            Self::AtTheEdge => "at_the_edge",
            Self::BackOut => "back_out",
        }
    }

    fn on_the_edge(self) -> bool {
        matches!(self, Self::AtTheEdge | Self::BackOut)
    }
}

struct Pins {
    directory: TempDir,
}

impl Pins {
    fn mount() -> Self {
        let directory = tempfile::tempdir().expect("a directory for the pins");
        let path = CString::new(directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: every argument is a NUL-terminated string that outlives the call.
        let mounted = unsafe {
            libc::mount(
                c"bpf".as_ptr(),
                path.as_ptr(),
                c"bpf".as_ptr(),
                0,
                std::ptr::null(),
            )
        };
        assert_eq!(
            mounted,
            0,
            "mounting a bpf filesystem for the pins: {}",
            std::io::Error::last_os_error()
        );
        Self { directory }
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        let path = CString::new(self.directory.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: the path is a NUL-terminated string that outlives the call.
        unsafe { libc::umount2(path.as_ptr(), libc::MNT_DETACH) };
    }
}

/// Where `__sk_buff`'s gso_segs and gso_size fall in [`SkBuff::after_cb`].
const GSO_SEGS: usize = 24;
const GSO_SIZE: usize = 27;

#[repr(C)]
#[derive(Default)]
pub struct SkBuff {
    before_ifindex: [u32; 10],
    pub ifindex: u32,
    tc_index: u32,
    pub cb: [u32; 5],
    after_cb: [u32; 31],
}

#[repr(C)]
#[derive(Default)]
struct TestRun {
    program: u32,
    retval: u32,
    size_in: u32,
    size_out: u32,
    data_in: u64,
    data_out: u64,
    repeat: u32,
    duration: u32,
    context_size_in: u32,
    context_size_out: u32,
    context_in: u64,
    context_out: u64,
    flags: u32,
    cpu: u32,
    batch_size: u32,
    pad: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Run {
    pub action: i32,
    pub packet: Vec<u8>,
    pub trace: Trace,
}

pub struct Bench {
    pub worker: Ebpf,
    pub edge: Ebpf,
    _pins: [Pins; 2],
}

fn loaded(object: &[u8], pins: &Pins, programs: &[Program]) -> Ebpf {
    let mut ebpf = EbpfLoader::new()
        .default_map_pin_directory(pins.directory.path())
        .load(object)
        .expect("the programs load");
    for program in programs {
        let classifier: &mut SchedClassifier = ebpf
            .program_mut(program.name())
            .expect("the program is in the object")
            .try_into()
            .expect("the program is a classifier");
        classifier.load().expect("the verifier accepts the program");
    }
    ebpf
}

pub fn hash<'a, K: Pod, V: Pod>(ebpf: &'a mut Ebpf, name: &str) -> HashMap<&'a mut MapData, K, V> {
    HashMap::try_from(ebpf.map_mut(name).expect("the map is in the object"))
        .expect("the map is a hash")
}

pub fn array<'a, V: Pod>(ebpf: &'a mut Ebpf, name: &str) -> Array<&'a mut MapData, V> {
    Array::try_from(ebpf.map_mut(name).expect("the map is in the object"))
        .expect("the map is an array")
}

fn config(this: Address, device: u32) -> Config {
    Config {
        gateway: GATEWAY,
        mask: [255, 192, 0, 0],
        this,
        underlay: this,
        tunnel: TUNNEL,
        device,
        mtu: 1450,
        servers: 0,
        flags: flags::TRACE,
        name_servers: [[0; 4]; MOST_NAME_SERVERS],
    }
}

fn here(tap: u32) -> Net {
    Net {
        network: 1,
        at: 1,
        place: tap,
        kind: place::HERE,
        moved: 0,
        _pad: [0; 2],
    }
}

fn there(worker: Address, moved: bool) -> Net {
    Net {
        network: 1,
        at: 1,
        place: u32::from_ne_bytes(worker),
        kind: place::THERE,
        moved: u8::from(moved),
        _pad: [0; 2],
    }
}

pub fn port_key(address: Address, port: u16, protocol: u8) -> PortKey {
    PortKey {
        address,
        port: port.to_be_bytes(),
        protocol,
        _pad: 0,
    }
}

fn public(to: Address, from: Option<&[Block]>) -> Public {
    let mut entry = Public {
        address: to,
        port: MACHINE_PORT.to_be_bytes(),
        everyone: u8::from(from.is_none()),
        count: 0,
        from: [Block {
            address: [0; 4],
            mask: [0; 4],
        }; MOST_BLOCKS],
    };
    if let Some(from) = from {
        entry.count = u8::try_from(from.len()).expect("few blocks");
        entry.from[..from.len()].copy_from_slice(from);
    }
    entry
}

impl Bench {
    pub fn new() -> Self {
        let pins = [Pins::mount(), Pins::mount()];
        let worker = loaded(
            virtax_network::programs(),
            &pins[0],
            &[
                Program::AtTheMachine,
                Program::FromOtherHosts,
                Program::FromThisHost,
            ],
        );
        let edge = loaded(
            virtax_network::edge_programs(),
            &pins[1],
            &[Program::AtTheEdge, Program::BackOut],
        );
        let mut bench = Self {
            worker,
            edge,
            _pins: pins,
        };
        bench.fill_the_worker();
        bench.fill_the_edge();
        bench
    }

    fn fill_the_worker(&mut self) {
        let ebpf = &mut self.worker;
        array(ebpf, names::CONFIG)
            .set(0, &config(WORKER, DEVICE), 0)
            .expect("config");
        hash::<u32, Tap>(ebpf, names::TAPS)
            .insert(&MACHINE_TAP, &Tap { address: MACHINE }, 0)
            .expect("tap");
        let mut nets = hash::<Address, Net>(ebpf, names::NETS);
        for (address, net) in [
            (MACHINE, here(MACHINE_TAP)),
            (REMOTE, there(OTHER_WORKER, false)),
            (MOVED, there(NEW_WORKER, true)),
            (
                FOREIGN,
                Net {
                    network: 2,
                    ..there(OTHER_WORKER, false)
                },
            ),
        ] {
            nets.insert(&address, &net, 0).expect("net");
        }
        let mut egress = hash::<Address, Egress>(ebpf, names::EGRESS);
        for address in [MACHINE, REMOTE, MOVED, FOREIGN] {
            egress.insert(&address, &everything(), 0).expect("egress");
        }
        for map in [names::HOSTS, names::UNDERLAYS] {
            let mut known = hash::<Address, Host>(ebpf, map);
            for (address, kind) in [
                (WORKER, host::THIS),
                (OTHER_WORKER, host::WORKER),
                (NEW_WORKER, host::WORKER),
                (INGRESS, host::INGRESS),
            ] {
                let entry = Host {
                    underlay: address,
                    kind,
                    _pad: [0; 3],
                };
                known.insert(&address, &entry, 0).expect("host");
            }
        }
        hash::<Address, u8>(ebpf, names::SERVICES)
            .insert(&GATEWAY, &1, 0)
            .expect("service");
        let mut nodes = hash::<Address, u8>(ebpf, names::NODES);
        for address in [OTHER_WORKER, NEW_WORKER, INGRESS] {
            nodes.insert(&address, &node::NODE, 0).expect("node");
        }
        nodes
            .insert(&WORKER, &(node::NODE | node::HERE), 0)
            .expect("this worker's own address, a node's and the host's");
        nodes
            .insert(&CARD_ADDRESS, &node::HERE, 0)
            .expect("the host's own address");
    }

    fn fill_the_edge(&mut self) {
        let ebpf = &mut self.edge;
        array(ebpf, names::CONFIG)
            .set(0, &config(INGRESS, 0), 0)
            .expect("config");
        let mut nets = hash::<Address, Net>(ebpf, names::NETS);
        nets.insert(&MACHINE, &there(WORKER, false), 0)
            .expect("net");
        nets.insert(&LOCAL_MACHINE, &here(LOCAL_TAP), 0)
            .expect("net");
        let worker = Host {
            underlay: WORKER,
            kind: host::WORKER,
            _pad: [0; 3],
        };
        hash::<Address, Host>(ebpf, names::UNDERLAYS)
            .insert(&WORKER, &worker, 0)
            .expect("underlay");
        let mut ports = hash::<PortKey, Public>(ebpf, names::PUBLIC);
        for (address, port, transport, to, from) in [
            (
                PUBLIC,
                GUARDED_PORT,
                protocol::TCP,
                MACHINE,
                Some(&[CALLERS][..]),
            ),
            (
                PUBLIC,
                GUARDED_PORT,
                protocol::UDP,
                MACHINE,
                Some(&[CALLERS][..]),
            ),
            (PUBLIC, OPEN_PORT, protocol::TCP, MACHINE, None),
            (PUBLIC, SAME_TARGET_PORT, protocol::TCP, MACHINE, None),
            (PUBLIC, LOCAL_PORT, protocol::TCP, LOCAL_MACHINE, None),
            (OTHER_PUBLIC, GUARDED_PORT, protocol::TCP, MACHINE, None),
        ] {
            ports
                .insert(&port_key(address, port, transport), &public(to, from), 0)
                .expect("public port");
        }
        self.cap_segments(DEFAULT_SEGMENT);
    }

    /// Caps the largest segment callers offer through every TCP public port
    /// at `cap`, as a node does for a range that says nothing (1360), when
    /// the programs have the map: a build before the cap has none.
    pub fn cap_segments(&mut self, cap: u16) {
        let Some(map) = self.edge.map_mut(SEGMENTS) else {
            return;
        };
        let mut caps: HashMap<&mut MapData, PortKey, u16> =
            HashMap::try_from(map).expect("the map is a hash");
        for (address, port) in [
            (PUBLIC, GUARDED_PORT),
            (PUBLIC, OPEN_PORT),
            (PUBLIC, SAME_TARGET_PORT),
            (PUBLIC, LOCAL_PORT),
            (OTHER_PUBLIC, GUARDED_PORT),
        ] {
            caps.insert(&port_key(address, port, protocol::TCP), &cap, 0)
                .expect("a cap");
        }
    }

    /// Takes every cap away, as a node does for a range whose cap changes
    /// nothing.
    pub fn uncap_segments(&mut self) {
        let Some(map) = self.edge.map_mut(SEGMENTS) else {
            return;
        };
        let mut caps: HashMap<&mut MapData, PortKey, u16> =
            HashMap::try_from(map).expect("the map is a hash");
        let keys: Vec<PortKey> = caps.keys().collect::<Result<_, _>>().expect("the keys");
        for key in keys {
            caps.remove(&key).expect("removed");
        }
    }

    pub fn run(&mut self, program: Program, packet: &[u8], context: &SkBuff) -> Run {
        self.run_times(program, packet, context, 1).0
    }

    /// Runs `program` on `packet` `repeat` times: the last run, and the
    /// kernel's mean of them in nanoseconds.
    pub fn run_times(
        &mut self,
        program: Program,
        packet: &[u8],
        context: &SkBuff,
        repeat: u32,
    ) -> (Run, u32) {
        let ebpf = if program.on_the_edge() {
            &mut self.edge
        } else {
            &mut self.worker
        };
        array(ebpf, names::TRACE)
            .set(0, &UNTOUCHED, 0)
            .expect("trace");
        let classifier: &SchedClassifier = ebpf
            .program(program.name())
            .expect("the program is in the object")
            .try_into()
            .expect("the program is a classifier");
        let fd = classifier
            .fd()
            .expect("the program is loaded")
            .as_fd()
            .as_raw_fd();
        let mut out = vec![0u8; 4096];
        let mut attr = TestRun {
            program: u32::try_from(fd).expect("a descriptor"),
            size_in: u32::try_from(packet.len()).expect("a packet size"),
            size_out: u32::try_from(out.len()).expect("a buffer size"),
            data_in: packet.as_ptr() as u64,
            data_out: out.as_mut_ptr() as u64,
            repeat,
            context_size_in: u32::try_from(size_of::<SkBuff>()).expect("a context size"),
            context_in: (&raw const *context) as u64,
            ..TestRun::default()
        };
        // SAFETY: attr is a BPF_PROG_TEST_RUN request whose pointers address live buffers of the sizes it gives.
        let ran =
            unsafe { libc::syscall(libc::SYS_bpf, TEST_RUN, &raw mut attr, size_of::<TestRun>()) };
        assert_eq!(
            ran,
            0,
            "BPF_PROG_TEST_RUN: {}",
            std::io::Error::last_os_error()
        );
        out.truncate(usize::try_from(attr.size_out).expect("a packet size"));
        let trace = array::<Trace>(ebpf, names::TRACE)
            .get(&0, 0)
            .expect("trace");
        (
            Run {
                action: attr.retval.cast_signed(),
                packet: out,
                trace,
            },
            attr.duration,
        )
    }

    /// A packet from the outside arriving at the ingress node's card.
    pub fn at_the_edge(&mut self, packet: &[u8]) -> Run {
        self.run(Program::AtTheEdge, packet, &SkBuff::default())
    }

    /// A machine's answer arriving at the ingress node, wrapped by `wrapper`.
    pub fn back_out(&mut self, packet: &[u8], wrapper: Address, wrapping: u32) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        self.run(Program::BackOut, packet, &context)
    }

    /// As [`Bench::sent_by_the_machine`], for a packet the machine's kernel
    /// handed over as `segments` segments of `size` bytes, as TSO does.
    pub fn sent_by_the_machine_coalesced(
        &mut self,
        packet: &[u8],
        segments: u32,
        size: u32,
    ) -> Run {
        let mut context = SkBuff {
            ifindex: MACHINE_TAP,
            ..SkBuff::default()
        };
        context.after_cb[GSO_SEGS] = segments;
        context.after_cb[GSO_SIZE] = size;
        self.run(Program::AtTheMachine, packet, &context)
    }

    /// A packet the host sends to the machines' device.
    pub fn sent_by_the_host(&mut self, packet: &[u8]) -> Run {
        self.run(Program::FromThisHost, packet, &SkBuff::default())
    }

    /// The drops each program object counted so far, by reason: the
    /// worker's, then the ingress node's.
    pub fn drops(&mut self) -> Vec<u64> {
        let mut all = Vec::new();
        for ebpf in [&self.worker, &self.edge] {
            let counts = aya::maps::PerCpuArray::<_, u64>::try_from(
                ebpf.map(names::DROPS).expect("the drops' counts"),
            )
            .expect("per processor");
            for reason in 0..virtax_network_maps::reason::MOST {
                all.push(counts.get(&reason, 0).expect("a count").iter().sum());
            }
        }
        all
    }

    /// A packet the machine on [`MACHINE_TAP`] sends.
    pub fn sent_by_the_machine(&mut self, packet: &[u8]) -> Run {
        let context = SkBuff {
            ifindex: MACHINE_TAP,
            ..SkBuff::default()
        };
        self.run(Program::AtTheMachine, packet, &context)
    }

    /// A packet arriving at the worker wrapped by `wrapper` as `wrapping`,
    /// with the Geneve option naming `ingress` (none: zero) or the public
    /// port `public` (none: zero), as the trace's context says them.
    pub fn sent_to_the_worker(
        &mut self,
        packet: &[u8],
        wrapper: Address,
        wrapping: u32,
        ingress: Address,
        public: (Address, u16),
    ) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        context.cb[2] = u32::from_be_bytes(ingress);
        context.cb[3] = u32::from_be_bytes(public.0);
        context.cb[4] = u32::from(public.1);
        self.run(Program::FromOtherHosts, packet, &context)
    }

    /// [`Self::sent_to_the_worker`] `runs` times: the last run, and the
    /// kernel's mean in nanoseconds.
    pub fn timed_to_the_worker(
        &mut self,
        packet: &[u8],
        wrapper: Address,
        wrapping: u32,
        public: (Address, u16),
        runs: u32,
    ) -> (Run, u32) {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        context.cb[3] = u32::from_be_bytes(public.0);
        context.cb[4] = u32::from(public.1);
        self.run_times(Program::FromOtherHosts, packet, &context, runs)
    }
}

/// Moves this thread into a network namespace of its own with the card the
/// answers leave by, [`CARD`], on the callers' network with a known caller,
/// and the device the machines' traffic enters the host by, [`DEVICE`].
pub fn outside_network() {
    let script = format!(
        "set -e
        ip link set lo up
        ip link add edge0 index {CARD} address 02:00:00:00:00:01 type bridge
        ip link set edge0 up
        ip address add 198.51.100.1/24 dev edge0
        ip neighbour replace 198.51.100.9 lladdr 02:00:00:00:00:09 dev edge0 nud permanent
        ip link add machines0 index {DEVICE} type bridge
        ip link set machines0 up
        echo 1 > /proc/sys/net/ipv4/conf/all/forwarding"
    );
    // SAFETY: unshare has no memory preconditions; it moves only this thread into a network namespace of its own.
    let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
    assert_eq!(
        unshared,
        0,
        "a network namespace: {}",
        std::io::Error::last_os_error()
    );
    let status = Command::new("sh")
        .args(["-c", &script])
        .status()
        .expect("sh runs");
    assert!(status.success(), "setting up the outside network");
}

fn fold(mut sum: u32) -> u16 {
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    u16::try_from(sum).expect("folded")
}

fn sum(bytes: &[u8]) -> u32 {
    bytes
        .chunks(2)
        .map(|pair| u32::from(u16::from_be_bytes([pair[0], *pair.get(1).unwrap_or(&0)])))
        .sum()
}

#[derive(Clone, Copy, Debug)]
pub enum Transport {
    Tcp,
    Udp { checksummed: bool },
}

impl Transport {
    pub fn protocol(self) -> u8 {
        match self {
            Self::Tcp => protocol::TCP,
            Self::Udp { .. } => protocol::UDP,
        }
    }

    pub fn checksum(self) -> usize {
        match self {
            Self::Tcp => 16,
            Self::Udp { .. } => 6,
        }
    }
}

/// An Ethernet frame from hardware `from` to `to` carrying an IPv4 packet
/// from `source` to `destination` with a segment of `transport` holding
/// `payload`, every checksum right.
pub fn packet(
    hardware: (Hardware, Hardware),
    transport: Transport,
    source: (Address, u16),
    destination: (Address, u16),
    payload: &[u8],
) -> Vec<u8> {
    shaped(
        hardware,
        transport,
        source,
        destination,
        payload,
        &Shape::default(),
    )
}

/// How an IP packet is shaped beyond its ends: options in its header, and
/// where in the original it starts, in eight-byte units, when it is a
/// fragment.
#[derive(Default)]
pub struct Shape {
    pub options: Vec<u8>,
    pub fragment_at: u16,
}

/// As [`packet`], shaped as `shape` says.
pub fn shaped(
    hardware: (Hardware, Hardware),
    transport: Transport,
    source: (Address, u16),
    destination: (Address, u16),
    payload: &[u8],
    shape: &Shape,
) -> Vec<u8> {
    let mut segment = Vec::new();
    segment.extend_from_slice(&source.1.to_be_bytes());
    segment.extend_from_slice(&destination.1.to_be_bytes());
    match transport {
        Transport::Tcp => {
            segment
                .extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 0, 0x50, 0x18, 0xff, 0xff, 0, 0, 0, 0]);
        }
        Transport::Udp { .. } => {
            let length = u16::try_from(8 + payload.len()).expect("a datagram size");
            segment.extend_from_slice(&length.to_be_bytes());
            segment.extend_from_slice(&[0, 0]);
        }
    }
    segment.extend_from_slice(payload);
    if !matches!(transport, Transport::Udp { checksummed: false }) {
        let checksum = !transport_sum(source.0, destination.0, transport.protocol(), &segment);
        let at = transport.checksum();
        segment[at..at + 2].copy_from_slice(&checksum.to_be_bytes());
    }
    ip_frame(
        hardware,
        transport.protocol(),
        source.0,
        destination.0,
        &segment,
        shape,
    )
}

/// An Ethernet frame carrying an IPv4 packet of `protocol` from `source` to
/// `destination` holding `segment`, shaped as `shape` says.
pub fn ip_frame(
    hardware: (Hardware, Hardware),
    protocol: u8,
    source: Address,
    destination: Address,
    segment: &[u8],
    shape: &Shape,
) -> Vec<u8> {
    let header = 20 + shape.options.len();
    let length = u16::try_from(header + segment.len()).expect("a packet size");
    let words = u8::try_from(header / 4).expect("a header length");
    let mut ip = vec![0x40 | words, 0];
    ip.extend_from_slice(&length.to_be_bytes());
    ip.extend_from_slice(&[0, 1]);
    ip.extend_from_slice(&(0x4000 | shape.fragment_at).to_be_bytes());
    ip.extend_from_slice(&[64, protocol, 0, 0]);
    ip.extend_from_slice(&source);
    ip.extend_from_slice(&destination);
    ip.extend_from_slice(&shape.options);
    let checksum = !fold(sum(&ip));
    ip[10..12].copy_from_slice(&checksum.to_be_bytes());
    let mut frame = Vec::new();
    frame.extend_from_slice(&hardware.1);
    frame.extend_from_slice(&hardware.0);
    frame.extend_from_slice(&0x0800u16.to_be_bytes());
    frame.extend_from_slice(&ip);
    frame.extend_from_slice(segment);
    frame
}

/// A caller's opening of a TCP connection from `from` to `to`, its flags
/// `flags`, carrying the TCP options `options` (padded to whole words).
pub fn opening(from: (Address, u16), to: (Address, u16), flags: u8, options: &[u8]) -> Vec<u8> {
    opening_carrying(from, to, flags, options, &[])
}

/// As [`opening`], with `payload` after the header, as an opening with
/// TCP Fast Open carries.
pub fn opening_carrying(
    from: (Address, u16),
    to: (Address, u16),
    flags: u8,
    options: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut options = options.to_vec();
    while !options.len().is_multiple_of(4) {
        options.push(0);
    }
    let words = u8::try_from((20 + options.len()) / 4).expect("a header length");
    let mut segment = Vec::new();
    segment.extend_from_slice(&from.1.to_be_bytes());
    segment.extend_from_slice(&to.1.to_be_bytes());
    segment.extend_from_slice(&[
        0,
        0,
        0,
        1,
        0,
        0,
        0,
        0,
        words << 4,
        flags,
        0xff,
        0xff,
        0,
        0,
        0,
        0,
    ]);
    segment.extend_from_slice(&options);
    segment.extend_from_slice(payload);
    let checksum = !transport_sum(from.0, to.0, protocol::TCP, &segment);
    segment[16..18].copy_from_slice(&checksum.to_be_bytes());
    ip_frame(
        (CALLER_HARDWARE, CARD_HARDWARE),
        protocol::TCP,
        from.0,
        to.0,
        &segment,
        &Shape::default(),
    )
}

/// The TCP option that offers `bytes` as the largest segment.
pub fn largest_segment(bytes: u16) -> [u8; 4] {
    let [high, low] = bytes.to_be_bytes();
    [2, 4, high, low]
}

/// An ICMP echo request from `source` to `destination`.
pub fn echo(hardware: (Hardware, Hardware), source: Address, destination: Address) -> Vec<u8> {
    ip_frame(
        hardware,
        protocol::ICMP,
        source,
        destination,
        &[8, 0, 0xf7, 0xfe, 0, 1, 0, 0],
        &Shape::default(),
    )
}

pub fn transport_sum(source: Address, destination: Address, protocol: u8, segment: &[u8]) -> u16 {
    let length = u32::try_from(segment.len()).expect("a segment size");
    fold(sum(&source) + sum(&destination) + u32::from(protocol) + length + sum(segment))
}

/// Whether `frame`'s IPv4 header and transport checksums are right.
pub fn checksums_right(frame: &[u8]) -> bool {
    let ip = &frame[14..34];
    let segment = &frame[34..];
    let protocol = ip[9];
    let source: Address = ip[12..16].try_into().expect("an address");
    let destination: Address = ip[16..20].try_into().expect("an address");
    let at = if protocol == protocol::TCP { 16 } else { 6 };
    let unchecked = protocol == protocol::UDP && segment[at..at + 2] == [0, 0];
    fold(sum(ip)) == 0xffff
        && (unchecked || transport_sum(source, destination, protocol, segment) == 0xffff)
}

/// A call from the outside to the public port `port` at `public`.
pub fn call(transport: Transport, from: (Address, u16), public: (Address, u16)) -> Vec<u8> {
    packet(
        (CALLER_HARDWARE, CARD_HARDWARE),
        transport,
        from,
        public,
        b"hello, machine",
    )
}

/// What the ingress node wraps to the worker for that call: the call
/// addressed to the machine's port.
pub fn wrapped_call(transport: Transport, from: (Address, u16)) -> Vec<u8> {
    packet(
        (
            virtax_network_maps::hardware(WORKER),
            virtax_network_maps::hardware(MACHINE),
        ),
        transport,
        from,
        (MACHINE, MACHINE_PORT),
        b"hello, machine",
    )
}

/// The machine's answer to `to`, from its port `port`, as it leaves its tap.
pub fn answer(transport: Transport, port: u16, to: (Address, u16)) -> Vec<u8> {
    packet(
        (
            virtax_network_maps::hardware(MACHINE),
            virtax_network_maps::hardware(GATEWAY),
        ),
        transport,
        (MACHINE, port),
        to,
        b"hello, caller",
    )
}

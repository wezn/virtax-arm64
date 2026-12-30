use std::ffi::CString;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::ffi::OsStrExt;
use std::process::Command;

use aya::maps::{Array, HashMap, MapData};
use aya::programs::SchedClassifier;
use aya::{Ebpf, EbpfLoader, Pod};
use tempfile::TempDir;
use virtax_network_maps::{
    Address, Block, Config, FlowKey, Hardware, Host, MOST_BLOCKS, MOST_NAME_SERVERS, Net, PortKey,
    Public, Through, Trace, flags, hardware, host, names, place, protocol, reason, wrapped,
};

// The TC actions of linux/pkt_cls.h, and TCX_NEXT of linux/bpf.h.
const PASSED: i32 = 0;
const DROPPED: i32 = 2;
const REDIRECTED: i32 = 7;
const NEXT: i32 = -1;

// BPF_PROG_TEST_RUN in the bpf command enum of linux/bpf.h.
const TEST_RUN: libc::c_long = 10;

const TUNNEL: u32 = 99;
const MACHINE_TAP: u32 = 42;
const CARD: u32 = 7;
const CARD_HARDWARE: Hardware = [0x02, 0, 0, 0, 0, 0x01];
const CALLER_HARDWARE: Hardware = [0x02, 0, 0, 0, 0, 0x09];

const GATEWAY: Address = [10, 255, 255, 1];
const THIS_HOST: Address = [192, 168, 0, 20];
const WORKER: Address = [192, 168, 0, 11];
const STRANGER: Address = [192, 168, 0, 99];

const MACHINE: Address = [10, 0, 0, 2];
const LOCAL_MACHINE: Address = [10, 0, 0, 3];
const MACHINE_PORT: u16 = 8080;

const PUBLIC: Address = [203, 0, 113, 10];
const GUARDED_PORT: u16 = 443;
const OPEN_PORT: u16 = 80;
const CLOSED_PORT: u16 = 2323;
const LOCAL_PORT: u16 = 8443;
const SAME_TARGET_PORT: u16 = 8000;

const CALLER: Address = [198, 51, 100, 9];
const CALLER_PORT: u16 = 40000;
const OTHER_CALLER: Address = [192, 0, 2, 33];
const CALLERS: Block = Block {
    address: [198, 51, 100, 0],
    mask: [255, 255, 255, 0],
};

/// A machine of the cluster, at an address of the machines' block the
/// config gives (10.192.0.0/10), and a port whose from is that address alone.
const A_MACHINE: Address = [10, 192, 0, 9];
const MACHINES_PORT: u16 = 2424;
const THE_MACHINE: Block = Block {
    address: A_MACHINE,
    mask: [255, 255, 255, 255],
};

/// A port the ingress node itself answers, no public port.
const ITS_OWN_PORT: u16 = 22;

const UNTOUCHED: Trace = Trace {
    action: u32::MAX,
    ifindex: u32::MAX,
    remote: [0xff; 4],
    wrapped: u32::MAX,
    reason: u32::MAX,
    ingress: [0xff; 4],
};

#[derive(Clone, Copy)]
enum Program {
    AtTheEdge,
    BackOut,
}

impl Program {
    const ALL: [Self; 2] = [Self::AtTheEdge, Self::BackOut];

    fn name(self) -> &'static str {
        match self {
            Self::AtTheEdge => "at_the_edge",
            Self::BackOut => "back_out",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Transport {
    Tcp,
    Udp { checksummed: bool },
}

impl Transport {
    fn protocol(self) -> u8 {
        match self {
            Self::Tcp => protocol::TCP,
            Self::Udp { .. } => protocol::UDP,
        }
    }

    fn checksum(self) -> usize {
        match self {
            Self::Tcp => 16,
            Self::Udp { .. } => 6,
        }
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
struct SkBuff {
    before_ifindex: [u32; 10],
    ifindex: u32,
    tc_index: u32,
    cb: [u32; 5],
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

struct Run {
    action: i32,
    packet: Vec<u8>,
    trace: Trace,
}

struct Kernel {
    ebpf: Ebpf,
    _pins: Pins,
}

impl Kernel {
    fn new() -> Self {
        let pins = Pins::mount();
        let mut ebpf = EbpfLoader::new()
            .default_map_pin_directory(pins.directory.path())
            .load(virtax_network::edge_programs())
            .expect("the programs load");
        for program in Program::ALL {
            let classifier: &mut SchedClassifier = ebpf
                .program_mut(program.name())
                .expect("the program is in the object")
                .try_into()
                .expect("the program is a classifier");
            classifier.load().expect("the verifier accepts the program");
        }
        let mut kernel = Self { ebpf, _pins: pins };
        kernel.fill();
        kernel
    }

    fn fill(&mut self) {
        let config = Config {
            gateway: GATEWAY,
            mask: [255, 192, 0, 0],
            this: THIS_HOST,
            underlay: THIS_HOST,
            tunnel: TUNNEL,
            device: 0,
            mtu: 1450,
            servers: 0,
            flags: flags::TRACE,
            name_servers: [[0; 4]; MOST_NAME_SERVERS],
        };
        self.array(names::CONFIG)
            .set(0, &config, 0)
            .expect("config");

        let mut nets = self.hash::<Address, Net>(names::NETS);
        nets.insert(&MACHINE, &net(u32::from_ne_bytes(WORKER), place::THERE), 0)
            .expect("net");
        nets.insert(&LOCAL_MACHINE, &net(MACHINE_TAP, place::HERE), 0)
            .expect("net");

        let worker = Host {
            underlay: WORKER,
            kind: host::WORKER,
            _pad: [0; 3],
        };
        self.hash::<Address, Host>(names::UNDERLAYS)
            .insert(&WORKER, &worker, 0)
            .expect("underlay");

        let mut ports = self.hash::<PortKey, Public>(names::PUBLIC);
        for (port, transport, to, from) in [
            (GUARDED_PORT, protocol::TCP, MACHINE, Some(&[CALLERS][..])),
            (GUARDED_PORT, protocol::UDP, MACHINE, Some(&[CALLERS][..])),
            (OPEN_PORT, protocol::TCP, MACHINE, None),
            (CLOSED_PORT, protocol::TCP, MACHINE, Some(&[][..])),
            (
                MACHINES_PORT,
                protocol::TCP,
                MACHINE,
                Some(&[THE_MACHINE][..]),
            ),
            (
                MACHINES_PORT,
                protocol::UDP,
                MACHINE,
                Some(&[THE_MACHINE][..]),
            ),
            (LOCAL_PORT, protocol::TCP, LOCAL_MACHINE, None),
            (SAME_TARGET_PORT, protocol::TCP, MACHINE, None),
        ] {
            ports
                .insert(&key(PUBLIC, port, transport), &public(to, from), 0)
                .expect("public port");
        }
    }

    /// The programs told they are a single node's ingress node's.
    fn single_node(&mut self) {
        let mut config: Config = self.array(names::CONFIG).get(&0, 0).expect("config");
        config.flags |= flags::SINGLE_NODE;
        self.array(names::CONFIG)
            .set(0, &config, 0)
            .expect("config");
    }

    fn hash<K: Pod, V: Pod>(&mut self, name: &str) -> HashMap<&mut MapData, K, V> {
        HashMap::try_from(self.ebpf.map_mut(name).expect("the map is in the object"))
            .expect("the map is a hash")
    }

    fn array<V: Pod>(&mut self, name: &str) -> Array<&mut MapData, V> {
        Array::try_from(self.ebpf.map_mut(name).expect("the map is in the object"))
            .expect("the map is an array")
    }

    fn at_the_edge(&mut self, packet: &[u8]) -> Run {
        self.run(Program::AtTheEdge, packet, &SkBuff::default())
    }

    fn back_out(&mut self, packet: &[u8], wrapper: Address, wrapping: u32) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        self.run(Program::BackOut, packet, &context)
    }

    /// As [`Kernel::back_out`], for a packet the kernel coalesced from
    /// `segments` segments of `size` bytes each, as GRO does on the node.
    fn back_out_coalesced(
        &mut self,
        packet: &[u8],
        wrapper: Address,
        wrapping: u32,
        segments: u32,
        size: u32,
    ) -> Run {
        let mut context = SkBuff::default();
        context.cb[0] = u32::from_be_bytes(wrapper);
        context.cb[1] = wrapping;
        context.after_cb[GSO_SEGS] = segments;
        context.after_cb[GSO_SIZE] = size;
        self.run(Program::BackOut, packet, &context)
    }

    fn run(&mut self, program: Program, packet: &[u8], context: &SkBuff) -> Run {
        self.array(names::TRACE)
            .set(0, &UNTOUCHED, 0)
            .expect("trace");
        let classifier: &SchedClassifier = self
            .ebpf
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
            repeat: 1,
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
        let trace = self.array::<Trace>(names::TRACE).get(&0, 0).expect("trace");
        Run {
            action: attr.retval.cast_signed(),
            packet: out,
            trace,
        }
    }
}

fn net(place: u32, kind: u8) -> Net {
    Net {
        network: 1,
        at: 1,
        place,
        kind,
        moved: 0,
        _pad: [0; 2],
    }
}

fn key(address: Address, port: u16, protocol: u8) -> PortKey {
    PortKey {
        address,
        port: port.to_be_bytes(),
        protocol,
        _pad: 0,
    }
}

fn public(to: Address, from: Option<&[Block]>) -> Public {
    let mut blocks = [Block {
        address: [0; 4],
        mask: [0; 4],
    }; MOST_BLOCKS];
    let given = from.unwrap_or_default();
    blocks[..given.len()].copy_from_slice(given);
    Public {
        address: to,
        port: MACHINE_PORT.to_be_bytes(),
        everyone: u8::from(from.is_none()),
        count: u8::try_from(given.len()).expect("a count"),
        from: blocks,
    }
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

fn transport_sum(source: Address, destination: Address, protocol: u8, segment: &[u8]) -> u16 {
    let length = u32::try_from(segment.len()).expect("a segment size");
    fold(sum(&source) + sum(&destination) + u32::from(protocol) + length + sum(segment))
}

struct Ends {
    source: (Address, u16),
    destination: (Address, u16),
}

fn packet(transport: Transport, ends: &Ends) -> Vec<u8> {
    packet_carrying(transport, ends, b"hello, machine")
}

fn packet_carrying(transport: Transport, ends: &Ends, payload: &[u8]) -> Vec<u8> {
    let (source, source_port) = ends.source;
    let (destination, destination_port) = ends.destination;
    let mut segment = Vec::new();
    segment.extend_from_slice(&source_port.to_be_bytes());
    segment.extend_from_slice(&destination_port.to_be_bytes());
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
    let at = transport.checksum();
    if !matches!(transport, Transport::Udp { checksummed: false }) {
        let checksum = !transport_sum(source, destination, transport.protocol(), &segment);
        segment[at..at + 2].copy_from_slice(&checksum.to_be_bytes());
    }

    let length = u16::try_from(20 + segment.len()).expect("a packet size");
    let mut ip = vec![0x45, 0];
    ip.extend_from_slice(&length.to_be_bytes());
    ip.extend_from_slice(&[0, 1, 0x40, 0, 64, transport.protocol(), 0, 0]);
    ip.extend_from_slice(&source);
    ip.extend_from_slice(&destination);
    let checksum = !fold(sum(&ip));
    ip[10..12].copy_from_slice(&checksum.to_be_bytes());

    let mut frame = Vec::new();
    frame.extend_from_slice(&CARD_HARDWARE);
    frame.extend_from_slice(&CALLER_HARDWARE);
    frame.extend_from_slice(&0x0800u16.to_be_bytes());
    frame.extend_from_slice(&ip);
    frame.extend_from_slice(&segment);
    frame
}

fn inward(transport: Transport, from: Address, port: u16) -> Vec<u8> {
    inward_from(transport, (from, CALLER_PORT), port)
}

fn inward_from(transport: Transport, from: (Address, u16), port: u16) -> Vec<u8> {
    packet(
        transport,
        &Ends {
            source: from,
            destination: (PUBLIC, port),
        },
    )
}

fn answer(from: Address) -> Vec<u8> {
    answer_to(from, (CALLER, CALLER_PORT))
}

fn answer_to(from: Address, to: (Address, u16)) -> Vec<u8> {
    packet(
        Transport::Tcp,
        &Ends {
            source: (from, MACHINE_PORT),
            destination: to,
        },
    )
}

fn assert_carries(packet: &[u8], transport: Transport, ends: &Ends) {
    let ip = &packet[14..34];
    let segment = &packet[34..];
    assert_eq!(fold(sum(ip)), 0xffff, "the IP checksum holds");
    assert_eq!(ip[12..16], ends.source.0);
    assert_eq!(ip[16..20], ends.destination.0);
    assert_eq!(segment[..2], ends.source.1.to_be_bytes());
    assert_eq!(segment[2..4], ends.destination.1.to_be_bytes());
    let at = transport.checksum();
    if matches!(transport, Transport::Udp { checksummed: false }) {
        assert_eq!(segment[at..at + 2], [0, 0], "no UDP checksum stays none");
    } else {
        assert_eq!(
            transport_sum(
                ends.source.0,
                ends.destination.0,
                transport.protocol(),
                segment
            ),
            0xffff,
            "the transport checksum holds"
        );
    }
}

fn to_the_machine() -> Ends {
    Ends {
        source: (CALLER, CALLER_PORT),
        destination: (MACHINE, MACHINE_PORT),
    }
}

fn assert_wrapped_to_the_worker(run: &Run) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(run.trace.ifindex, TUNNEL);
    assert_eq!(run.trace.remote, WORKER);
    assert_eq!(run.trace.wrapped, wrapped::PUBLIC);
    assert_eq!(run.packet[..6], hardware(MACHINE));
    assert_eq!(run.packet[6..12], hardware(THIS_HOST));
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_caller_the_port_allows_reaches_the_machine_through_its_worker() {
    let mut kernel = Kernel::new();
    for transport in [
        Transport::Tcp,
        Transport::Udp { checksummed: true },
        Transport::Udp { checksummed: false },
    ] {
        let run = kernel.at_the_edge(&inward(transport, CALLER, GUARDED_PORT));
        assert_wrapped_to_the_worker(&run);
        assert_carries(&run.packet, transport, &to_the_machine());
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_caller_outside_the_ports_from_is_dropped() {
    let mut kernel = Kernel::new();
    let run = kernel.at_the_edge(&inward(Transport::Tcp, OTHER_CALLER, GUARDED_PORT));
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::BLOCKED);
}

/// Every packet the programs drop is counted by its reason, whether or not
/// tracing is on.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_dropped_packet_is_counted_by_its_reason() {
    let mut kernel = Kernel::new();
    let counted = |kernel: &mut Kernel| -> u64 {
        let map = kernel.ebpf.map(names::DROPS).expect("the drops' counts");
        let counts = aya::maps::PerCpuArray::<_, u64>::try_from(map).expect("per processor");
        counts
            .get(&reason::BLOCKED, 0)
            .expect("the blocked count")
            .iter()
            .sum()
    };
    let before = counted(&mut kernel);
    let run = kernel.at_the_edge(&inward(Transport::Tcp, OTHER_CALLER, GUARDED_PORT));
    assert_eq!(run.action, DROPPED);
    assert_eq!(
        counted(&mut kernel),
        before + 1,
        "the drop is counted as blocked"
    );
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_port_with_no_from_is_open_to_everyone() {
    let mut kernel = Kernel::new();
    let run = kernel.at_the_edge(&inward(Transport::Tcp, OTHER_CALLER, OPEN_PORT));
    assert_wrapped_to_the_worker(&run);
    let ends = Ends {
        source: (OTHER_CALLER, CALLER_PORT),
        destination: (MACHINE, MACHINE_PORT),
    };
    assert_carries(&run.packet, Transport::Tcp, &ends);
}

/// An entry of from inside the machines' block lets in a machine's call that
/// a worker handed across, its frame the machine's own, and no packet from
/// outside bearing that address: a frame from any other sender is no
/// machine's.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_entry_inside_the_machines_block_lets_in_a_machine_alone() {
    let mut kernel = Kernel::new();
    kernel.single_node();
    for transport in [Transport::Tcp, Transport::Udp { checksummed: true }] {
        let mut called = inward(transport, A_MACHINE, MACHINES_PORT);
        let run = kernel.at_the_edge(&called);
        assert_eq!(run.action, DROPPED, "from outside, {transport:?}");
        assert_eq!(run.trace.reason, reason::BLOCKED);
        called[6..12].copy_from_slice(&hardware(A_MACHINE));
        let run = kernel.at_the_edge(&called);
        assert_wrapped_to_the_worker(&run);
    }
}

/// The programs of a node of several nodes let nothing in by an entry
/// inside the machines' block, should one ever reach them, in any frame: a
/// machine's call arrives there under its worker's address.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn of_several_nodes_an_entry_inside_the_machines_block_lets_nothing_in() {
    let mut kernel = Kernel::new();
    let mut called = inward(Transport::Tcp, A_MACHINE, MACHINES_PORT);
    for sender in [CALLER_HARDWARE, hardware(A_MACHINE)] {
        called[6..12].copy_from_slice(&sender);
        let run = kernel.at_the_edge(&called);
        assert_eq!(run.action, DROPPED);
        assert_eq!(run.trace.reason, reason::BLOCKED);
    }
}

/// On a cluster of several nodes nothing from outside bears the very
/// address of one of its machines rightly: dropped, counted with its
/// reason, at a port that lets everyone in, at one whose from names others,
/// and at one this node answers itself, in any frame. An address of the
/// machines' block that no machine has is a caller's like any.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn of_several_nodes_a_machines_own_address_from_outside_is_dropped_whatever_from_says() {
    let mut kernel = Kernel::new();
    for machine in [MACHINE, LOCAL_MACHINE] {
        for port in [OPEN_PORT, GUARDED_PORT, ITS_OWN_PORT] {
            let mut called = inward(Transport::Tcp, machine, port);
            for sender in [CALLER_HARDWARE, hardware(machine)] {
                called[6..12].copy_from_slice(&sender);
                let run = kernel.at_the_edge(&called);
                assert_eq!(run.action, DROPPED, "{machine:?} at {port}");
                assert_eq!(run.trace.reason, reason::MACHINES_ADDRESS_FROM_OUTSIDE);
            }
        }
    }
    let run = kernel.at_the_edge(&inward(Transport::Tcp, A_MACHINE, OPEN_PORT));
    assert_wrapped_to_the_worker(&run);
}

/// On a single node a machine's call comes across from the worker in its
/// own frame, and is carried as any call; its address in any other frame is
/// from outside, and dropped.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn on_a_single_node_a_machines_own_address_is_taken_only_in_its_own_frame() {
    let mut kernel = Kernel::new();
    kernel.single_node();
    let mut called = inward(Transport::Tcp, LOCAL_MACHINE, OPEN_PORT);
    let run = kernel.at_the_edge(&called);
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::MACHINES_ADDRESS_FROM_OUTSIDE);
    called[6..12].copy_from_slice(&hardware(LOCAL_MACHINE));
    let run = kernel.at_the_edge(&called);
    assert_wrapped_to_the_worker(&run);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_port_whose_from_is_empty_lets_no_one_in() {
    let mut kernel = Kernel::new();
    let run = kernel.at_the_edge(&inward(Transport::Tcp, CALLER, CLOSED_PORT));
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::BLOCKED);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_port_to_a_machine_on_this_node_goes_to_its_tap() {
    let mut kernel = Kernel::new();
    let run = kernel.at_the_edge(&inward(Transport::Tcp, CALLER, LOCAL_PORT));
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(run.trace.ifindex, MACHINE_TAP);
    assert_eq!(run.packet[..6], hardware(LOCAL_MACHINE));
    assert_eq!(run.packet[6..12], hardware(GATEWAY));
    let ends = Ends {
        source: (CALLER, CALLER_PORT),
        destination: (LOCAL_MACHINE, MACHINE_PORT),
    };
    assert_carries(&run.packet, Transport::Tcp, &ends);
    let flow = FlowKey {
        machine: LOCAL_MACHINE,
        caller: CALLER,
        machine_port: MACHINE_PORT.to_be_bytes(),
        caller_port: CALLER_PORT.to_be_bytes(),
        protocol: protocol::TCP,
        _pad: [0; 3],
    };
    let through = kernel
        .hash::<FlowKey, Through>(names::FLOWS)
        .get(&flow, 0)
        .expect("the machine's answers go back through this node");
    assert_eq!(through.ingress, THIS_HOST);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_is_for_no_public_port_passes_untouched() {
    let mut kernel = Kernel::new();
    for packet in [
        inward(Transport::Tcp, CALLER, 9999),
        inward(Transport::Udp { checksummed: true }, CALLER, 6082),
        packet(
            Transport::Tcp,
            &Ends {
                source: (CALLER, CALLER_PORT),
                destination: (THIS_HOST, GUARDED_PORT),
            },
        ),
    ] {
        let run = kernel.at_the_edge(&packet);
        assert_eq!(run.action, PASSED);
        assert_eq!(run.packet, packet);
    }
}

fn outside_network() {
    let script = format!(
        "set -e
        ip link set lo up
        ip link add edge0 index {CARD} address 02:00:00:00:00:01 type bridge
        ip link set edge0 up
        ip address add 198.51.100.1/24 dev edge0
        ip neighbour replace 198.51.100.9 lladdr 02:00:00:00:00:09 dev edge0 nud permanent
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

fn assert_left(run: &Run, under: u16, to: (Address, u16)) {
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(run.trace.ifindex, CARD);
    assert_eq!(run.trace.remote, to.0);
    assert_eq!(run.packet[..6], CALLER_HARDWARE);
    assert_eq!(run.packet[6..12], CARD_HARDWARE);
    let ends = Ends {
        source: (PUBLIC, under),
        destination: to,
    };
    assert_carries(&run.packet, Transport::Tcp, &ends);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machines_answer_leaves_under_the_public_port() {
    outside_network();
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    let run = kernel.back_out(&answer(MACHINE), WORKER, wrapped::PUBLIC);
    assert_left(&run, GUARDED_PORT, (CALLER, CALLER_PORT));
}

/// A machine's answer the node's kernel coalesced from two full segments,
/// longer than the card carries as one, leaves all the same: the card is
/// asked whether each segment fits, not the whole.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_machines_answer_coalesced_from_full_segments_leaves_under_the_public_port() {
    outside_network();
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    let segment: usize = 1398;
    let coalesced = packet_carrying(
        Transport::Tcp,
        &Ends {
            source: (MACHINE, MACHINE_PORT),
            destination: (CALLER, CALLER_PORT),
        },
        &vec![0x5a; 2 * segment],
    );
    assert!(coalesced.len() > 1514, "longer than the card's frames");
    let run = kernel.back_out_coalesced(
        &coalesced,
        WORKER,
        wrapped::PUBLIC,
        2,
        u32::try_from(segment).expect("a segment size"),
    );
    assert_eq!(
        run.action, REDIRECTED,
        "the coalesced answer is sent on, not dropped: {:?}",
        run.trace.reason
    );
    assert_eq!(run.trace.ifindex, CARD);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn two_ports_to_one_target_each_answer_under_the_port_its_call_came_to() {
    outside_network();
    let mut kernel = Kernel::new();
    let first = (CALLER, CALLER_PORT);
    let second = (CALLER, CALLER_PORT + 1);
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward_from(
        Transport::Tcp,
        first,
        OPEN_PORT,
    )));
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward_from(
        Transport::Tcp,
        second,
        SAME_TARGET_PORT,
    )));
    let run = kernel.back_out(&answer_to(MACHINE, second), WORKER, wrapped::PUBLIC);
    assert_left(&run, SAME_TARGET_PORT, second);
    let run = kernel.back_out(&answer_to(MACHINE, first), WORKER, wrapped::PUBLIC);
    assert_left(&run, OPEN_PORT, first);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_with_no_route_out_is_dropped() {
    // SAFETY: unshare has no memory preconditions; it moves only this thread into a network namespace of its own.
    let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
    assert_eq!(unshared, 0);
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    let run = kernel.back_out(&answer(MACHINE), WORKER, wrapped::PUBLIC);
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::NO_ROUTE);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_not_wrapped_by_a_host_is_dropped() {
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    let run = kernel.back_out(&answer(MACHINE), STRANGER, wrapped::PUBLIC);
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::UNKNOWN_SOURCE);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_to_no_call_that_came_in_is_dropped() {
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    for packet in [
        answer_to(MACHINE, (CALLER, CALLER_PORT + 1)),
        answer_to(MACHINE, (OTHER_CALLER, CALLER_PORT)),
        answer(LOCAL_MACHINE),
    ] {
        let run = kernel.back_out(&packet, WORKER, wrapped::PUBLIC);
        assert_eq!(run.action, DROPPED);
        assert_eq!(run.trace.reason, reason::NO_ROUTE);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_after_its_port_is_closed_is_dropped() {
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(Transport::Tcp, CALLER, OPEN_PORT)));
    kernel
        .hash::<PortKey, Public>(names::PUBLIC)
        .remove(&key(PUBLIC, OPEN_PORT, protocol::TCP))
        .expect("the port closes");
    let run = kernel.back_out(&answer(MACHINE), WORKER, wrapped::PUBLIC);
    assert_eq!(run.action, DROPPED);
    assert_eq!(run.trace.reason, reason::NO_ROUTE);
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_is_not_marked_as_an_answer_goes_to_the_next_program_even_from_a_target() {
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    for packet in [answer(MACHINE), answer(LOCAL_MACHINE), answer(GATEWAY)] {
        for wrapping in [wrapped::NORMAL, wrapped::SENT_ON] {
            let run = kernel.back_out(&packet, WORKER, wrapping);
            assert_eq!(run.action, NEXT);
            assert_eq!(run.packet, packet);
        }
    }
}

fn to_the_address(protocol: u8, segment: &[u8]) -> Vec<u8> {
    let length = u16::try_from(20 + segment.len()).expect("a packet size");
    let mut ip = vec![0x45, 0];
    ip.extend_from_slice(&length.to_be_bytes());
    ip.extend_from_slice(&[0, 1, 0x40, 0, 64, protocol, 0, 0]);
    ip.extend_from_slice(&CALLER);
    ip.extend_from_slice(&PUBLIC);
    let checksum = !fold(sum(&ip));
    ip[10..12].copy_from_slice(&checksum.to_be_bytes());
    let mut frame = Vec::new();
    frame.extend_from_slice(&CARD_HARDWARE);
    frame.extend_from_slice(&CALLER_HARDWARE);
    frame.extend_from_slice(&0x0800u16.to_be_bytes());
    frame.extend_from_slice(&ip);
    frame.extend_from_slice(segment);
    frame
}

fn later_fragment(mut frame: Vec<u8>) -> Vec<u8> {
    frame[20..22].copy_from_slice(&[0x00, 0x10]);
    frame[24..26].copy_from_slice(&[0, 0]);
    let checksum = !fold(sum(&frame[14..34]));
    frame[24..26].copy_from_slice(&checksum.to_be_bytes());
    frame
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn at_an_address_with_public_ports_every_port_not_given_out_is_left_to_the_host() {
    let mut kernel = Kernel::new();
    assert_wrapped_to_the_worker(&kernel.at_the_edge(&inward(
        Transport::Tcp,
        CALLER,
        GUARDED_PORT,
    )));
    let echo = [8, 0, 0xf7, 0xfe, 0, 1, 0, 0];
    for packet in [
        inward(Transport::Tcp, CALLER, 22),
        inward(Transport::Tcp, OTHER_CALLER, 22),
        inward(Transport::Tcp, CALLER, 25),
        inward(Transport::Udp { checksummed: true }, CALLER, 53),
        inward(Transport::Udp { checksummed: true }, CALLER, OPEN_PORT),
        inward(Transport::Udp { checksummed: true }, CALLER, LOCAL_PORT),
        to_the_address(protocol::ICMP, &echo),
        later_fragment(inward(Transport::Tcp, CALLER, GUARDED_PORT)),
    ] {
        let run = kernel.at_the_edge(&packet);
        assert_eq!(run.action, PASSED);
        assert_eq!(run.packet, packet);
    }
}

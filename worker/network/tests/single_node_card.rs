//! The single node's program on the host's card, run as the kernel runs it.

use std::ffi::CString;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::ffi::OsStrExt;

use aya::maps::{Array, HashMap};
use aya::programs::SchedClassifier;
use aya::{Ebpf, EbpfLoader};
use tempfile::TempDir;
use virtax_network_maps::{
    Address, Hardware, MOST_SPANS, PortSpan, SingleNodeConfig, hardware, protocol, single_node_port,
};

// TC_ACT_REDIRECT of linux/pkt_cls.h; BPF_PROG_TEST_RUN in linux/bpf.h.
const REDIRECTED: u32 = 7;
const TEST_RUN: libc::c_long = 10;

const PUBLIC: Address = [203, 0, 113, 10];
const PEER: Hardware = [0x02, 0, 0, 0, 0, 0x77];
const CARD: Hardware = [0x02, 0, 0, 0, 0, 0x01];
const FROM_THE_CARD: Hardware = [0x02, 0x01, 0, 0, 0, 0];
/// An address of the cluster's machines' block, as a packet from outside
/// may bear one.
const A_MACHINE: Address = [10, 64, 0, 9];

struct Pins(TempDir);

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
        assert_eq!(mounted, 0, "{}", std::io::Error::last_os_error());
        Self(directory)
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        let path = CString::new(self.0.path().as_os_str().as_bytes()).expect("a path");
        // SAFETY: the path is a NUL-terminated string that outlives the call.
        unsafe { libc::umount2(path.as_ptr(), libc::MNT_DETACH) };
    }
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

fn loaded(pins: &Pins) -> Ebpf {
    let mut ebpf = EbpfLoader::new()
        .default_map_pin_directory(pins.0.path())
        .load(virtax_network::single_node_programs())
        .expect("the programs load");
    let classifier: &mut SchedClassifier = ebpf
        .program_mut("to_the_ingress")
        .expect("the program is in the object")
        .try_into()
        .expect("a classifier");
    classifier.load().expect("the verifier accepts it");
    let config = SingleNodeConfig {
        address: PUBLIC,
        veth: 77,
        card: 7,
        peer: PEER,
        _pad: [0; 2],
        spans: 0,
        added_spans: 0,
        given: [PortSpan::default(); MOST_SPANS],
        added: [PortSpan::default(); MOST_SPANS],
    };
    Array::try_from(
        ebpf.map_mut("VIRTAX_SINGLE_NODE_CONFIG")
            .expect("the config"),
    )
    .expect("an array")
    .set(0, &config, 0)
    .expect("the config is set");
    HashMap::<_, u32, u8>::try_from(ebpf.map_mut("VIRTAX_SINGLE_NODE_PORTS").expect("the ports"))
        .expect("a hash")
        .insert(&single_node_port(protocol::TCP, 443), &1, 0)
        .expect("443 is handed across");
    ebpf
}

/// A TCP segment from `source` to the public address's 443, in a frame from
/// `sender` to the card.
fn call(source: Address, sender: Hardware) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&CARD);
    frame.extend_from_slice(&sender);
    frame.extend_from_slice(&[0x08, 0x00]);
    frame.extend_from_slice(&[0x45, 0, 0, 40, 0, 1, 0x40, 0, 64, protocol::TCP, 0, 0]);
    frame.extend_from_slice(&source);
    frame.extend_from_slice(&PUBLIC);
    frame.extend_from_slice(&40000u16.to_be_bytes());
    frame.extend_from_slice(&443u16.to_be_bytes());
    frame.extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 0, 0x50, 0x02, 0xff, 0xff, 0, 0, 0, 0]);
    frame
}

fn run(ebpf: &Ebpf, packet: &[u8]) -> (u32, Vec<u8>) {
    let classifier: &SchedClassifier = ebpf
        .program("to_the_ingress")
        .expect("the program")
        .try_into()
        .expect("a classifier");
    let fd = classifier.fd().expect("loaded").as_fd().as_raw_fd();
    let mut out = vec![0u8; 512];
    let mut attr = TestRun {
        program: u32::try_from(fd).expect("a descriptor"),
        size_in: u32::try_from(packet.len()).expect("a size"),
        size_out: u32::try_from(out.len()).expect("a size"),
        data_in: packet.as_ptr() as u64,
        data_out: out.as_mut_ptr() as u64,
        repeat: 1,
        ..TestRun::default()
    };
    // SAFETY: attr is a BPF_PROG_TEST_RUN request whose pointers address live buffers of the sizes it gives.
    let ran =
        unsafe { libc::syscall(libc::SYS_bpf, TEST_RUN, &raw mut attr, size_of::<TestRun>()) };
    assert_eq!(ran, 0, "{}", std::io::Error::last_os_error());
    out.truncate(usize::try_from(attr.size_out).expect("a size"));
    (attr.retval, out)
}

/// What comes in on the card for a port the host hands across goes into the
/// ingress node's namespace for its end of the veth, and from no machine's
/// hardware: a packet from outside bearing a machine's address, its frame
/// made to look a machine's own, is not taken for a machine's call there.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_comes_from_the_card_goes_across_from_no_machine() {
    let pins = Pins::mount();
    let ebpf = loaded(&pins);
    for sender in [CARD, hardware(A_MACHINE)] {
        let (action, packet) = run(&ebpf, &call(A_MACHINE, sender));
        assert_eq!(action, REDIRECTED);
        assert_eq!(packet[..6], PEER, "for the namespace's end");
        assert_eq!(packet[6..12], FROM_THE_CARD, "from no machine");
        assert_ne!(packet[6..12], hardware(A_MACHINE));
    }
}

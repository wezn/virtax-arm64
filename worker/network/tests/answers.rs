//! Public ports whose answers leave from the worker: the ingress node names
//! the public port in the Geneve option, the worker keeps it for the flow
//! when the port's address lies in its own ranges whose answers leave from
//! it, and sends the machine's answers out of its own card under it.

mod bench;

use aya::Pod;
use aya::maps::PerCpuArray;
use bench::{
    Bench, CALLER, CALLER_HARDWARE, CALLER_PORT, CARD, CARD_HARDWARE, DEVICE, GUARDED_PORT,
    INGRESS, MACHINE, MACHINE_PORT, OTHER_PUBLIC, OTHER_WORKER, PUBLIC, Run, SAME_TARGET_PORT,
    Transport, UNREACHABLE, WORKER, answer, array, call, checksums_right, hash, outside_network,
    port_key, wrapped_call,
};
use virtax_network_maps::{
    Address, Back, Block, Blocks, FlowKey, MOST_BLOCKS, Pointed, PortKey, Public, names, option,
    protocol, reason, wrapped,
};

const REDIRECTED: i32 = 7;

const UDP: Transport = Transport::Udp { checksummed: true };
const BARE_UDP: Transport = Transport::Udp { checksummed: false };

/// The public option as the ingress node's program leaves it in its slot.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct PublicOption {
    class: [u8; 2],
    kind: u8,
    words: u8,
    address: Address,
    port: [u8; 2],
    pad: [u8; 2],
}

// SAFETY: repr(C), bytes only, every padding byte a named field.
unsafe impl Pod for PublicOption {}

fn option_for(port: u16) -> PublicOption {
    PublicOption {
        class: option::CLASS.to_be_bytes(),
        kind: option::PUBLIC,
        words: option::PUBLIC_WORDS,
        address: PUBLIC,
        port: port.to_be_bytes(),
        pad: [0; 2],
    }
}

fn block(address: Address, prefix: u32) -> Block {
    Block {
        address,
        mask: (u32::MAX << (32 - prefix)).to_be_bytes(),
    }
}

fn flow(transport: Transport, caller: (Address, u16)) -> FlowKey {
    FlowKey {
        machine: MACHINE,
        caller: caller.0,
        machine_port: MACHINE_PORT.to_be_bytes(),
        caller_port: caller.1.to_be_bytes(),
        protocol: transport.protocol(),
        _pad: [0; 3],
    }
}

impl Bench {
    /// Has the ingress node's public port `port` at [`PUBLIC`] have its
    /// answers leave from the worker.
    fn answers_leave_from_the_worker(&mut self, port: u16, protocol: u8) {
        hash::<PortKey, u8>(&mut self.edge, names::FROM_WORKER)
            .insert(&port_key(PUBLIC, port, protocol), &1, 0)
            .expect("from the worker");
    }

    /// Has the worker's own ranges whose answers leave from it be `blocks`.
    fn answered_from(&mut self, given: &[Block]) {
        let mut blocks = Blocks {
            count: u8::try_from(given.len()).expect("few blocks"),
            _pad: [0; 3],
            blocks: [Block {
                address: [0; 4],
                mask: [0; 4],
            }; MOST_BLOCKS],
        };
        blocks.blocks[..given.len()].copy_from_slice(given);
        array(&mut self.worker, names::ANSWERED_FROM)
            .set(0, &blocks, 0)
            .expect("answered from");
        self.pointed_as_the_edge_has_them();
    }

    /// Has the worker's view of the ports be the ingress node's own: each
    /// public port pointing at the machine's port the edge sends it to.
    fn pointed_as_the_edge_has_them(&mut self) {
        let ports: Vec<(PortKey, Public)> = hash::<PortKey, Public>(&mut self.edge, names::PUBLIC)
            .iter()
            .collect::<Result<_, _>>()
            .expect("the public ports");
        let mut view = hash::<Pointed, u8>(&mut self.worker, names::POINTED);
        for (port, to) in ports {
            view.insert(
                &Pointed {
                    machine: to.address,
                    public: port.address,
                    machine_port: to.port,
                    public_port: port.port,
                    protocol: port.protocol,
                    _pad: [0; 3],
                },
                &1,
                0,
            )
            .expect("a port in the worker's view");
        }
    }

    fn option(&mut self) -> Option<PublicOption> {
        let slots = PerCpuArray::<_, PublicOption>::try_from(
            self.edge
                .map_mut("VIRTAX_OPTION")
                .expect("the option's slot"),
        )
        .expect("per processor");
        slots
            .get(&0, 0)
            .expect("the slot")
            .iter()
            .copied()
            .find(|slot| *slot != PublicOption::default())
    }

    fn clear_option(&mut self) {
        let mut slots = PerCpuArray::<_, PublicOption>::try_from(
            self.edge
                .map_mut("VIRTAX_OPTION")
                .expect("the option's slot"),
        )
        .expect("per processor");
        let cpus = aya::util::nr_cpus().expect("the processors");
        let empty = aya::maps::PerCpuValues::try_from(vec![
            PublicOption::default();
            usize::try_from(cpus.get())
                .expect("a count")
        ])
        .expect("a value per processor");
        slots.set(0, empty, 0).expect("cleared");
    }

    fn answer_kept(&mut self, flow: &FlowKey) -> Option<Back> {
        hash::<FlowKey, Back>(&mut self.worker, names::ANSWERS)
            .get(flow, 0)
            .ok()
    }

    fn counted(&mut self, why: u32) -> u64 {
        let counts = PerCpuArray::<_, u64>::try_from(
            self.worker.map(names::DROPS).expect("the drops' counts"),
        )
        .expect("per processor");
        counts.get(&why, 0).expect("the count").iter().sum()
    }

    fn not_ours(&mut self) -> u64 {
        self.counted(reason::ANSWER_NOT_OURS)
    }

    /// The ingress node wraps a call from `caller` to the worker, naming
    /// the public port `public`, as for a port whose answers leave from the
    /// worker.
    fn wrapped_naming(
        &mut self,
        transport: Transport,
        caller: (Address, u16),
        public: (Address, u16),
    ) -> Run {
        self.sent_to_the_worker(
            &wrapped_call(transport, caller),
            INGRESS,
            wrapped::PUBLIC,
            [0; 4],
            public,
        )
    }
}

fn assert_delivered(run: &Run) {
    assert_eq!(run.action, REDIRECTED, "{:?}", run.trace);
    assert_eq!(run.trace.ifindex, bench::MACHINE_TAP);
}

fn assert_left_from_the_worker(run: &Run, transport: Transport, under: u16, to: (Address, u16)) {
    assert_eq!(run.action, REDIRECTED, "{:?}", run.trace);
    assert_eq!(run.trace.ifindex, CARD, "out of the worker's card");
    assert_eq!(run.trace.wrapped, 0, "not wrapped");
    assert_eq!(run.packet[..6], CALLER_HARDWARE);
    assert_eq!(run.packet[6..12], CARD_HARDWARE);
    assert_eq!(run.packet[26..30], PUBLIC, "under the public address");
    assert_eq!(run.packet[30..34], to.0);
    assert_eq!(
        run.packet[34..36],
        under.to_be_bytes(),
        "under the public port"
    );
    assert_eq!(run.packet[36..38], to.1.to_be_bytes());
    assert!(checksums_right(&run.packet), "checksums stay right");
    if let Transport::Udp { checksummed: false } = transport {
        assert_eq!(
            run.packet[40..42],
            [0, 0],
            "a datagram without a checksum stays without"
        );
    }
}

fn assert_through_the_ingress_node(run: &Run, sent: &[u8]) {
    assert_eq!(run.action, REDIRECTED, "{:?}", run.trace);
    assert_eq!(run.trace.remote, INGRESS);
    assert_eq!(run.trace.wrapped, wrapped::PUBLIC);
    assert_eq!(run.packet, sent, "untouched");
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_ingress_node_names_the_public_port_only_for_ports_whose_answers_leave_from_the_worker() {
    let mut bench = Bench::new();
    let mut before = Bench::new();
    bench.answers_leave_from_the_worker(GUARDED_PORT, protocol::TCP);
    bench.answers_leave_from_the_worker(SAME_TARGET_PORT, protocol::TCP);
    for port in [GUARDED_PORT, SAME_TARGET_PORT] {
        let packet = call(Transport::Tcp, (CALLER, CALLER_PORT), (PUBLIC, port));
        bench.clear_option();
        let run = bench.at_the_edge(&packet);
        assert_eq!(bench.option(), Some(option_for(port)), "port {port}");
        assert_eq!(
            run,
            before.at_the_edge(&packet),
            "the packet goes to the worker as it does when its answers go back through this node"
        );
    }
    bench.clear_option();
    let run = bench.at_the_edge(&call(UDP, (CALLER, CALLER_PORT), (PUBLIC, GUARDED_PORT)));
    assert_eq!(run.action, REDIRECTED);
    assert_eq!(bench.option(), None, "the UDP port says nothing");
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_leaves_from_the_worker_under_the_public_port_its_call_came_to() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    for (transport, caller_port) in [(Transport::Tcp, 40000), (UDP, 40001), (BARE_UDP, 40002)] {
        let caller = (CALLER, caller_port);
        assert_delivered(&bench.wrapped_naming(transport, caller, (PUBLIC, GUARDED_PORT)));
        let run = bench.sent_by_the_machine(&answer(transport, MACHINE_PORT, caller));
        assert_left_from_the_worker(&run, transport, GUARDED_PORT, caller);
    }
}

/// A call wrapped under a public port the worker's view does not have
/// pointing at the machine, as an ingress node that has not heard yet
/// still sends it, keeps nothing to answer under: the answer goes back
/// through the ingress node, and a flow answered from the worker before
/// goes back that way too once the port is out of the view.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_call_under_a_port_the_workers_view_does_not_have_gives_nothing_to_answer_under() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let kept = (CALLER, 40000);
    assert_delivered(&bench.wrapped_naming(Transport::Tcp, kept, (PUBLIC, GUARDED_PORT)));
    assert!(bench.answer_kept(&flow(Transport::Tcp, kept)).is_some());
    for protocol in [protocol::TCP, protocol::UDP] {
        hash::<Pointed, u8>(&mut bench.worker, names::POINTED)
            .remove(&Pointed {
                machine: MACHINE,
                public: PUBLIC,
                machine_port: MACHINE_PORT.to_be_bytes(),
                public_port: GUARDED_PORT.to_be_bytes(),
                protocol,
                _pad: [0; 3],
            })
            .expect("the port out of the view");
    }
    hash::<FlowKey, Back>(&mut bench.worker, names::ANSWERS)
        .remove(&flow(Transport::Tcp, kept))
        .expect("forgotten, as the worker's apply does");
    for (transport, caller) in [
        (Transport::Tcp, kept),
        (Transport::Tcp, (CALLER, 40001)),
        (UDP, (CALLER, 40002)),
    ] {
        assert_delivered(&bench.wrapped_naming(transport, caller, (PUBLIC, GUARDED_PORT)));
        assert_eq!(
            bench.answer_kept(&flow(transport, caller)),
            None,
            "{caller:?}"
        );
        let sent = answer(transport, MACHINE_PORT, caller);
        assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn two_public_ports_to_one_machine_port_each_answer_under_their_own() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let first = (CALLER, 40000);
    let second = (CALLER, 40001);
    bench.wrapped_naming(Transport::Tcp, first, (PUBLIC, GUARDED_PORT));
    bench.wrapped_naming(Transport::Tcp, second, (PUBLIC, SAME_TARGET_PORT));
    let run = bench.sent_by_the_machine(&answer(Transport::Tcp, MACHINE_PORT, first));
    assert_left_from_the_worker(&run, Transport::Tcp, GUARDED_PORT, first);
    let run = bench.sent_by_the_machine(&answer(Transport::Tcp, MACHINE_PORT, second));
    assert_left_from_the_worker(&run, Transport::Tcp, SAME_TARGET_PORT, second);
}

/// A public address outside the worker's own ranges whose answers leave
/// from it is not sent from: the answer goes back through the ingress node,
/// and the option is counted as not this worker's.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_option_naming_an_address_outside_the_workers_ranges_is_refused_and_counted() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let caller = (CALLER, CALLER_PORT);
    let counted = bench.not_ours();
    assert_delivered(&bench.wrapped_naming(Transport::Tcp, caller, (OTHER_PUBLIC, GUARDED_PORT)));
    assert_eq!(
        bench.not_ours(),
        counted + 1,
        "counted as not this worker's"
    );
    assert_eq!(bench.answer_kept(&flow(Transport::Tcp, caller)), None);
    let sent = answer(Transport::Tcp, MACHINE_PORT, caller);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
}

/// Only a packet an ingress node wrapped as public may name a public port:
/// one a worker wrapped, or sent on, is delivered as before, its option
/// ignored and counted, and its answers do not leave under the address.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_option_on_a_packet_no_ingress_node_wrapped_as_public_is_refused_and_counted() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    for (caller, wrapping, ingress) in [
        ((CALLER, 40000), wrapped::PUBLIC, [0; 4]),
        ((CALLER, 40001), wrapped::SENT_ON, [0; 4]),
        ((CALLER, 40002), wrapped::NORMAL, [0; 4]),
    ] {
        let counted = bench.not_ours();
        let run = bench.sent_to_the_worker(
            &wrapped_call(Transport::Tcp, caller),
            OTHER_WORKER,
            wrapping,
            ingress,
            (PUBLIC, GUARDED_PORT),
        );
        assert_delivered(&run);
        assert_eq!(bench.not_ours(), counted + 1, "wrapped as {wrapping}");
        assert_eq!(bench.answer_kept(&flow(Transport::Tcp, caller)), None);
        let run = bench.sent_by_the_machine(&answer(Transport::Tcp, MACHINE_PORT, caller));
        assert_ne!(
            run.trace.ifindex, CARD,
            "not sent out under the public address"
        );
        assert_eq!(run.packet[26..30], MACHINE, "untouched");
    }
}

#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn what_the_machine_opens_itself_leaves_as_before() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let caller = (CALLER, CALLER_PORT);
    bench.wrapped_naming(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT));
    for sent in [
        answer(Transport::Tcp, 50000, caller),
        answer(Transport::Tcp, MACHINE_PORT, (CALLER, 40999)),
        answer(UDP, MACHINE_PORT, caller),
    ] {
        let run = bench.sent_by_the_machine(&sent);
        assert_eq!(
            run.trace.ifindex, DEVICE,
            "into the host, under the worker's address"
        );
        assert_eq!(run.packet, sent);
    }
}

/// A packet of the flow too big to carry the option, which the ingress
/// node sends without it, leaves what the worker learned as it is: the
/// flow's answers go on leaving from the worker.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_packet_too_big_for_the_option_leaves_what_the_worker_learned_for_its_flow() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let caller = (CALLER, CALLER_PORT);
    bench.wrapped_naming(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT));
    for length in [1439, 1450] {
        let run = bench.sent_to_the_worker(
            &wrapped_of_length(caller, length),
            INGRESS,
            wrapped::PUBLIC,
            [0; 4],
            ([0; 4], 0),
        );
        assert_delivered(&run);
        assert!(
            bench.answer_kept(&flow(Transport::Tcp, caller)).is_some(),
            "{length} bytes"
        );
    }
    let run = bench.sent_by_the_machine(&answer(Transport::Tcp, MACHINE_PORT, caller));
    assert_left_from_the_worker(&run, Transport::Tcp, GUARDED_PORT, caller);
}

/// A caller that reuses its address and port to call, through a public port
/// whose answers go back through the ingress node, the same machine port it
/// once called through a port whose answers left from the worker: the packet
/// could have carried the option and did not, so its answers go back through
/// the ingress node, never under the old public port.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_caller_reusing_its_port_through_a_port_answered_through_the_ingress_node_is_answered_there() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let caller = (CALLER, CALLER_PORT);
    bench.wrapped_naming(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT));
    for length in [54, 1438] {
        bench.wrapped_naming(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT));
        let run = bench.sent_to_the_worker(
            &wrapped_of_length(caller, length),
            INGRESS,
            wrapped::PUBLIC,
            [0; 4],
            ([0; 4], 0),
        );
        assert_delivered(&run);
        assert_eq!(
            bench.answer_kept(&flow(Transport::Tcp, caller)),
            None,
            "{length} bytes could have carried the option"
        );
        let sent = answer(Transport::Tcp, MACHINE_PORT, caller);
        assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
    }
}

/// A range switched back to through-ingress on the ingress node alone: its
/// next call that fits the option comes without it, and from then on the
/// flow's answers go back through the ingress node. What the ingress node
/// wraps is what the worker is given, option and all.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_port_switched_back_on_the_ingress_node_has_its_flows_answered_through_it_again() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    bench.answers_leave_from_the_worker(GUARDED_PORT, protocol::TCP);
    let caller = (CALLER, CALLER_PORT);
    let through = |bench: &mut Bench| {
        bench.clear_option();
        let run = bench.at_the_edge(&call(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT)));
        assert_eq!(run.action, REDIRECTED);
        let public = bench.option().map_or(([0; 4], 0), |option| {
            (option.address, u16::from_be_bytes(option.port))
        });
        assert_delivered(&bench.sent_to_the_worker(
            &run.packet,
            INGRESS,
            wrapped::PUBLIC,
            [0; 4],
            public,
        ));
    };
    through(&mut bench);
    let run = bench.sent_by_the_machine(&answer(Transport::Tcp, MACHINE_PORT, caller));
    assert_left_from_the_worker(&run, Transport::Tcp, GUARDED_PORT, caller);

    hash::<PortKey, u8>(&mut bench.edge, names::FROM_WORKER)
        .remove(&port_key(PUBLIC, GUARDED_PORT, protocol::TCP))
        .expect("switched back");
    through(&mut bench);
    assert_eq!(bench.answer_kept(&flow(Transport::Tcp, caller)), None);
    let sent = answer(Transport::Tcp, MACHINE_PORT, caller);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
}

/// What the ingress node wraps to the worker for a call from `caller` whose
/// IP packet is `length` bytes.
fn wrapped_of_length(caller: (Address, u16), length: usize) -> Vec<u8> {
    bench::packet(
        (
            virtax_network_maps::hardware(WORKER),
            virtax_network_maps::hardware(MACHINE),
        ),
        Transport::Tcp,
        caller,
        (MACHINE, MACHINE_PORT),
        &vec![0x5a; length - 40],
    )
}

/// An answer the worker has no route out for goes back through the ingress
/// node, untouched, and is counted as carried back for want of a route.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_answer_with_no_route_out_of_the_worker_goes_back_through_the_ingress_node_counted() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let far = (UNREACHABLE, CALLER_PORT);
    bench.wrapped_naming(Transport::Tcp, far, (PUBLIC, GUARDED_PORT));
    assert!(bench.answer_kept(&flow(Transport::Tcp, far)).is_some());
    let counted = bench.counted(reason::ANSWER_NO_ROUTE);
    let sent = answer(Transport::Tcp, MACHINE_PORT, far);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
    assert_eq!(bench.counted(reason::ANSWER_NO_ROUTE), counted + 1);
}

/// When the worker's ranges whose answers leave from it shrink, a live
/// flow's answers stop leaving under an address no longer among them at
/// once, even with another block left and the flow's entry still there.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn an_address_taken_out_of_the_workers_ranges_is_no_longer_sent_from() {
    outside_network();
    let mut bench = Bench::new();
    let still = block([203, 0, 113, 99], 32);
    bench.answered_from(&[block(PUBLIC, 32), still]);
    let caller = (CALLER, CALLER_PORT);
    bench.wrapped_naming(UDP, caller, (PUBLIC, GUARDED_PORT));
    let run = bench.sent_by_the_machine(&answer(UDP, MACHINE_PORT, caller));
    assert_left_from_the_worker(&run, UDP, GUARDED_PORT, caller);

    bench.answered_from(&[still]);
    assert!(
        bench.answer_kept(&flow(UDP, caller)).is_some(),
        "the entry is still there"
    );
    let sent = answer(UDP, MACHINE_PORT, caller);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);

    bench.answered_from(&[]);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
}

/// The worker's own address is never what the public port names: the
/// option is honoured only for its ranges, whatever the ingress node says.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_worker_with_no_ranges_whose_answers_leave_from_it_honours_no_option() {
    outside_network();
    let mut bench = Bench::new();
    let caller = (CALLER, CALLER_PORT);
    let counted = bench.not_ours();
    bench.wrapped_naming(Transport::Tcp, caller, (WORKER, GUARDED_PORT));
    assert_eq!(bench.not_ours(), counted + 1);
    assert_eq!(bench.answer_kept(&flow(Transport::Tcp, caller)), None);
    let sent = answer(Transport::Tcp, MACHINE_PORT, caller);
    assert_through_the_ingress_node(&bench.sent_by_the_machine(&sent), &sent);
}

/// The ingress node names the public port only on a packet that still fits
/// the underlay with the option: a bigger one goes without it, whole.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn the_ingress_node_leaves_the_option_off_a_packet_too_big_to_carry_it() {
    let mut bench = Bench::new();
    bench.answers_leave_from_the_worker(GUARDED_PORT, protocol::TCP);
    for (length, named) in [(1438, true), (1439, false), (1450, false)] {
        let payload = vec![0x5a; length - 40];
        let packet = bench::packet(
            (CALLER_HARDWARE, CARD_HARDWARE),
            Transport::Tcp,
            (CALLER, CALLER_PORT),
            (PUBLIC, GUARDED_PORT),
            &payload,
        );
        bench.clear_option();
        let run = bench.at_the_edge(&packet);
        assert_eq!(run.action, REDIRECTED, "{length} bytes");
        assert_eq!(
            bench.option().is_some(),
            named,
            "{length} bytes: the option only when it fits"
        );
    }
}

/// An answer the machine's kernel handed over as one coalesced packet of
/// two full segments, longer than the card carries as one, leaves from the
/// worker all the same, its checksums right for the card to finish.
#[test]
#[ignore = "needs CAP_BPF: ./check runs it with sudo"]
fn a_coalesced_answer_leaves_from_the_worker_under_the_public_port() {
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let caller = (CALLER, CALLER_PORT);
    bench.wrapped_naming(Transport::Tcp, caller, (PUBLIC, GUARDED_PORT));
    let segment: usize = 1398;
    let coalesced = bench::packet(
        (
            virtax_network_maps::hardware(MACHINE),
            virtax_network_maps::hardware(bench::GATEWAY),
        ),
        Transport::Tcp,
        (MACHINE, MACHINE_PORT),
        caller,
        &vec![0x5a; 2 * segment],
    );
    assert!(coalesced.len() > 1514, "longer than the card's frames");
    let run = bench.sent_by_the_machine_coalesced(
        &coalesced,
        2,
        u32::try_from(segment).expect("a segment size"),
    );
    assert_left_from_the_worker(&run, Transport::Tcp, GUARDED_PORT, caller);
}

/// What a call wrapped by the ingress node naming a public port whose
/// answers leave from the worker costs the worker's program, in
/// nanoseconds, the kernel's mean of RUNS runs, ROUNDS rounds: on a flow
/// whose answers are kept already, as every packet but a flow's first is;
/// and under a port the worker's view does not have, where nothing is ever
/// kept and each packet looks at the view. Printed, for the figures before
/// and after a change.
#[test]
#[ignore = "a measure, needs CAP_BPF: run by hand with sudo"]
fn what_a_call_naming_a_port_whose_answers_leave_from_the_worker_costs() {
    const RUNS: u32 = 1_000_000;
    const ROUNDS: usize = 5;
    outside_network();
    let mut bench = Bench::new();
    bench.answered_from(&[block(PUBLIC, 32)]);
    let kept = wrapped_call(Transport::Tcp, (CALLER, 40000));
    let _ = bench.wrapped_naming(Transport::Tcp, (CALLER, 40000), (PUBLIC, GUARDED_PORT));
    let unpointed = wrapped_call(Transport::Tcp, (CALLER, 40001));
    for round in 0..ROUNDS {
        for (what, packet, public) in [
            ("a flow kept already", &kept, (PUBLIC, GUARDED_PORT)),
            ("under a port not in the view", &unpointed, (PUBLIC, 9999)),
        ] {
            let (run, mean) =
                bench.timed_to_the_worker(packet, INGRESS, wrapped::PUBLIC, public, RUNS);
            eprintln!(
                "COSTS {round} {what}: {mean} ns (action {} reason {})",
                run.action, run.trace.reason
            );
        }
    }
}

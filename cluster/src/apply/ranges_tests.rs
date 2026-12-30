use super::*;
use model::port_or_range::PortOrRange;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

const SHARED: &str = "109.94.97.83";

fn run(state: &mut State, change: Change) -> Outcome {
    apply(
        state,
        proto::Change {
            change: Some(change),
        },
    )
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Done(answer) => panic!("done: {answer:?}"),
        Outcome::Refused(refusal) => refusal,
    }
}

fn span(from: u32, to: u32) -> model::PortRange {
    model::PortRange { from, to }
}

fn staging() -> Vec<model::PortRange> {
    vec![span(20_000, 29_999), span(61_000, 65_535)]
}

fn held(range: &str, use_: proto::RangeUse, only: Vec<model::PortRange>) -> proto::RangeHeld {
    proto::RangeHeld {
        range: String::from(range),
        address: String::from(SHARED),
        r#use: use_ as i32,
        blocks: vec![format!("{SHARED}/32")],
        only,
    }
}

fn shared(dns: bool) -> State {
    let mut state = State::default();
    let held = run(
        &mut state,
        Change::HoldAddresses(proto::HoldAddresses {
            node: String::from("ctl-0"),
            held: vec![
                held("public", proto::RangeUse::Ports, staging()),
                held("web", proto::RangeUse::Hosts, Vec::new()),
            ],
            dns: dns.then(|| proto::Dns {
                address: String::from(SHARED),
                name: String::from("ns1.example.com"),
            }),
        }),
    );
    assert!(matches!(held, Outcome::Done(_)), "{held:?}");
    state
}

fn range(blocks: &str, only: Vec<model::PortRange>) -> proto::RangeConfig {
    proto::RangeConfig {
        name: String::from("public"),
        r#use: proto::RangeUse::Ports as i32,
        blocks: vec![String::from(blocks)],
        only,
    }
}

fn allocate(
    state: &mut State,
    id: &str,
    range: proto::RangeConfig,
    protocol: proto::Protocol,
    port: Option<PortOrRange>,
    seed: u64,
) -> Outcome {
    run(
        state,
        Change::AllocatePort(proto::AllocatePort {
            id: String::from(id),
            ask: Some(proto::Allocation {
                range: Some(range),
                protocol: protocol as i32,
                address: None,
                port: port.map(|port| model::PortOrRange {
                    port_or_range: Some(port),
                }),
                seed,
            }),
            ..Default::default()
        }),
    )
}

#[test]
fn an_address_in_a_hosts_range_and_a_ports_range_is_held_in_both_with_the_spans_given() {
    let state = shared(false);
    let ranges: Vec<&proto::Range> = state.table::<Ranges>().in_order().collect();
    let names: Vec<(&str, &str)> = ranges
        .iter()
        .flat_map(|range| {
            range
                .held
                .iter()
                .map(move |held| (range.name.as_str(), held.address.as_str()))
        })
        .collect();
    assert_eq!(names, vec![("public", SHARED), ("web", SHARED)]);
    assert_eq!(ranges[0].only, staging());
    assert!(ranges[1].only.is_empty());
}

#[test]
fn any_port_is_picked_inside_the_spans_given() {
    let mut state = shared(false);
    for seed in 0..64 {
        let port: proto::PublicPort = done(allocate(
            &mut state,
            &format!("p-{seed}"),
            range(SHARED, staging()),
            proto::Protocol::Tcp,
            None,
            seed,
        ));
        assert!(
            (20_000..=29_999).contains(&port.port) || (61_000..=65_535).contains(&port.port),
            "{}",
            port.port
        );
    }
}

#[test]
fn a_port_outside_the_spans_is_never_given() {
    let mut state = shared(false);
    let ssh = refused(allocate(
        &mut state,
        "p-1",
        range(SHARED, staging()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Port(22)),
        1,
    ));
    assert_eq!(ssh.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        ssh.decode::<proto::PortNotGiven>().unwrap(),
        proto::PortNotGiven {
            range: String::from("public"),
            port: 22,
        }
    );
    let given: proto::PublicPort = done(allocate(
        &mut state,
        "p-2",
        range(SHARED, staging()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Port(20_000)),
        1,
    ));
    assert_eq!(given.port, 20_000);
}

#[test]
fn a_span_asked_for_is_cut_down_to_the_spans_given() {
    let mut state = shared(false);
    for seed in 0..8 {
        let port: proto::PublicPort = done(allocate(
            &mut state,
            &format!("p-{seed}"),
            range(SHARED, staging()),
            proto::Protocol::Udp,
            Some(PortOrRange::Ports(span(100, 20_007))),
            seed,
        ));
        assert!((20_000..=20_007).contains(&port.port), "{}", port.port);
    }
    let none = refused(allocate(
        &mut state,
        "p-9",
        range(SHARED, staging()),
        proto::Protocol::Udp,
        Some(PortOrRange::Ports(span(100, 20_007))),
        9,
    ));
    assert_eq!(none.detail_type, "virtax.cluster.NoFreePort");
    let outside = refused(allocate(
        &mut state,
        "p-10",
        range(SHARED, staging()),
        proto::Protocol::Udp,
        Some(PortOrRange::Ports(span(100, 200))),
        10,
    ));
    assert_eq!(outside.detail_type, "virtax.cluster.NoFreePort");
}

#[test]
fn an_address_with_hosts_and_a_dns_listener_never_gives_out_80_443_or_53() {
    let mut state = shared(true);
    let every = || vec![span(1, 65_535)];
    for (port, protocol) in [
        (80, proto::Protocol::Tcp),
        (443, proto::Protocol::Tcp),
        (443, proto::Protocol::Udp),
        (53, proto::Protocol::Tcp),
        (53, proto::Protocol::Udp),
    ] {
        let kept = refused(allocate(
            &mut state,
            "p-1",
            range(SHARED, every()),
            protocol,
            Some(PortOrRange::Port(port)),
            1,
        ));
        assert_eq!(
            kept.decode::<proto::PortNotGiven>().unwrap(),
            proto::PortNotGiven {
                range: String::from("public"),
                port,
            }
        );
    }
    for seed in 0..2 {
        let port: proto::PublicPort = done(allocate(
            &mut state,
            &format!("p-{seed}"),
            range(SHARED, every()),
            proto::Protocol::Tcp,
            Some(PortOrRange::Ports(span(79, 81))),
            seed,
        ));
        assert_ne!(port.port, 80);
    }
    let gone = refused(allocate(
        &mut state,
        "p-gone",
        range(SHARED, every()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Ports(span(79, 81))),
        3,
    ));
    assert_eq!(gone.detail_type, "virtax.cluster.NoFreePort");
    let taken = refused(allocate(
        &mut state,
        "p-taken",
        range(SHARED, every()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Port(81)),
        3,
    ));
    assert_eq!(taken.detail_type, "virtax.cluster.PortTaken");
    let elsewhere: proto::PublicPort = done(allocate(
        &mut state,
        "p-elsewhere",
        range("203.0.113.1", every()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Port(80)),
        1,
    ));
    assert_eq!(
        (elsewhere.address.as_str(), elsewhere.port),
        ("203.0.113.1", 80)
    );
}

#[test]
fn a_port_a_gateway_has_on_a_shared_address_is_not_given() {
    let mut state = shared(false);
    let Ok(_) = state.put::<crate::state::Gateways>(proto::KeptGateway {
        gateway: Some(proto::Gateway {
            id: String::from("g-1"),
            address: String::from(SHARED),
            port: 20_022,
            ..Default::default()
        }),
        ..Default::default()
    });
    let kept = refused(allocate(
        &mut state,
        "p-1",
        range(SHARED, staging()),
        proto::Protocol::Tcp,
        Some(PortOrRange::Port(20_022)),
        1,
    ));
    assert_eq!(kept.detail_type, "virtax.cluster.PortNotGiven");
    let udp: proto::PublicPort = done(allocate(
        &mut state,
        "p-2",
        range(SHARED, staging()),
        proto::Protocol::Udp,
        Some(PortOrRange::Port(20_022)),
        1,
    ));
    assert_eq!(udp.port, 20_022);
}

#[test]
fn a_dns_port_is_given_where_no_listener_is() {
    let mut state = shared(false);
    let port: proto::PublicPort = done(allocate(
        &mut state,
        "p-1",
        range(SHARED, vec![span(53, 53)]),
        proto::Protocol::Udp,
        None,
        1,
    ));
    assert_eq!(port.port, 53);
}

struct Draws(u64);

impl Draws {
    fn below(&mut self, below: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % below as u64) as usize
    }
}

fn drawn_hold(draws: &mut Draws) -> proto::HoldAddresses {
    const NODES: [&str; 3] = ["ctl-0", "ctl-1", "ingress-0"];
    const RANGES: [&str; 4] = ["public", "web", "edge", "spare"];
    const USES: [proto::RangeUse; 2] = [proto::RangeUse::Hosts, proto::RangeUse::Ports];
    let node = NODES[draws.below(NODES.len())];
    let held = (0..draws.below(9))
        .map(|_| proto::RangeHeld {
            range: String::from(RANGES[draws.below(RANGES.len())]),
            address: format!("198.51.100.{}", draws.below(6)),
            r#use: USES[draws.below(USES.len())] as i32,
            blocks: vec![format!("198.51.100.0/{}", 24 + draws.below(2))],
            only: match draws.below(2) {
                0 => Vec::new(),
                _ => vec![span(20_000, 20_000 + draws.below(100) as u32)],
            },
        })
        .collect();
    let dns = (draws.below(3) == 0).then(|| proto::Dns {
        address: format!("198.51.100.{}", draws.below(6)),
        name: format!("ns.{node}.example.com"),
    });
    proto::HoldAddresses {
        node: String::from(node),
        held,
        dns,
    }
}

#[test]
fn a_holding_leaves_the_state_a_write_per_address_left() {
    for seed in [7_u64, 29, 141, 2_026] {
        let mut draws = Draws(seed);
        let mut gathered = State::default();
        crate::rules::fifth::raised(&mut gathered);
        let mut per_address = State::default();
        crate::rules::fifth::raised(&mut per_address);
        for step in 0..300 {
            let hold = drawn_hold(&mut draws);
            let one = hold_addresses(&mut gathered, hold.clone());
            let other = held_per_address(&mut per_address, hold);
            assert_eq!(one, other, "seed {seed}, step {step}");
            assert_eq!(
                gathered.encode(),
                per_address.encode(),
                "seed {seed}, step {step}"
            );
        }
        let ranges = gathered.table::<Ranges>().in_order().count();
        let holders = gathered
            .table::<Ranges>()
            .in_order()
            .map(|range| range.held.len())
            .sum::<usize>();
        assert!(ranges == 4 && holders > 0, "seed {seed}: {ranges} ranges");
    }
}

#[test]
fn a_holding_writes_each_range_it_changes_once() {
    let mut state = shared(false);
    let held = (0..40)
        .map(|at| proto::RangeHeld {
            range: String::from(["public", "web"][at % 2]),
            address: format!("198.51.100.{at}"),
            r#use: proto::RangeUse::Hosts as i32,
            blocks: vec![String::from("198.51.100.0/24")],
            only: Vec::new(),
        })
        .collect();
    let hold = proto::HoldAddresses {
        node: String::from("ingress-0"),
        held,
        dns: None,
    };
    let nothing = proto::HoldAddresses {
        node: String::from("ingress-1"),
        held: Vec::new(),
        dns: None,
    };
    let listener = crate::state::cost_of(|| {
        let held = hold_addresses(&mut state.clone(), nothing);
        assert!(held.is_ok(), "{held:?}");
    });
    let cost = crate::state::cost_of(|| {
        let held = hold_addresses(&mut state, hold.clone());
        assert!(held.is_ok(), "{held:?}");
    });
    assert_eq!(cost.written, listener.written + 2, "{cost:?}");
    let again = crate::state::cost_of(|| {
        let held = hold_addresses(&mut state, hold);
        assert!(held.is_ok(), "{held:?}");
    });
    assert_eq!(again.written, listener.written, "{again:?}");
}

fn held_per_address(state: &mut State, hold: proto::HoldAddresses) -> Applied {
    given(&hold.node, "the node that holds the addresses")?;
    let before = listeners(state);
    state.delete::<Listeners>(&hold.node);
    if let Some(dns) = hold.dns {
        let Ok(_) = state.put::<Listeners>(proto::Listener {
            node: hold.node.clone(),
            dns: Some(dns),
        });
    }
    public::refresh_name_servers(state, &before, None);
    let letting_go: Vec<String> = state
        .table::<Ranges>()
        .in_order()
        .filter(|range| range.held.iter().any(|held| held.by == hold.node))
        .map(|range| range.name.clone())
        .collect();
    for name in &letting_go {
        let _ = state.update::<Ranges, ()>(name, |range| {
            range.held.retain(|held| held.by != hold.node);
        });
    }
    for held in hold.held {
        if held_by_another(state, &held.address, &hold.node) {
            continue;
        }
        let entry = proto::range::Held {
            address: held.address,
            by: hold.node.clone(),
        };
        if state.table::<Ranges>().get(&held.range).is_some() {
            let _ = state.update::<Ranges, ()>(&held.range, |range| {
                range.r#use = held.r#use;
                range.blocks = held.blocks;
                range.only = held.only;
                range.held.push(entry);
            });
        } else {
            let Ok(_) = state.put::<Ranges>(proto::Range {
                name: held.range,
                r#use: held.r#use,
                blocks: held.blocks,
                held: vec![entry],
                only: held.only,
            });
        }
    }
    public::refresh_hosts(state);
    noted()
}

fn holding(node: &str, range: &str, addresses: &[&str]) -> proto::HoldAddresses {
    proto::HoldAddresses {
        node: String::from(node),
        held: addresses
            .iter()
            .map(|address| proto::RangeHeld {
                range: String::from(range),
                address: String::from(*address),
                r#use: proto::RangeUse::Hosts as i32,
                blocks: vec![String::from("198.51.100.0/24")],
                only: Vec::new(),
            })
            .collect(),
        dns: None,
    }
}

fn holders(state: &State, address: &str) -> Vec<(String, String)> {
    state
        .table::<Ranges>()
        .in_order()
        .flat_map(|range| {
            range
                .held
                .iter()
                .filter(|held| held.address == address)
                .map(|held| (range.name.clone(), held.by.clone()))
        })
        .collect()
}

/// From the fifth rules an address has one holder: the node that held it
/// first keeps it, and another node's hold takes in nothing for it but
/// takes in the rest.
#[test]
fn an_address_held_by_one_node_is_taken_in_by_no_other_from_the_fifth_rules() {
    {
        let mut state = State::default();
        crate::rules::fifth::raised(&mut state);
        let first = hold_addresses(&mut state, holding("ingress-0", "web", &["198.51.100.1"]));
        assert!(first.is_ok(), "{first:?}");
        let second = hold_addresses(
            &mut state,
            holding("ingress-1", "web", &["198.51.100.1", "198.51.100.2"]),
        );
        assert!(second.is_ok(), "{second:?}");
        let web = |by: &str| (String::from("web"), String::from(by));
        assert_eq!(holders(&state, "198.51.100.1"), [web("ingress-0")]);
        assert_eq!(holders(&state, "198.51.100.2"), [web("ingress-1")]);
        assert!(held_by_another(&state, "198.51.100.1", "ingress-1"));
        assert!(!held_by_another(&state, "198.51.100.1", "ingress-0"));
    }
}

/// `allocate` on `state`, answered within a few seconds, as applying a
/// change on a control node must be.
fn allocated_soon(
    state: &State,
    range: proto::RangeConfig,
    port: Option<PortOrRange>,
    seed: u64,
) -> Outcome {
    let mut state = state.clone();
    let (answered, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let outcome = allocate(&mut state, "p-1", range, proto::Protocol::Tcp, port, seed);
        let _ = answered.send(outcome);
    });
    answer
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("the allocation is answered within seconds")
}

const SIX: &str = "2001:db8::/64";

fn held_six(range: &str, use_: proto::RangeUse) -> proto::RangeHeld {
    proto::RangeHeld {
        range: String::from(range),
        address: String::from("2001:db8::1"),
        r#use: use_ as i32,
        blocks: vec![String::from(SIX)],
        only: Vec::new(),
    }
}

fn shared_six() -> State {
    let mut state = State::default();
    let held = run(
        &mut state,
        Change::HoldAddresses(proto::HoldAddresses {
            node: String::from("ctl-0"),
            held: vec![
                held_six("public", proto::RangeUse::Ports),
                held_six("web", proto::RangeUse::Hosts),
            ],
            dns: None,
        }),
    );
    assert!(matches!(held, Outcome::Done(_)), "{held:?}");
    state
}

#[test]
fn a_span_asked_wholly_outside_the_spans_given_is_answered_on_a_range_of_any_size() {
    let state = shared(false);
    let outside = refused(allocated_soon(
        &state,
        range(SIX, staging()),
        Some(PortOrRange::Ports(span(100, 200))),
        3,
    ));
    assert_eq!(outside.detail_type, "virtax.cluster.NoFreePort");
    assert_eq!(
        outside.decode::<proto::NoFreePort>().unwrap(),
        proto::NoFreePort { address: None }
    );
}

#[test]
fn a_port_hosts_keep_on_every_address_of_a_range_is_answered_on_a_range_of_any_size() {
    let state = shared_six();
    for (port, seed) in [(80, 1), (443, 2)] {
        let kept = refused(allocated_soon(
            &state,
            range(SIX, Vec::new()),
            Some(PortOrRange::Port(port)),
            seed,
        ));
        assert_eq!(
            kept.decode::<proto::PortNotGiven>().unwrap(),
            proto::PortNotGiven {
                range: String::from("public"),
                port,
            }
        );
    }
    let kept = refused(allocated_soon(
        &state,
        range(SIX, Vec::new()),
        Some(PortOrRange::Ports(span(80, 80))),
        4,
    ));
    assert_eq!(kept.detail_type, "virtax.cluster.NoFreePort");
    let given: proto::PublicPort = done(allocated_soon(
        &state,
        range(SIX, Vec::new()),
        Some(PortOrRange::Port(8080)),
        5,
    ));
    assert_eq!(given.port, 8080);
}

/// Addresses in a range for ports that a range for hosts has too, some of
/// them taken, each port asked of many draws: the walk that passes over
/// what hosts keep answers what the walk of every address answered.
#[test]
fn a_walk_over_what_hosts_keep_answers_as_the_walk_of_every_address() {
    walked_as_every_address(
        "198.51.100.1",
        ["198.51.100.0/26", "198.51.100.96/28"],
        ["198.51.100.0/25", "198.51.100.200/30"],
    );
    walked_as_every_address(
        "2001:db8:1::1",
        ["2001:db8:1::/122", "2001:db8:1::60/124"],
        ["2001:db8:1::/121", "2001:db8:1::c8/126"],
    );
}

fn walked_as_every_address(address: &str, hosts: [&str; 2], ports: [&str; 2]) {
    let mut state = State::default();
    let held = run(
        &mut state,
        Change::HoldAddresses(proto::HoldAddresses {
            node: String::from("ctl-0"),
            held: vec![proto::RangeHeld {
                range: String::from("web"),
                address: String::from(address),
                r#use: proto::RangeUse::Hosts as i32,
                blocks: hosts.map(String::from).to_vec(),
                only: Vec::new(),
            }],
            dns: None,
        }),
    );
    assert!(matches!(held, Outcome::Done(_)), "{held:?}");
    let wide = proto::RangeConfig {
        name: String::from("public"),
        r#use: proto::RangeUse::Ports as i32,
        blocks: ports.map(String::from).to_vec(),
        only: vec![span(80, 80), span(443, 443)],
    };
    for seed in 0..80 {
        let port = match seed % 5 {
            0 => model::port_or_range::PortOrRange::Port(80),
            1 => model::port_or_range::PortOrRange::Port(443),
            2 => model::port_or_range::PortOrRange::Ports(span(80, 80)),
            3 => model::port_or_range::PortOrRange::Ports(span(443, 443)),
            _ => model::port_or_range::PortOrRange::Ports(span(80, 443)),
        };
        let ask = proto::Allocation {
            range: Some(wide.clone()),
            protocol: proto::Protocol::Tcp as i32,
            address: None,
            port: Some(model::PortOrRange {
                port_or_range: Some(port),
            }),
            seed,
        };
        assert_eq!(
            super::public::allocated_now(&state, &ask),
            super::public::allocated_one_by_one(&state, &ask),
            "{address}, seed {seed}"
        );
        let given = allocate(
            &mut state,
            &format!("p-{seed}"),
            wide.clone(),
            proto::Protocol::Tcp,
            ask.port.and_then(|port| port.port_or_range),
            seed,
        );
        assert!(matches!(given, Outcome::Done(_)), "seed {seed}: {given:?}");
    }
}

/// A draw for [`walks_over_ranges_of_every_shape_answer_as_the_walk_of_every_address`]:
/// splitmix64 from `seed`, below `bound`.
fn drawn(seed: &mut u64, bound: u32) -> u32 {
    *seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut mixed = *seed;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    u32::try_from((mixed ^ (mixed >> 31)) % u64::from(bound.max(1))).unwrap_or(0)
}

/// A block of 2^`bits` addresses at the `nth` such place of a /24 or a
/// /120, and its first address but one.
fn block_of(six: bool, bits: u32, nth: u32) -> (String, String) {
    let size = 1u32 << bits;
    let first = (nth * size) % 256;
    match six {
        true => (
            format!("2001:db8:1::{first:x}/{}", 128 - bits),
            format!("2001:db8:1::{:x}", first + 1),
        ),
        false => (
            format!("198.51.100.{first}/{}", 32 - bits),
            format!("198.51.100.{}", first + 1),
        ),
    }
}

/// Worlds of one to three ranges for hosts and ranges for ports of one to
/// three blocks, IPv4 and IPv6 mixed, at each other's edges and over each
/// other; ports asked one, wholly or partly inside the spans given, wholly
/// outside them, or any; the state filling with each port given, so that
/// walks pass what is taken and come round from where they began. The walk
/// that passes over what hosts keep answers, at every ask, what the walk of
/// every address answered.
#[test]
fn walks_over_ranges_of_every_shape_answer_as_the_walk_of_every_address() {
    let mut seed = 0x5eed;
    let mut asked = 0;
    for world in 0..400u64 {
        let mut state = State::default();
        let hosts = (0..=drawn(&mut seed, 3))
            .map(|n| {
                let six = drawn(&mut seed, 2) == 1;
                let bits = 2 + drawn(&mut seed, 5);
                let (block, address) = block_of(six, bits, drawn(&mut seed, 4));
                proto::RangeHeld {
                    range: format!("web-{n}"),
                    address,
                    r#use: proto::RangeUse::Hosts as i32,
                    blocks: vec![block],
                    only: Vec::new(),
                }
            })
            .collect();
        let held = run(
            &mut state,
            Change::HoldAddresses(proto::HoldAddresses {
                node: String::from("ctl-0"),
                held: hosts,
                dns: None,
            }),
        );
        assert!(matches!(held, Outcome::Done(_)), "world {world}: {held:?}");
        let blocks = (0..=drawn(&mut seed, 3))
            .map(|_| {
                let six = drawn(&mut seed, 2) == 1;
                let bits = 1 + drawn(&mut seed, 5);
                block_of(six, bits, drawn(&mut seed, 8)).0
            })
            .collect();
        let only = match drawn(&mut seed, 4) {
            0 => Vec::new(),
            1 => vec![span(80, 80), span(443, 443)],
            2 => vec![span(80, 81), span(443, 443)],
            _ => vec![span(80, 80)],
        };
        let range = proto::RangeConfig {
            name: String::from("public"),
            r#use: proto::RangeUse::Ports as i32,
            blocks,
            only,
        };
        for step in 0..60u64 {
            let port = match drawn(&mut seed, 9) {
                0 => Some(PortOrRange::Port(80)),
                1 => Some(PortOrRange::Port(443)),
                2 => Some(PortOrRange::Port(81)),
                3 => Some(PortOrRange::Ports(span(80, 80))),
                4 => Some(PortOrRange::Ports(span(79, 80))),
                5 => Some(PortOrRange::Ports(span(443, 600))),
                6 => Some(PortOrRange::Ports(span(100, 200))),
                7 => Some(PortOrRange::Ports(span(80, 443))),
                _ => None,
            };
            let seed = world * 1000 + step;
            let ask = proto::Allocation {
                range: Some(range.clone()),
                protocol: proto::Protocol::Tcp as i32,
                address: None,
                port: port.map(|port| model::PortOrRange {
                    port_or_range: Some(port),
                }),
                seed,
            };
            assert_eq!(
                super::public::allocated_now(&state, &ask),
                super::public::allocated_one_by_one(&state, &ask),
                "world {world}, {range:?}, {port:?}, seed {seed}"
            );
            asked += 1;
            let _ = allocate(
                &mut state,
                &format!("p-{seed}"),
                range.clone(),
                proto::Protocol::Tcp,
                port,
                seed,
            );
        }
    }
    assert_eq!(asked, 24_000);
}

/// From the fourteenth rules an ingress node that leaves holds no address,
/// and another node holds it once its configuration names it; below them
/// the address stays held by the node that left, and the other is not given
/// it.
#[test]
fn from_the_fourteenth_rules_a_node_that_leaves_holds_no_address() {
    let holder = |state: &State| -> Vec<String> {
        state
            .table::<Ranges>()
            .in_order()
            .flat_map(|range| range.held.iter())
            .filter(|held| held.address == SHARED)
            .map(|held| held.by.clone())
            .collect()
    };
    for (rules, after) in [(13, vec!["i1"]), (14, vec!["i2"])] {
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        for name in ["i1", "i2"] {
            done::<proto::Member>(run(
                &mut state,
                Change::Join(proto::JoinNode {
                    name: String::from(name),
                    at: String::from(SHARED),
                    kind: proto::NodeKind::Ingress as i32,
                    applies: Some(crate::APPLIES),
                    has: None,
                }),
            ));
        }
        let hold = |state: &mut State, node: &str| {
            done::<proto::Noted>(run(
                state,
                Change::HoldAddresses(proto::HoldAddresses {
                    node: String::from(node),
                    held: vec![held("web", proto::RangeUse::Hosts, Vec::new())],
                    dns: None,
                }),
            ));
        };
        state
            .put::<crate::state::Hosts>(proto::Host {
                id: String::from("hst-1"),
                hostname: String::from("web.example.com"),
                dns: Some(proto::host::Dns::Owner(proto::host::ByOwner::default())),
                ..Default::default()
            })
            .expect("the host is put");
        let published = |state: &State| -> Vec<String> {
            match state
                .table::<crate::state::Hosts>()
                .get(&String::from("hst-1"))
                .and_then(|host| host.dns.clone())
            {
                Some(proto::host::Dns::Owner(owner)) => owner.addresses,
                other => panic!("an owner's host: {other:?}"),
            }
        };
        hold(&mut state, "i1");
        assert_eq!(holder(&state), ["i1"], "at rules {rules}");
        assert_eq!(published(&state), [SHARED], "at rules {rules}");
        let Ok(_) = state.put::<crate::state::Gateways>(proto::KeptGateway {
            gateway: Some(proto::Gateway {
                id: String::from("g-1"),
                address: String::from(SHARED),
                port: 20_022,
                held: String::from("i1"),
                ..Default::default()
            }),
            ..Default::default()
        });
        let gateway_held = |state: &State| -> String {
            state
                .table::<crate::state::Gateways>()
                .get(&String::from("g-1"))
                .and_then(|kept| kept.gateway.as_ref())
                .map(|gateway| gateway.held.clone())
                .unwrap_or_default()
        };
        done::<proto::Left>(run(
            &mut state,
            Change::Leave(proto::LeaveNode {
                node: String::from("i1"),
            }),
        ));
        let left: Vec<&str> = match rules {
            13 => vec!["i1"],
            _ => vec![],
        };
        assert_eq!(holder(&state), left, "at rules {rules}: after the leave");
        let still: Vec<&str> = match rules {
            13 => vec![SHARED],
            _ => vec![],
        };
        assert_eq!(
            published(&state),
            still,
            "at rules {rules}: the host's addresses after the leave"
        );
        // The node that left goes on running and says its hold again, as
        // every node does at each report: from the fourteenth it holds
        // nothing by it.
        hold(&mut state, "i1");
        assert_eq!(
            holder(&state),
            left,
            "at rules {rules}: after i1's hold again"
        );
        let gateway_after_leave = match rules {
            13 => "i1",
            _ => "",
        };
        assert_eq!(
            gateway_held(&state),
            gateway_after_leave,
            "at rules {rules}: the gateway's holder after the leave"
        );
        hold(&mut state, "i2");
        assert_eq!(holder(&state), after, "at rules {rules}: after i2's hold");
        let gateway_after = match rules {
            13 => "i1",
            _ => "i2",
        };
        assert_eq!(
            gateway_held(&state),
            gateway_after,
            "at rules {rules}: the gateway's holder after i2's hold"
        );
    }
}

/// At the raise to the fourteenth rules an address held by a node that left
/// before it is held by none, and the hosts' records are made again; an
/// address a member or a known control node holds stays held.
#[test]
fn the_raise_to_the_fourteenth_frees_the_addresses_of_nodes_that_left_and_no_others() {
    let mut state = State::from(proto::State {
        rules: 13,
        ..Default::default()
    });
    let Ok(_) = state.put::<crate::state::ControlBuilds>(crate::state::ControlBuild {
        node: String::from("ctl-0"),
        build: String::from("build"),
        ..Default::default()
    });
    let Ok(_) = state.put::<crate::state::ControlApplies>(crate::state::ControlApplied::new(
        String::from("ctl-0"),
        crate::APPLIES,
    ));
    for name in ["i1", "i2"] {
        done::<proto::Member>(run(
            &mut state,
            Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from("10.0.0.9"),
                kind: proto::NodeKind::Ingress as i32,
                applies: Some(crate::APPLIES),
                has: None,
            }),
        ));
    }
    let hold = |state: &mut State, node: &str, range: &str, address: &str| {
        done::<proto::Noted>(run(
            state,
            Change::HoldAddresses(proto::HoldAddresses {
                node: String::from(node),
                held: vec![proto::RangeHeld {
                    range: String::from(range),
                    address: String::from(address),
                    r#use: proto::RangeUse::Hosts as i32,
                    blocks: vec![format!("{address}/32")],
                    only: Vec::new(),
                }],
                dns: None,
            }),
        ));
    };
    hold(&mut state, "i1", "gone", "198.51.100.1");
    hold(&mut state, "i2", "member", "198.51.100.2");
    hold(&mut state, "ctl-0", "control", "198.51.100.3");
    done::<proto::Left>(run(
        &mut state,
        Change::Leave(proto::LeaveNode {
            node: String::from("i1"),
        }),
    ));
    done::<proto::Member>(run(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: String::from("i2"),
            found: proto::Found::Alive as i32,
        }),
    ));
    let built = run(
        &mut state,
        Change::Built(proto::Built {
            node: String::from("i2"),
            build: String::from("build14"),
            applies: Some(crate::APPLIES),
            size: None,
            of_itself: false,
        }),
    );
    assert!(matches!(built, Outcome::Done(_)), "{built:?}");
    let held = |state: &State| -> Vec<(String, String)> {
        let mut held: Vec<(String, String)> = state
            .table::<Ranges>()
            .in_order()
            .flat_map(|range| range.held.iter())
            .map(|held| (held.address.clone(), held.by.clone()))
            .collect();
        held.sort();
        held
    };
    let pair = |address: &str, by: &str| (String::from(address), String::from(by));
    assert_eq!(
        held(&state),
        [
            pair("198.51.100.1", "i1"),
            pair("198.51.100.2", "i2"),
            pair("198.51.100.3", "ctl-0")
        ],
        "at the thirteenth a node that leaves goes on holding"
    );
    done::<proto::Noted>(run(
        &mut state,
        Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 14,
            judged: Vec::new(),
        }),
    ));
    assert_eq!(
        held(&state),
        [pair("198.51.100.2", "i2"), pair("198.51.100.3", "ctl-0")],
        "the raise frees what the node that left held, and nothing else"
    );
}

/// At the raise to the fourteenth rules a node that is no member stops
/// answering DNS too: a node that left at the thirteenth and held again with
/// a listener loses its listener at the raise, and the zones' name servers
/// and their records are made again without it.
#[test]
fn the_raise_to_the_fourteenth_takes_the_dns_listener_of_a_node_that_is_no_member() {
    let mut state = State::from(proto::State {
        rules: 13,
        ..Default::default()
    });
    let Ok(_) = state.put::<crate::state::Zones>(proto::Zone {
        id: String::from("z-1"),
        domain: String::from("example.org"),
        name: String::from("example"),
        ..Default::default()
    });
    done::<proto::Member>(run(
        &mut state,
        Change::Join(proto::JoinNode {
            name: String::from("i1"),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(crate::APPLIES),
            has: None,
        }),
    ));
    let hold = |state: &mut State| {
        done::<proto::Noted>(run(
            state,
            Change::HoldAddresses(proto::HoldAddresses {
                node: String::from("i1"),
                held: vec![proto::RangeHeld {
                    range: String::from("edge"),
                    address: String::from("198.51.100.1"),
                    r#use: proto::RangeUse::Hosts as i32,
                    blocks: vec![String::from("198.51.100.1/32")],
                    only: Vec::new(),
                }],
                dns: Some(proto::Dns {
                    address: String::from("198.51.100.1"),
                    name: String::from("ns1.example.org"),
                }),
            }),
        ));
    };
    let zone = |state: &State| -> (Vec<String>, usize) {
        let zone = state
            .table::<crate::state::Zones>()
            .get(&String::from("z-1"))
            .expect("the zone")
            .clone();
        let records = zone
            .records
            .iter()
            .filter(|record| record.name == "ns1.example.org")
            .count();
        (zone.name_servers, records)
    };
    hold(&mut state);
    assert_eq!(zone(&state).0, ["ns1.example.org"]);
    assert!(zone(&state).1 > 0, "the name server's address is said");
    done::<proto::Left>(run(
        &mut state,
        Change::Leave(proto::LeaveNode {
            node: String::from("i1"),
        }),
    ));
    hold(&mut state);
    assert!(
        state
            .table::<Listeners>()
            .get(&String::from("i1"))
            .is_some(),
        "at the thirteenth a node that left listens again with its next hold"
    );
    assert_eq!(zone(&state).0, ["ns1.example.org"]);
    done::<proto::Noted>(run(
        &mut state,
        Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 14,
            judged: Vec::new(),
        }),
    ));
    assert!(
        state
            .table::<Listeners>()
            .get(&String::from("i1"))
            .is_none()
    );
    assert_eq!(
        zone(&state),
        (Vec::new(), 0),
        "no zone names a name server nobody answers for"
    );
}

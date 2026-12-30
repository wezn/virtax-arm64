mod boundary;
mod edge;
mod flows_cost;
mod geneve;
mod gone;
mod hardware;
mod naming;

use std::collections::BTreeSet;
use std::ffi::CString;
use std::io;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use aya::maps::Array;
use aya::maps::lpm_trie::LpmTrie;
use aya::programs::tc::{SchedClassifier, TcAttachType};
use netlink_packet_core::Nla;
use netlink_packet_route::link::{
    InfoData, InfoTun, InfoVxlan, LinkAttribute, LinkFlags, LinkInfo,
};
use virtax_network_maps::{self as maps, Address, names};

use crate::netlink::{Change, Netlink};
use crate::network::{TAPS, table};
use crate::{
    Action, Block, CardName, DEVICE, Egress, Error, HostKind, HostRoute, NetRoute, Network,
    NetworkId, Outside, Place, Ports, Position, Protocol, ReplyRoute, Routes, Rule, Scope,
    Settings, TUNNEL, TapName, Transport, entries, system,
};

const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);
const THIS: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 1);
const OTHER: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 2);
const INGRESS: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 9);
const CONTROL: Ipv4Addr = Ipv4Addr::new(10, 50, 0, 20);

struct Pins(PathBuf);

impl Drop for Pins {
    fn drop(&mut self) {
        if self.0.exists() {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }
}

fn mount_bpf() {
    let bpf = Path::new("/sys/fs/bpf");
    if system::is_bpf(bpf).expect("/sys/fs/bpf can be read") {
        return;
    }
    let target = CString::new("/sys/fs/bpf").expect("no NUL");
    let kind = CString::new("bpf").expect("no NUL");
    // SAFETY: every pointer is a NUL-terminated string that lives across the call, and no data is passed.
    let mounted = unsafe {
        libc::mount(
            kind.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            0,
            std::ptr::null(),
        )
    };
    assert!(
        mounted == 0 || system::is_bpf(bpf).expect("/sys/fs/bpf can be read"),
        "mounting bpf on /sys/fs/bpf: {}",
        io::Error::last_os_error()
    );
}

fn dummies() -> bool {
    let mut netlink = Netlink::open().expect("a netlink socket");
    let made = netlink.make("vx-probe", crate::netlink::Kind::Dummy, None);
    if let Some(index) = system::index("vx-probe") {
        netlink.remove(index).expect("the probe removed");
    }
    made.is_ok()
}

fn isolated<T: Send>(name: &str, test: impl FnOnce(Settings) -> T + Send) -> T {
    checked_for_all("1", name, test)
}

/// [`isolated`] in a namespace whose check of a packet's way back for every
/// device is `all`.
fn checked_for_all<T: Send>(all: &str, name: &str, test: impl FnOnce(Settings) -> T + Send) -> T {
    mount_bpf();
    let pins = Pins(PathBuf::from(format!(
        "/sys/fs/bpf/virtax-net-test-{}-{name}",
        std::process::id()
    )));
    let settings = Settings {
        addresses: "10.0.0.0/16".parse().expect("a block"),
        gateway: GATEWAY,
        this: THIS,
        mtu: 1450,
        name_servers: vec![Ipv4Addr::new(1, 1, 1, 1), Ipv4Addr::new(8, 8, 8, 8)],
        underlay: THIS,
        pins: pins.0.clone(),
        outside: None,
        edges: Vec::new(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: None,
        owners: None,
        single_node_ingress: false,
    };
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread to a network namespace of its own.
                let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
                assert_eq!(unshared, 0, "unshare: {}", io::Error::last_os_error());
                std::fs::write("/proc/sys/net/ipv4/conf/all/rp_filter", all)
                    .expect("the namespace's check of a packet's way back");
                let mut netlink = Netlink::open().expect("a netlink socket");
                let lo = system::index("lo").expect("lo");
                netlink.set(lo, Change::Up).expect("lo up");
                netlink
                    .add_address(lo, THIS)
                    .expect("this host's address on lo");
                if !dummies() {
                    netlink
                        .make_pair(DEVICE, "virtax-net0p")
                        .expect("a pair in place of the dummy");
                    let pair = system::index(DEVICE).expect("the pair");
                    netlink
                        .without_arp(pair)
                        .expect("a pair that answers no ARP, as a dummy");
                }
                test(settings)
            })
            .join()
            .expect("the test's thread")
    })
}

fn tap(name: &str) -> TapName {
    name.parse().expect("a device name")
}

fn attached(index: u32, hook: TcAttachType) -> Vec<String> {
    let (_, programs) = SchedClassifier::query_tcx(index, hook).expect("tcx can be asked");
    programs
        .iter()
        .map(|program| program.name_as_str().unwrap_or_default().to_owned())
        .collect()
}

fn kernel_name(name: &str) -> String {
    name.chars().take(15).collect()
}

fn read<K: aya::Pod, V: aya::Pod>(network: &mut Network, name: &'static str) -> Vec<(K, V)> {
    table::<K, V>(&mut network.ebpf, name)
        .expect("the map")
        .iter()
        .collect::<Result<_, _>>()
        .expect("the map can be read")
}

/// The addresses the nodes' map holds as this host's own.
fn here(network: &mut Network) -> BTreeSet<Ipv4Addr> {
    read::<Address, u8>(network, names::NODES)
        .into_iter()
        .filter(|(_, kind)| kind & maps::node::HERE != 0)
        .map(|(address, _)| Ipv4Addr::from(address))
        .collect()
}

/// The longest a test waits for something that is to come: far more than
/// it ever takes, so that a whole check's load does not fail it, and only
/// a wait for what never comes takes so long. A test that something does
/// not come waits for what it says, not this.
pub(super) const COMES_WITHIN: Duration = Duration::from_secs(60);

/// Whether `held` comes to hold within [`COMES_WITHIN`]: the network follows
/// a change of the host's addresses as the kernel tells it.
fn comes_to(network: &mut Network, held: impl Fn(&BTreeSet<Ipv4Addr>) -> bool) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < COMES_WITHIN {
        if held(&here(network)) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn every_address_of_every_device_is_the_hosts_own_once_the_network_opens() {
    isolated("here-opened", |settings| {
        let mut netlink = Netlink::open().expect("a netlink socket");
        netlink
            .make_pair("vx-here0", "vx-here1")
            .expect("two more devices");
        let first = system::index("vx-here0").expect("a device");
        let second = system::index("vx-here1").expect("a device");
        let addresses = [
            (first, Ipv4Addr::new(192, 0, 2, 10)),
            (first, Ipv4Addr::new(192, 0, 2, 11)),
            (second, Ipv4Addr::new(198, 51, 100, 1)),
        ];
        for (device, address) in addresses {
            netlink.add_address(device, address).expect("an address");
        }
        let mut network = Network::open(settings).expect("the network opens");
        let here = here(&mut network);
        for address in addresses.map(|(_, address)| address).into_iter().chain([
            THIS,
            GATEWAY,
            Ipv4Addr::LOCALHOST,
        ]) {
            assert!(here.contains(&address), "{address} in {here:?}");
        }
        assert!(!here.contains(&OTHER), "{here:?}");
        assert_eq!(
            wide_held(&mut network),
            0,
            "no wide range, nothing more asked"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_the_host_is_given_later_is_its_own_until_it_is_taken_away() {
    isolated("here-later", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let later = Ipv4Addr::new(192, 0, 2, 77);
        assert!(!here(&mut network).contains(&later));
        let lo = system::index("lo").expect("lo");
        let mut netlink = Netlink::open().expect("a netlink socket");
        netlink
            .add_address(lo, later)
            .expect("an address given later");
        assert!(
            comes_to(&mut network, |here| here.contains(&later)),
            "an address given later is the host's own within {COMES_WITHIN:?}"
        );
        netlink
            .remove_address(lo, later)
            .expect("the address taken away");
        assert!(
            comes_to(&mut network, |here| !here.contains(&later)),
            "an address taken away is let go within {COMES_WITHIN:?}"
        );
        assert!(here(&mut network).contains(&THIS));
    });
}

fn ordered<K: aya::Pod + Ord, V: aya::Pod>(
    network: &mut Network,
    name: &'static str,
) -> Vec<(K, V)> {
    let mut entries = read::<K, V>(network, name);
    entries.sort_unstable_by_key(|entry| entry.0);
    entries
}

fn programs(hooks: &[(u32, TcAttachType)]) -> Vec<u32> {
    hooks
        .iter()
        .flat_map(|(index, hook)| {
            let (_, programs) =
                SchedClassifier::query_tcx(*index, *hook).expect("tcx can be asked");
            programs
                .iter()
                .map(|program| program.id())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn a_single_node_refuses_a_range_whose_answers_leave_from_the_worker() {
    let opened = Network::open(Settings {
        addresses: "10.64.0.0/10".parse().expect("a block"),
        gateway: Ipv4Addr::new(10, 64, 0, 1),
        this: THIS,
        mtu: 1450,
        name_servers: Vec::new(),
        underlay: THIS,
        pins: PathBuf::from("/nowhere"),
        outside: None,
        edges: Vec::new(),
        answered_from: vec![
            crate::Block::new(Ipv4Addr::new(198, 51, 100, 10), 32).expect("a block"),
        ],
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: Some(PathBuf::from("/nowhere/single-node")),
        owners: None,
        single_node_ingress: false,
    });
    assert!(
        matches!(opened, Err(Error::AnsweredFromOnASingleNode)),
        "{:?}",
        opened.err()
    );
}

#[test]
fn the_network_opens_only_with_a_gateway_among_the_hosts_of_the_range() {
    for (addresses, gateway) in [
        ("10.64.0.0/10", Ipv4Addr::new(10, 128, 0, 1)),
        ("10.64.0.0/10", Ipv4Addr::new(10, 64, 0, 0)),
        ("10.64.0.0/31", Ipv4Addr::new(10, 64, 0, 1)),
    ] {
        let opened = Network::open(Settings {
            addresses: addresses.parse().expect("a block"),
            gateway,
            this: THIS,
            mtu: 1450,
            name_servers: Vec::new(),
            underlay: THIS,
            pins: PathBuf::from("/nowhere"),
            outside: None,
            edges: Vec::new(),
            answered_from: Vec::new(),
            largest_segments: Vec::new(),
            endpoint: None,
            single_node: None,
            owners: None,
            single_node_ingress: false,
        });
        assert!(
            matches!(opened, Err(Error::Gateway { .. })),
            "{addresses} {gateway}"
        );
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn open_makes_the_devices_pins_the_maps_and_links_and_writes_the_configuration() {
    isolated("open", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let tunnel = system::index(TUNNEL).expect("the tunnel exists");
        let device = system::index(DEVICE).expect("the device exists");
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("from_other_hosts")]
        );
        assert_eq!(
            attached(device, TcAttachType::Egress),
            [kernel_name("from_this_host")]
        );
        assert_eq!(
            network.netlink.addresses(device).expect("addresses"),
            [GATEWAY]
        );
        for name in [
            names::NETS,
            names::CONFIG,
            names::SEEN,
            "from_other_hosts",
            "from_this_host",
            TAPS,
        ] {
            assert!(pins.join(name).exists(), "{name} is pinned");
        }
        let map = network
            .ebpf
            .map_mut(names::CONFIG)
            .expect("the configuration");
        let config = aya::maps::Array::<_, maps::Config>::try_from(map)
            .expect("an array")
            .get(&0, 0)
            .expect("the configuration can be read");
        assert_eq!(
            config,
            maps::Config {
                gateway: GATEWAY.octets(),
                mask: [255, 255, 0, 0],
                this: THIS.octets(),
                underlay: THIS.octets(),
                tunnel,
                device,
                mtu: 1450,
                servers: 2,
                flags: 0,
                name_servers: [[1, 1, 1, 1], [8, 8, 8, 8], [0; 4], [0; 4]],
            }
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tap_set_up_as_asked_is_left_as_it_is_and_anything_else_is_set_up_again() {
    isolated("tap-again", |settings| {
        let again = settings.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-again-1");
        let entry =
            |network: &mut Network| -> Vec<(u32, maps::Tap)> { ordered(network, names::TAPS) };
        let first = network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        assert_eq!(
            network
                .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
                .expect("asked again as it was set up"),
            first
        );
        assert_eq!(
            attached(first, TcAttachType::Ingress),
            [kernel_name("at_the_machine")],
            "attached once"
        );
        network
            .netlink
            .set(first, Change::Mtu(1400))
            .expect("the MTU changed from outside");
        network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("asked again");
        assert!(
            network
                .netlink
                .link(first)
                .expect("the tap's link")
                .attributes
                .contains(&LinkAttribute::Mtu(1400)),
            "nothing is set again on a tap set up as asked"
        );

        network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 9))
            .expect("asked for another address");
        assert_eq!(
            entry(&mut network),
            [(
                first,
                maps::Tap {
                    address: [10, 1, 2, 9]
                }
            )],
            "another address is set up again"
        );

        network.netlink.remove(first).expect("the device goes");
        let replaced = network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 9))
            .expect("the device made again");
        assert_ne!(replaced, first, "a device made anew has another index");
        assert_eq!(system::index("vx-again-1"), Some(replaced));
        assert_eq!(
            attached(replaced, TcAttachType::Ingress),
            [kernel_name("at_the_machine")],
            "set up again in full on the new device"
        );
        assert!(
            entry(&mut network).contains(&(
                replaced,
                maps::Tap {
                    address: [10, 1, 2, 9]
                }
            )),
            "the new device carries the net"
        );

        network
            .untap(&name)
            .expect("untap, as a move called off does");
        let after = network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 9))
            .expect("expected again");
        assert_eq!(system::index("vx-again-1"), Some(after));
        assert_eq!(
            attached(after, TcAttachType::Ingress),
            [kernel_name("at_the_machine")]
        );

        drop(network);
        let mut started_again = Network::open(again).expect("the network opens again");
        let kept = started_again
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 9))
            .expect("set up in full after a restart");
        assert_eq!(kept, after, "the device that is there is kept");
        assert_eq!(
            attached(kept, TcAttachType::Ingress),
            [kernel_name("at_the_machine")],
            "nothing attached twice"
        );
        assert_eq!(
            entry(&mut started_again),
            [(
                kept,
                maps::Tap {
                    address: [10, 1, 2, 9]
                }
            )]
        );
        started_again.untap(&name).expect("untap");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_hosts_check_of_a_packets_way_back_is_off_for_the_taps_and_the_tunnel_and_nothing_else() {
    for all in ["0", "1", "2"] {
        checked_for_all(all, &format!("unchecked-{all}"), |settings| {
            let read = |path: &str| {
                std::fs::read_to_string(format!("/proc/sys/net/ipv4/conf/{path}/rp_filter"))
                    .expect("the check")
                    .trim()
                    .to_owned()
            };
            let default = read("default");
            let lo = read("lo");
            let mut network = Network::open(settings).expect("the network opens");
            network
                .tap(
                    &tap("vx-unchecked"),
                    crate::Scope::Cluster,
                    Ipv4Addr::new(10, 1, 2, 4),
                )
                .expect("the tap");
            assert_eq!(read("vx-unchecked"), "0", "the tap, with all at {all}");
            assert_eq!(read(TUNNEL), "0", "the tunnel, with all at {all}");
            assert_eq!(read("all"), all, "every device's check is left as it was");
            assert_eq!(
                read("default"),
                default,
                "the one new devices are given too"
            );
            assert_eq!(read("lo"), lo, "and a device not the worker's own");
            std::fs::write("/proc/sys/net/ipv4/conf/vx-unchecked/rp_filter", "1")
                .expect("the tap's check set on again");
            network
                .tap(
                    &tap("vx-unchecked"),
                    crate::Scope::Cluster,
                    Ipv4Addr::new(10, 1, 2, 4),
                )
                .expect("the tap found as it was");
            assert_eq!(
                read("vx-unchecked"),
                "0",
                "a tap found as it was is set off too"
            );
            assert_eq!(
                system::strict(Some(all)),
                all == "1",
                "only the strict check for every device is said"
            );
        });
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tap_carries_its_net_and_untap_takes_it_all_away() {
    isolated("tap", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-tap-1");
        let index = network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        assert_eq!(system::index("vx-tap-1"), Some(index));
        let link = network.netlink.link(index).expect("the tap's link");
        assert!(link.attributes.contains(&LinkAttribute::Mtu(1450)));
        assert!(
            link.attributes
                .contains(&LinkAttribute::Address(vec![2, 0, 10, 0, 0, 1]))
        );
        assert!(link.header.flags.contains(LinkFlags::Up));
        let tun: Vec<(u16, Vec<u8>)> = link
            .attributes
            .iter()
            .filter_map(|attribute| match attribute {
                LinkAttribute::LinkInfo(infos) => Some(infos),
                _ => None,
            })
            .flatten()
            .filter_map(|info| match info {
                LinkInfo::Data(InfoData::Tun(tun)) => Some(tun),
                _ => None,
            })
            .flatten()
            .filter_map(|tun| match tun {
                InfoTun::Other(nla) => {
                    let mut value = vec![0; nla.value_len()];
                    nla.emit_value(&mut value);
                    Some((nla.kind(), value))
                }
                _ => None,
            })
            .collect();
        // IFLA_TUN_TYPE (IFF_TAP), IFLA_TUN_PI, IFLA_TUN_VNET_HDR, IFLA_TUN_PERSIST and IFLA_TUN_MULTI_QUEUE from linux/if_link.h.
        for (kind, value) in [(3, 2), (4, 0), (5, 1), (6, 1), (7, 1)] {
            assert!(
                tun.contains(&(kind, vec![value])),
                "IFLA_TUN {kind} is {value}: {tun:?}"
            );
        }
        let ipv6 = std::fs::read_to_string("/proc/net/if_inet6").unwrap_or_default();
        assert!(
            !ipv6.lines().any(|line| line.ends_with(" vx-tap-1")),
            "the tap makes no IPv6 address of its own: {ipv6}"
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            [kernel_name("at_the_machine")]
        );
        assert!(pins.join(TAPS).join("vx-tap-1").exists());
        let taps: Vec<(u32, maps::Tap)> = ordered(&mut network, names::TAPS);
        assert_eq!(
            taps,
            [(
                index,
                maps::Tap {
                    address: [10, 1, 2, 3]
                }
            )]
        );

        assert_eq!(
            network
                .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
                .expect("again"),
            index
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            [kernel_name("at_the_machine")]
        );

        network.untap(&name).expect("untap");
        assert_eq!(system::index("vx-tap-1"), None);
        assert!(!pins.join(TAPS).join("vx-tap-1").exists());
        assert!(read::<u32, maps::Tap>(&mut network, names::TAPS).is_empty());
        network.untap(&name).expect("untap of what is gone");
    });
}

fn routes(first: &TapName) -> Routes {
    Routes {
        held: Vec::new(),
        nets: vec![
            NetRoute {
                scope: crate::Scope::Cluster,
                owner: String::new(),
                name: String::new(),
                address: Ipv4Addr::new(10, 1, 2, 3),
                network: NetworkId::new("network-a"),
                place: Place::Here { tap: first.clone() },
                egress: Egress::Rules(vec![Rule {
                    action: Action::Deny,
                    to: Block::new(Ipv4Addr::new(192, 168, 0, 0), 16).expect("a block"),
                    protocol: Some(Protocol::Tcp),
                    ports: vec![
                        Ports::one(22).expect("a port"),
                        Ports::new(80, 90).expect("a span"),
                    ],
                }]),
                at: Position(5),
            },
            NetRoute {
                scope: crate::Scope::Cluster,
                owner: String::new(),
                name: String::new(),
                address: Ipv4Addr::new(10, 1, 2, 4),
                network: NetworkId::new("network-a"),
                place: Place::On { worker: OTHER },
                egress: Egress::Everything,
                at: Position(5),
            },
        ],
        hosts: vec![
            HostRoute {
                address: THIS,
                underlay: THIS,
                kind: HostKind::Worker,
            },
            HostRoute {
                address: OTHER,
                underlay: OTHER,
                kind: HostKind::Worker,
            },
            HostRoute {
                address: INGRESS,
                underlay: INGRESS,
                kind: HostKind::Ingress,
            },
        ],
        services: vec![Ipv4Addr::new(10, 0, 0, 53)],
        nodes: vec![CONTROL],
        replies: vec![ReplyRoute {
            address: Ipv4Addr::new(10, 1, 2, 3),
            protocol: Transport::Tcp,
            port: 8080,
            ingress: INGRESS,
            public: Some(std::net::SocketAddrV4::new(
                Ipv4Addr::new(203, 0, 113, 10),
                443,
            )),
        }],
        public: vec![],
        connected: Vec::new(),
    }
}

fn underlay(address: Ipv4Addr) -> u32 {
    u32::from_ne_bytes(address.octets())
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn apply_brings_every_map_the_routes_and_the_addresses_to_the_routes_given() {
    isolated("apply", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-apply");
        let index = network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let device = system::index(DEVICE).expect("the device");
        let number = entries::number(&NetworkId::new("network-a"));
        let mut given = routes(&first);
        network.apply(&given).expect("apply");

        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        let nets: Vec<_> = nets
            .iter()
            .map(|(address, net)| {
                (
                    *address,
                    net.network,
                    net.kind,
                    net.place,
                    net.at,
                    net.moved,
                )
            })
            .collect();
        assert_eq!(
            nets,
            [
                ([10, 1, 2, 3], number, maps::place::HERE, index, 5, 0),
                (
                    [10, 1, 2, 4],
                    number,
                    maps::place::THERE,
                    underlay(OTHER),
                    5,
                    0
                ),
            ]
        );
        let hosts: Vec<(Address, maps::Host)> = ordered(&mut network, names::HOSTS);
        let kinds: Vec<_> = hosts
            .iter()
            .map(|(address, host)| (*address, host.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                (THIS.octets(), maps::host::THIS),
                (OTHER.octets(), maps::host::WORKER),
                (INGRESS.octets(), maps::host::INGRESS),
            ]
        );
        assert_eq!(
            read::<Address, maps::Host>(&mut network, names::UNDERLAYS).len(),
            3
        );
        let services: Vec<(Address, u8)> = ordered(&mut network, names::SERVICES);
        assert_eq!(services, [([10, 0, 0, 1], 1), ([10, 0, 0, 53], 1)]);
        let nodes: Vec<Address> = ordered::<Address, u8>(&mut network, names::NODES)
            .into_iter()
            .filter(|(_, kind)| kind & maps::node::NODE != 0)
            .map(|(address, _)| address)
            .collect();
        assert_eq!(
            nodes,
            [THIS, OTHER, INGRESS, CONTROL].map(|address| address.octets()),
            "every host's address and every other node's are the nodes'"
        );
        let egress: Vec<(Address, maps::Egress)> = ordered(&mut network, names::EGRESS);
        let verdicts: Vec<_> = egress
            .iter()
            .map(|(address, egress)| (*address, egress.verdict, egress.count))
            .collect();
        assert_eq!(
            verdicts,
            [
                ([10, 1, 2, 3], maps::verdict::RULES, 2),
                ([10, 1, 2, 4], maps::verdict::EVERYTHING, 0)
            ]
        );
        let mut routed = network.netlink.routes(device).expect("routes");
        routed.sort_unstable();
        assert_eq!(
            routed,
            [Ipv4Addr::new(10, 1, 2, 3), Ipv4Addr::new(10, 1, 2, 4)]
        );
        let mut held = network.netlink.addresses(device).expect("addresses");
        held.sort_unstable();
        assert_eq!(held, [GATEWAY, Ipv4Addr::new(10, 0, 0, 53)]);

        given.nets.remove(0);
        given.nets[0].place = Place::On { worker: INGRESS };
        given.nets[0].at = Position(6);
        given.services.clear();
        given.replies.clear();
        given.hosts.remove(2);
        network.apply(&given).expect("apply again");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(nets.len(), 1);
        assert_eq!(
            (nets[0].0, nets[0].1.place, nets[0].1.at),
            ([10, 1, 2, 4], underlay(INGRESS), 6)
        );
        assert_eq!(
            read::<Address, maps::Egress>(&mut network, names::EGRESS).len(),
            1
        );
        assert_eq!(
            read::<Address, maps::Host>(&mut network, names::HOSTS).len(),
            2
        );
        assert_eq!(
            read::<Address, u8>(&mut network, names::SERVICES),
            [([10, 0, 0, 1], 1)]
        );
        assert_eq!(
            network.netlink.routes(device).expect("routes"),
            [Ipv4Addr::new(10, 1, 2, 4)]
        );
        assert_eq!(
            network.netlink.addresses(device).expect("addresses"),
            [GATEWAY]
        );

        let older = Routes {
            nets: vec![NetRoute {
                owner: String::new(),
                at: Position(4),
                place: Place::On { worker: OTHER },
                ..given.nets[0].clone()
            }],
            ..given.clone()
        };
        network.apply(&older).expect("apply an older state");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!((nets[0].1.place, nets[0].1.at), (underlay(INGRESS), 6));

        let missing = Routes {
            nets: vec![
                NetRoute {
                    scope: crate::Scope::Cluster,
                    owner: String::new(),
                    address: Ipv4Addr::new(10, 1, 2, 9),
                    place: Place::Here {
                        tap: tap("vx-none"),
                    },
                    ..given.nets[0].clone()
                },
                older.nets[0].clone(),
            ],
            ..given.clone()
        };
        assert!(matches!(
            network.apply(&missing),
            Err(crate::Error::NoTap(_))
        ));
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(
            nets.iter().map(|(address, _)| *address).collect::<Vec<_>>(),
            [older.nets[0].address.octets()],
            "a net whose tap is missing leaves the others routed"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_move_holds_until_the_cluster_has_the_net_in_the_same_place() {
    isolated("moved", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-moved");
        let index = network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let given = routes(&first);
        network.apply(&given).expect("apply");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .moved(
                crate::Scope::Cluster,
                address,
                &Place::On { worker: OTHER },
                Position(6),
            )
            .expect("moved");
        let entry = |network: &mut Network| {
            let nets: Vec<(Address, maps::Net)> = ordered(network, names::NETS);
            let net = nets[0].1;
            (net.kind, net.place, net.at, net.moved)
        };
        assert_eq!(
            entry(&mut network),
            (maps::place::THERE, underlay(OTHER), 6, 1)
        );

        let mut later = given.clone();
        later.nets[0].at = Position(7);
        network
            .apply(&later)
            .expect("apply a state that has not caught up");
        assert_eq!(
            entry(&mut network),
            (maps::place::THERE, underlay(OTHER), 6, 1)
        );

        later.nets[0].place = Place::On { worker: OTHER };
        later.nets[0].at = Position(8);
        network
            .apply(&later)
            .expect("apply the state that caught up");
        assert_eq!(
            entry(&mut network),
            (maps::place::THERE, underlay(OTHER), 8, 0)
        );

        network
            .moved(
                crate::Scope::Cluster,
                address,
                &Place::Here { tap: first },
                Position(9),
            )
            .expect("moved back");
        assert_eq!(entry(&mut network), (maps::place::HERE, index, 9, 1));
        assert!(matches!(
            network.moved(
                crate::Scope::Cluster,
                Ipv4Addr::new(10, 9, 9, 9),
                &Place::On { worker: OTHER },
                Position(9)
            ),
            Err(crate::Error::NoNet(_))
        ));
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_net_whose_rules_cannot_be_carried_out_is_closed_and_every_other_net_is_routed() {
    isolated("closed", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-closed");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let device = system::index(DEVICE).expect("the device");
        let ports: Vec<Ports> = (1..=33)
            .map(|port| Ports::one(port).expect("a port"))
            .collect();
        let allow = |ports: &[Ports]| {
            Egress::Rules(vec![Rule {
                action: Action::Allow,
                to: Block::new(Ipv4Addr::new(10, 9, 0, 0), 16).expect("a block"),
                protocol: Some(Protocol::Tcp),
                ports: ports.to_vec(),
            }])
        };
        let mut given = routes(&first);
        given.nets[0].owner = "mch_closed".to_owned();
        given.nets[0].name = "eth0".to_owned();
        given.nets[0].egress = allow(&ports);
        let unread = Egress::Unread {
            rule: 0,
            why: "70000 is not a port".to_owned(),
        };
        for (last, egress) in [(5, Egress::Nothing), (6, allow(&ports[..32])), (7, unread)] {
            given.nets.push(NetRoute {
                address: Ipv4Addr::new(10, 1, 2, last),
                egress,
                ..given.nets[1].clone()
            });
        }
        let verdicts = |network: &mut Network| {
            let egress: Vec<(Address, maps::Egress)> = ordered(network, names::EGRESS);
            egress
                .iter()
                .map(|(address, egress)| (address[3], egress.verdict, egress.count))
                .collect::<Vec<_>>()
        };

        network
            .apply(&given)
            .expect("one net's rules hold up no other");
        assert_eq!(
            network.shut.said, 1,
            "the shut net here is said, the one elsewhere not"
        );
        network.apply(&given).expect("apply again");
        assert_eq!(network.shut.said, 1, "not again while it stays shut");
        assert_eq!(
            verdicts(&mut network),
            [
                (3, maps::verdict::NOTHING, 0),
                (4, maps::verdict::EVERYTHING, 0),
                (5, maps::verdict::NOTHING, 0),
                (6, maps::verdict::RULES, 32),
                (7, maps::verdict::NOTHING, 0),
            ]
        );
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(nets.len(), 5, "the closed nets are routed too");
        let mut routed = network.netlink.routes(device).expect("routes");
        routed.sort_unstable();
        assert_eq!(
            routed,
            [3, 4, 5, 6, 7].map(|last| Ipv4Addr::new(10, 1, 2, last))
        );

        let coming = tap("vx-closed7");
        network
            .tap(&coming, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 7))
            .expect("the tap");
        given.nets[4].place = Place::Here { tap: coming };
        given.nets[4].at = Position(6);
        network
            .apply(&given)
            .expect("the shut net's machine comes here");
        assert_eq!(
            network.shut.said, 2,
            "said when a shut net's machine comes here"
        );

        given.nets[0].egress = allow(&ports[..32]);
        given.nets[4].egress = allow(&ports[..1]);
        network.apply(&given).expect("apply the corrected lists");
        assert_eq!(
            verdicts(&mut network),
            [
                (3, maps::verdict::RULES, 32),
                (4, maps::verdict::EVERYTHING, 0),
                (5, maps::verdict::NOTHING, 0),
                (6, maps::verdict::RULES, 32),
                (7, maps::verdict::RULES, 1),
            ],
            "the corrected list opens the net again"
        );
    });
}

fn pin_a_map(path: &Path, key_size: u32, value_size: u32) {
    const MAP_CREATE: libc::c_long = 0;
    const OBJ_PIN: libc::c_long = 6;
    const HASH: u32 = 1;
    let mut create = [0u32; 32];
    create[..4].copy_from_slice(&[HASH, key_size, value_size, 16]);
    // SAFETY: create is a BPF_MAP_CREATE request of the size given, all zero but its type and sizes.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_bpf,
            MAP_CREATE,
            create.as_mut_ptr(),
            size_of_val(&create),
        )
    };
    assert!(fd >= 0, "a map: {}", io::Error::last_os_error());
    let name = CString::new(path.as_os_str().as_encoded_bytes()).expect("no NUL");
    let mut pin = [0u64; 4];
    pin[0] = name.as_ptr() as u64;
    pin[1] = u64::try_from(fd).expect("a descriptor");
    // SAFETY: pin is a BPF_OBJ_PIN request naming a live path and the map's descriptor.
    let pinned =
        unsafe { libc::syscall(libc::SYS_bpf, OBJ_PIN, pin.as_mut_ptr(), size_of_val(&pin)) };
    assert_eq!(pinned, 0, "pinning: {}", io::Error::last_os_error());
    // SAFETY: fd is the map's descriptor, owned here; the pin keeps the map.
    unsafe { libc::close(i32::try_from(fd).expect("a descriptor")) };
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_pinned_map_of_another_layout_is_made_anew_and_one_no_longer_used_goes() {
    isolated("layouts", |settings| {
        let pins = settings.pins.clone();
        std::fs::create_dir_all(&pins).expect("the pin directory");
        pin_a_map(&pins.join(names::NETS), 4, 3);
        pin_a_map(&pins.join(names::FLOWS), 8, 4);
        pin_a_map(&pins.join("VIRTAX_REPLIES"), 8, 4);
        let mut network = Network::open(settings).expect("the network opens over old pins");
        let first = tap("vx-layouts");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        network.apply(&routes(&first)).expect("apply");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert!(!nets.is_empty());
        assert!(!pins.join("VIRTAX_REPLIES").exists());
        assert!(pins.join(names::FLOWS).exists());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn reopening_keeps_what_the_maps_hold_and_the_links_in_place() {
    isolated("reopen", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings.clone()).expect("the network opens");
        let first = tap("vx-reopen");
        let index = network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        network.apply(&routes(&first)).expect("apply");
        let tunnel = system::index(TUNNEL).expect("the tunnel");
        let device = system::index(DEVICE).expect("the device");
        let hooks = [
            (tunnel, TcAttachType::Ingress),
            (device, TcAttachType::Egress),
            (index, TcAttachType::Ingress),
        ];
        let before = programs(&hooks);
        let nets_before: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        drop(network);
        assert_eq!(programs(&hooks), before);

        let mut network = Network::open(settings).expect("the network opens again");
        let nets_after: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(nets_before, nets_after);
        assert_eq!(
            network
                .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
                .expect("the tap again"),
            index
        );
        let after = programs(&hooks);
        assert_eq!(after.len(), 3);
        assert!(after.iter().zip(&before).all(|(new, old)| new != old));
        for path in [
            pins.join("from_other_hosts"),
            pins.join("from_this_host"),
            pins.join(TAPS).join("vx-reopen"),
        ] {
            assert!(path.exists(), "{} is pinned", path.display());
        }
        assert_eq!(
            attached(tunnel, TcAttachType::Ingress),
            [kernel_name("from_other_hosts")]
        );
        assert_eq!(
            attached(device, TcAttachType::Egress),
            [kernel_name("from_this_host")]
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            [kernel_name("at_the_machine")]
        );
    });
}

/// The size of the header a tap's queue opened with a virtio header puts
/// before each frame.
const VIRTIO_HEADER: usize = 10;

/// A machine's question for the gateway's hardware address, as its tap
/// carries it, numbered `sequence` in the frame's padding: the program
/// answers in place, so the answer carries the number back.
fn asks_for_the_gateway(machine: Ipv4Addr, sequence: u32) -> Vec<u8> {
    let own = maps::hardware(machine.octets());
    let mut frame = vec![0_u8; VIRTIO_HEADER];
    frame.extend([0xff; 6]);
    frame.extend(own);
    frame.extend([0x08, 0x06, 0, 1, 0x08, 0x00, 6, 4, 0, 1]);
    frame.extend(own);
    frame.extend(machine.octets());
    frame.extend([0; 6]);
    frame.extend(GATEWAY.octets());
    frame.extend(sequence.to_be_bytes());
    frame.resize(VIRTIO_HEADER + 60, 0);
    frame
}

/// Where the number of an ARP frame read from a tap's queue is.
const SEQUENCE_AT: usize = VIRTIO_HEADER + 42;

/// The number of the warm-up question, never one of the counted ones.
const WARM_UP: u32 = u32::MAX;

/// What came of a machine's questions while its worker's network was
/// opened again: the tap's program before and after, how many questions it
/// sent and how many were answered.
struct AcrossTheRestart {
    before: Vec<u32>,
    after: Vec<u32>,
    sent: u32,
    /// Of `sent`, how many while the network was dropped, opened again and
    /// taking the taps.
    during: u32,
    answered: u32,
    /// Every question not answered, said with when it was sent against the
    /// change, the tap's counters and the programs' drops.
    unanswered: String,
}

/// A counter of `tap` as the kernel keeps it in the test's own namespace
/// (`/proc/thread-self/net/dev`: the test's threads are in it, `/sys` is the
/// host's), or the packets the kernel's backlogs dropped on every processor
/// for `backlog_dropped`.
fn counter(tap: &str, name: &str) -> u64 {
    if name == "backlog_dropped" {
        return std::fs::read_to_string("/proc/net/softnet_stat")
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.split_whitespace().nth(1))
            .filter_map(|dropped| u64::from_str_radix(dropped, 16).ok())
            .sum();
    }
    let at = match name {
        "rx_packets" => 1,
        "rx_dropped" => 3,
        "tx_packets" => 9,
        "tx_dropped" => 11,
        _ => return 0,
    };
    std::fs::read_to_string("/proc/thread-self/net/dev")
        .unwrap_or_default()
        .lines()
        .find_map(|line| {
            let (device, counts) = line.split_once(':')?;
            (device.trim() == tap).then(|| {
                counts
                    .split_whitespace()
                    .nth(at)
                    .and_then(|count| count.parse().ok())
                    .unwrap_or(0)
            })
        })
        .unwrap_or(0)
}

const COUNTERS: [&str; 5] = [
    "rx_packets",
    "rx_dropped",
    "tx_packets",
    "tx_dropped",
    "backlog_dropped",
];

/// A machine on a tap of `settings`' network asks for the gateway every
/// 0.2 ms while the network is dropped, `between` runs, the network opens
/// again, `first` runs on it, and it takes the taps of the machines found
/// running, this one among them.
#[allow(clippy::too_many_lines)]
fn across_the_restart(
    settings: &Settings,
    name: &str,
    between: impl FnOnce(&Settings),
    first: impl FnOnce(&mut Network),
) -> AcrossTheRestart {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    let mut network = Network::open(settings.clone()).expect("the network opens");
    let machine = Ipv4Addr::new(10, 1, 2, 3);
    let tapped = tap(name);
    let index = network
        .tap(&tapped, crate::Scope::Cluster, machine)
        .expect("the tap");
    network.apply(&routes(&tapped)).expect("apply");
    let before = programs(&[(index, TcAttachType::Ingress)]);
    let counted: Vec<u64> = COUNTERS
        .iter()
        .map(|counter_name| counter(name, counter_name))
        .collect();

    let queue = crate::system::queue(&tapped).expect("the tap's queue");
    let mut reading = queue.try_clone().expect("the queue again");
    let start = Instant::now();
    let sending = Arc::new(AtomicBool::new(true));
    let sent: Arc<Mutex<Vec<Duration>>> = Arc::default();
    let answered: Arc<Mutex<BTreeSet<u32>>> = Arc::default();
    {
        let answered = Arc::clone(&answered);
        std::thread::spawn(move || {
            let mut frame = [0_u8; 2048];
            while let Ok(got) = reading.read(&mut frame) {
                let arp = &frame[VIRTIO_HEADER.min(got)..got];
                if arp.len() >= 22
                    && arp[12..14] == [0x08, 0x06]
                    && arp[20..22] == [0, 2]
                    && got >= SEQUENCE_AT + 4
                {
                    let mut number = [0_u8; 4];
                    number.copy_from_slice(&frame[SEQUENCE_AT..SEQUENCE_AT + 4]);
                    answered
                        .lock()
                        .expect("the answers")
                        .insert(u32::from_be_bytes(number));
                }
            }
        });
    }
    // The tap's queue may drop the first frame it gives the reader under
    // load (its own tx_dropped): a warm-up question, outside the count, is
    // asked until it is answered, so that what is counted is the change.
    let mut queue = queue;
    let warmed = (0..50).any(|_| {
        queue
            .write_all(&asks_for_the_gateway(machine, WARM_UP))
            .expect("the machine sends");
        std::thread::sleep(Duration::from_millis(100));
        answered.lock().expect("the answers").remove(&WARM_UP)
    });
    assert!(warmed, "the warm-up question is never answered");
    let sender = {
        let (sending, sent) = (Arc::clone(&sending), Arc::clone(&sent));
        std::thread::spawn(move || {
            let mut sequence: u32 = 0;
            while sending.load(Ordering::SeqCst) {
                queue
                    .write_all(&asks_for_the_gateway(machine, sequence))
                    .expect("the machine sends");
                sent.lock().expect("the questions").push(start.elapsed());
                sequence += 1;
                std::thread::sleep(Duration::from_micros(200));
            }
        })
    };
    std::thread::sleep(Duration::from_millis(300));

    let dropped_at = start.elapsed();
    drop(network);
    between(settings);
    let mut network = Network::open(settings.clone()).expect("the network opens again");
    let opened_at = start.elapsed();
    first(&mut network);
    network.take_the_taps(&[crate::FoundTap {
        tap: tapped.clone(),
        scope: crate::Scope::Cluster,
        address: machine,
    }]);
    let taken_at = start.elapsed();
    std::thread::sleep(Duration::from_millis(300));
    sending.store(false, Ordering::SeqCst);
    sender.join().expect("the sender");
    let sent = sent.lock().expect("the questions").clone();
    let total = u32::try_from(sent.len()).expect("a count");
    // Where the test before this one counted: half a second after the last
    // question. An answer read after it was made in time and read late.
    std::thread::sleep(Duration::from_millis(500));
    let at_half_a_second = answered.lock().expect("the answers").clone();
    // Every answer the program made is read, however slow the reader is
    // under load: waited for, not guessed.
    let waited = Instant::now();
    while u32::try_from(answered.lock().expect("the answers").len()).expect("a count") < total
        && waited.elapsed() < Duration::from_secs(5)
    {
        std::thread::sleep(Duration::from_millis(20));
    }
    let after = programs(&[(index, TcAttachType::Ingress)]);
    assert_eq!(
        attached(index, TcAttachType::Ingress),
        [kernel_name("at_the_machine")],
        "one program on the tap, the machine's"
    );
    let answers = answered.lock().expect("the answers").clone();
    let missing: Vec<String> = (0..total)
        .filter(|sequence| !answers.contains(sequence))
        .map(|sequence| {
            let at = sent[usize::try_from(sequence).expect("an index")];
            format!("#{sequence} sent at {at:?}")
        })
        .collect();
    let counters: Vec<String> = COUNTERS
        .iter()
        .zip(&counted)
        .map(|(counter_name, was)| format!("{counter_name} +{}", counter(name, counter_name) - was))
        .collect();
    let late: Vec<u32> = answers.difference(&at_half_a_second).copied().collect();
    println!(
        "ACROSS {name}: sent {total}, answered {}, read only after half a second {late:?} (last sent #{}), the tap {counters:?}",
        answers.len(),
        total.saturating_sub(1)
    );
    let unanswered = format!(
        "unanswered: {missing:?}; the network dropped at {dropped_at:?}, opened again at {opened_at:?}, took the taps at {taken_at:?}; the tap: {counters:?}; the programs' drops: {:?}",
        network.drops_since()
    );
    let during = sent
        .iter()
        .filter(|at| **at >= dropped_at && **at <= taken_at)
        .count();
    let result = AcrossTheRestart {
        before,
        after,
        sent: total,
        during: u32::try_from(during).expect("a count"),
        answered: u32::try_from(answers.len()).expect("a count"),
        unanswered,
    };
    drop(network);
    result
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_reopened_network_puts_its_own_program_on_a_running_machines_tap_dropping_none_of_its_packets()
{
    isolated("retake", |settings| {
        let across = across_the_restart(&settings, "vx-retake", |_| {}, |_| {});
        assert_ne!(
            across.after, across.before,
            "the tap runs the program the network loaded again"
        );
        assert!(
            across.during > 0,
            "the machine sent nothing while the network was opened again"
        );
        assert_eq!(
            across.answered, across.sent,
            "every question across the change is answered: {}",
            across.unanswered
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tap_whose_link_refuses_the_new_program_keeps_its_old_one_and_answers_on() {
    isolated("retake-refused", |settings| {
        let pin = settings.pins.join(TAPS).join("vx-refused");
        let across = across_the_restart(
            &settings,
            "vx-refused",
            |_| {},
            |network| network.refuse_updates = true,
        );
        assert_eq!(
            across.after, across.before,
            "the tap keeps the program it had"
        );
        assert!(pin.exists(), "the tap's link stays pinned");
        assert!(
            across.during > 0,
            "the machine sent nothing while the network was opened again"
        );
        assert_eq!(
            across.answered, across.sent,
            "no question is left unanswered: {}",
            across.unanswered
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tap_whose_map_another_build_made_anew_is_entered_again_before_its_program_changes() {
    isolated("retake-remade", |settings| {
        let across = across_the_restart(
            &settings,
            "vx-remade",
            |settings| {
                // What a build with another layout of the taps' map does: the
                // pinned map is not taken, and one is made anew, empty.
                std::fs::remove_file(settings.pins.join(names::TAPS)).expect("the taps' map pin");
            },
            |network| {
                assert!(
                    read::<u32, maps::Tap>(network, names::TAPS).is_empty(),
                    "the taps' map was made anew, empty"
                );
            },
        );
        assert_ne!(across.after, across.before, "the tap runs the new program");
        assert!(
            across.during > 0,
            "the machine sent nothing while the network was opened again"
        );
        assert_eq!(
            across.answered, across.sent,
            "the machine is answered across the change: {}",
            across.unanswered
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn seen_says_how_long_ago_each_net_here_had_a_packet() {
    isolated("seen", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        network
            .tap(
                &tap("vx-seen-1"),
                crate::Scope::Cluster,
                Ipv4Addr::new(10, 1, 2, 3),
            )
            .expect("a tap");
        network
            .tap(
                &tap("vx-seen-2"),
                crate::Scope::Cluster,
                Ipv4Addr::new(10, 1, 2, 4),
            )
            .expect("a tap");
        let ten_seconds_ago = system::monotonic().saturating_sub(Duration::from_secs(10));
        let at = u64::try_from(ten_seconds_ago.as_nanos()).expect("fits");
        table::<Address, u64>(&mut network.ebpf, names::SEEN)
            .expect("the map")
            .insert(&[10, 1, 2, 3], &at, 0)
            .expect("written");
        let seen = network.seen().expect("seen");
        assert_eq!(seen.len(), 1);
        let (scope, address, ago) = seen[0];
        assert_eq!(
            (scope, address),
            (Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
        );
        assert!(ago >= Duration::from_secs(10) && ago < Duration::from_secs(20));
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn remove_takes_away_every_device_route_address_link_and_pin() {
    isolated("remove", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-remove");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        network.apply(&routes(&first)).expect("apply");
        network.remove().expect("remove");
        assert_eq!(system::index(TUNNEL), None);
        assert_eq!(system::index(DEVICE), None);
        assert_eq!(system::index("vx-remove"), None);
        assert!(!pins.exists());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn more_than_four_name_servers_is_an_error() {
    isolated("servers", |mut settings| {
        settings.name_servers = vec![Ipv4Addr::LOCALHOST; 5];
        assert!(matches!(
            Network::open(settings),
            Err(crate::Error::NameServers(5))
        ));
    });
}

fn nft(arguments: &[&str]) -> Result<String, String> {
    let output = std::process::Command::new("nft")
        .args(arguments)
        .output()
        .expect("nft runs");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_outside_card_translates_every_net_and_no_other_table_is_touched() {
    isolated("outside", |mut settings| {
        let mut netlink = Netlink::open().expect("a netlink socket");
        netlink
            .make_pair("vx-card", "vx-card-peer")
            .expect("a card");
        nft(&["add", "table", "ip", "other"]).expect("another table");
        let card: CardName = "vx-card".parse().expect("a device name");
        settings.outside = Some(Outside {
            card,
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        });
        let mut network = Network::open(settings.clone()).expect("the network opens");
        let first = tap("vx-outside");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        network.apply(&given).expect("apply");
        let table = nft(&["list", "table", "ip", "virtax-net"]).expect("the table");
        assert!(
            table.contains("oifname \"vx-card\" ip saddr @nets masquerade"),
            "{table}"
        );
        assert!(
            !table.contains("masquerade to"),
            "a worker given no public ports masquerades as before, with no span: {table}"
        );
        assert!(
            table.contains("10.1.2.3") && table.contains("10.1.2.4"),
            "{table}"
        );

        given.nets.remove(0);
        network.apply(&given).expect("apply again");
        let table = nft(&["list", "table", "ip", "virtax-net"]).expect("the table");
        assert!(
            !table.contains("10.1.2.3") && table.contains("10.1.2.4"),
            "{table}"
        );

        drop(network);
        let network = Network::open(settings).expect("the network opens again");
        let table = nft(&["list", "table", "ip", "virtax-net"]).expect("the table");
        assert!(table.contains("10.1.2.4"), "{table}");
        assert_eq!(table.matches("masquerade").count(), 1, "{table}");

        network.remove().expect("remove");
        assert!(nft(&["list", "table", "ip", "virtax-net"]).is_err());
        assert!(nft(&["list", "table", "ip", "other"]).is_ok());
    });
}

const VIRTIO_NET_HEADER: usize = 10;

fn checksum(header: &[u8]) -> u16 {
    let sum = header
        .chunks(2)
        .map(|pair| u32::from(u16::from_be_bytes([pair[0], *pair.get(1).unwrap_or(&0)])))
        .sum::<u32>();
    let folded = (sum & 0xffff) + (sum >> 16);
    !u16::try_from((folded & 0xffff) + (folded >> 16)).expect("folded")
}

fn udp_frame(from: (Ipv4Addr, u16), to: (Ipv4Addr, u16), payload: &[u8]) -> Vec<u8> {
    let udp_length = u16::try_from(8 + payload.len()).expect("small");
    let ip_length = 20 + udp_length;
    let mut ip = vec![0x45, 0];
    ip.extend(ip_length.to_be_bytes());
    ip.extend([0, 0, 0x40, 0, 64, 17, 0, 0]);
    ip.extend(from.0.octets());
    ip.extend(to.0.octets());
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum.to_be_bytes());
    let mut frame = vec![0; VIRTIO_NET_HEADER];
    frame.extend(maps::hardware(GATEWAY.octets()));
    frame.extend(maps::hardware(from.0.octets()));
    frame.extend([0x08, 0x00]);
    frame.extend(ip);
    frame.extend(from.1.to_be_bytes());
    frame.extend(to.1.to_be_bytes());
    frame.extend(udp_length.to_be_bytes());
    frame.extend([0, 0]);
    frame.extend(payload);
    frame
}

fn tcp_frame(from: (Ipv4Addr, u16), to: (Ipv4Addr, u16), flags: u8) -> Vec<u8> {
    let mut segment = Vec::with_capacity(20);
    segment.extend(from.1.to_be_bytes());
    segment.extend(to.1.to_be_bytes());
    segment.extend([0, 0, 0, 1, 0, 0, 0, 0, 0x50, flags, 0xff, 0xff, 0, 0, 0, 0]);
    let mut pseudo = Vec::with_capacity(12 + segment.len());
    pseudo.extend(from.0.octets());
    pseudo.extend(to.0.octets());
    pseudo.extend([0, 6]);
    pseudo.extend(u16::try_from(segment.len()).expect("small").to_be_bytes());
    pseudo.extend(&segment);
    segment[16..18].copy_from_slice(&checksum(&pseudo).to_be_bytes());
    let mut ip = vec![0x45, 0];
    ip.extend(
        u16::try_from(20 + segment.len())
            .expect("small")
            .to_be_bytes(),
    );
    ip.extend([0, 0, 0x40, 0, 64, 6, 0, 0]);
    ip.extend(from.0.octets());
    ip.extend(to.0.octets());
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum.to_be_bytes());
    let mut frame = vec![0; VIRTIO_NET_HEADER];
    frame.extend(maps::hardware(GATEWAY.octets()));
    frame.extend(maps::hardware(from.0.octets()));
    frame.extend([0x08, 0x00]);
    frame.extend(ip);
    frame.extend(segment);
    frame
}

#[derive(Debug, PartialEq, Eq)]
struct TcpSeen {
    from: (Ipv4Addr, u16),
    to: (Ipv4Addr, u16),
    flags: u8,
}

fn tcp_answer(frame: &[u8]) -> Option<TcpSeen> {
    let ethernet = frame.get(VIRTIO_NET_HEADER..)?;
    if ethernet.get(12..14)? != [0x08, 0x00] {
        return None;
    }
    let ip = ethernet.get(14..)?;
    if *ip.get(9)? != 6 {
        return None;
    }
    let tcp = ip.get(usize::from(ip.first()? & 0x0f) * 4..)?;
    let address = |at: usize| -> Option<Ipv4Addr> {
        Some(Ipv4Addr::from(
            <[u8; 4]>::try_from(ip.get(at..at + 4)?).ok()?,
        ))
    };
    let port =
        |at: usize| -> Option<u16> { Some(u16::from_be_bytes([*tcp.get(at)?, *tcp.get(at + 1)?])) };
    Some(TcpSeen {
        from: (address(12)?, port(0)?),
        to: (address(16)?, port(2)?),
        flags: *tcp.get(13)?,
    })
}

struct Seen {
    destination: [u8; 6],
    source: [u8; 6],
    from: Ipv4Addr,
    to: (Ipv4Addr, u16),
    payload: Vec<u8>,
}

fn parse(frame: &[u8]) -> Option<Seen> {
    let ethernet = frame.get(VIRTIO_NET_HEADER..)?;
    if ethernet.get(12..14)? != [0x08, 0x00] {
        return None;
    }
    let ip = ethernet.get(14..)?;
    let header = usize::from(ip.first()? & 0x0f) * 4;
    if *ip.get(9)? != 17 {
        return None;
    }
    let udp = ip.get(header..)?;
    let address = |at: usize| -> Option<Ipv4Addr> {
        Some(Ipv4Addr::from(
            <[u8; 4]>::try_from(ip.get(at..at + 4)?).ok()?,
        ))
    };
    Some(Seen {
        destination: ethernet.get(0..6)?.try_into().ok()?,
        source: ethernet.get(6..12)?.try_into().ok()?,
        from: address(12)?,
        to: (
            address(16)?,
            u16::from_be_bytes([*udp.get(2)?, *udp.get(3)?]),
        ),
        payload: udp.get(8..)?.to_vec(),
    })
}

/// That a card whose queue was open before it was set up carries packets,
/// as it does from the moment it is up: up, with its carrier (its queue),
/// both set at once, and its queues started as it came up. Not its
/// operational state, which the kernel's link-watch sets later for an event
/// of a device that was down: once a second at most, a hundred devices a
/// pass, for every namespace of the host, under the lock every test's
/// netlink takes; under a whole binary of tests beside it, over a minute.
fn up_with_its_queue(netlink: &mut Netlink, card: &TapName) {
    let index = system::index(card.as_str()).expect("the card");
    let flags = netlink.link(index).expect("the card's link").header.flags;
    assert!(
        flags.contains(LinkFlags::Up | LinkFlags::LowerUp),
        "the card is up with its queue: {flags:?}"
    );
}

fn carries(netlink: &mut Netlink, tap: &TapName) {
    use netlink_packet_route::link::State;
    let index = system::index(tap.as_str()).expect("the tap");
    let deadline = std::time::Instant::now() + COMES_WITHIN;
    loop {
        let link = netlink.link(index).expect("the tap's link");
        let up = link
            .attributes
            .iter()
            .any(|attribute| matches!(attribute, LinkAttribute::OperState(State::Up)));
        if up {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tap carries packets once a queue is open"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn receive(
    queue: &std::fs::File,
    within: Duration,
    wanted: impl Fn(&Seen) -> bool,
) -> Option<Seen> {
    use std::io::Read as _;
    use std::os::fd::AsRawFd as _;
    let deadline = std::time::Instant::now() + within;
    let mut buffer = vec![0; 65_536];
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return None;
        }
        let mut wait = libc::pollfd {
            fd: queue.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let milliseconds = libc::c_int::try_from(left.as_millis()).unwrap_or(libc::c_int::MAX);
        // SAFETY: poll reads and writes one pollfd, which lives across the call.
        let ready = unsafe { libc::poll(&raw mut wait, 1, milliseconds) };
        if ready <= 0 {
            continue;
        }
        let read = (&*queue).read(&mut buffer).expect("a frame from the tap");
        if let Some(seen) = parse(&buffer[..read]).filter(|seen| wanted(seen)) {
            return Some(seen);
        }
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_host_and_a_machine_reach_each_other_through_its_tap() {
    isolated("through", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-through");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let machine = system::queue(&name).expect("a queue of the tap, as a vmm opens it");

        let host = std::net::UdpSocket::bind((THIS, 0)).expect("a socket on the host");
        let seen = (0..15)
            .find_map(|_| {
                host.send_to(b"to the machine", (address, 9999))
                    .expect("sent");
                receive(&machine, Duration::from_millis(200), |seen| {
                    seen.to == (address, 9999)
                })
            })
            .expect("the machine hears the host once its tap has a queue");
        assert_eq!(seen.destination, maps::hardware(address.octets()));
        assert_eq!(seen.source, maps::hardware(GATEWAY.octets()));
        assert_eq!(seen.from, THIS);
        assert_eq!(seen.payload, b"to the machine");

        let elsewhere = std::net::UdpSocket::bind((GATEWAY, 9998)).expect("a port on the gateway");
        elsewhere
            .set_read_timeout(Some(Duration::from_millis(500)))
            .expect("a timeout");
        let frame = udp_frame((address, 4444), (GATEWAY, 9998), b"not names");
        std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
        let mut buffer = [0; 64];
        assert!(
            elsewhere.recv_from(&mut buffer).is_err(),
            "the gateway takes nothing from the machine but names"
        );

        let names = std::net::UdpSocket::bind((GATEWAY, 53)).expect("names on the gateway");
        names
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("a timeout");
        let frame = udp_frame((address, 4444), (GATEWAY, 53), b"from the machine");
        std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
        let (read, from) = names
            .recv_from(&mut buffer)
            .expect("the names on the gateway hear the machine");
        assert_eq!(&buffer[..read], b"from the machine");
        assert_eq!(from, (address, 4444).into());

        let seen = network.seen().expect("seen");
        assert_eq!(seen.len(), 1);
        assert!(seen[0].2 < Duration::from_secs(3));
    });
}

/// A machine's question for its settings (DHCPDISCOVER), as it leaves the
/// machine at `address` through its tap.
fn question_for_settings(address: Ipv4Addr) -> Vec<u8> {
    const BOOTP: usize = 42;
    const OPTIONS: usize = BOOTP + 240;
    let size = 590;
    let client = maps::hardware(address.octets());
    let mut packet = vec![0u8; size];
    packet[..6].copy_from_slice(&[0xff; 6]);
    packet[6..12].copy_from_slice(&client);
    packet[12..14].copy_from_slice(&[0x08, 0x00]);
    packet[14] = 0x45;
    packet[16..18].copy_from_slice(&u16::try_from(size - 14).expect("small").to_be_bytes());
    packet[22] = 64;
    packet[23] = 17;
    packet[30..34].copy_from_slice(&[255; 4]);
    packet[34..36].copy_from_slice(&68u16.to_be_bytes());
    packet[36..38].copy_from_slice(&67u16.to_be_bytes());
    packet[38..40].copy_from_slice(&u16::try_from(size - 34).expect("small").to_be_bytes());
    packet[BOOTP..BOOTP + 3].copy_from_slice(&[1, 1, 6]);
    packet[BOOTP + 4..BOOTP + 8].copy_from_slice(&[1, 2, 3, 4]);
    packet[BOOTP + 28..BOOTP + 34].copy_from_slice(&client);
    packet[BOOTP + 236..OPTIONS].copy_from_slice(&[99, 130, 83, 99]);
    let options = [53, 1, 1, 255];
    packet[OPTIONS..OPTIONS + options.len()].copy_from_slice(&options);
    let mut frame = vec![0; VIRTIO_NET_HEADER];
    frame.extend(packet);
    frame
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_reaches_nobody_at_every_address_or_a_group_behind_a_default_route() {
    use std::io::Read as _;
    use std::os::fd::AsRawFd as _;
    isolated("many", |settings| {
        std::fs::write("/proc/sys/net/ipv4/conf/all/forwarding", "1")
            .expect("the host forwards what machines send, as a worker does");
        let script = "set -e
            ip link add vx-card0 type veth peer name vx-card1
            ip link set vx-card0 up
            ip link set vx-card1 up
            ip address add 198.51.100.1/24 dev vx-card0
            ip neighbour replace 198.51.100.9 lladdr 02:00:00:00:00:09 dev vx-card0 nud permanent
            ip route add default via 198.51.100.9";
        let status = std::process::Command::new("sh")
            .args(["-c", script])
            .status()
            .expect("sh runs");
        assert!(status.success(), "a card with a default route");
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-many");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let machine = system::queue(&name).expect("a queue of the tap, as a vmm opens it");
        let host = std::net::UdpSocket::bind((THIS, 0)).expect("a socket on the host");
        (0..15)
            .find_map(|_| {
                host.send_to(b"to the machine", (address, 9999))
                    .expect("sent");
                receive(&machine, Duration::from_millis(200), |seen| {
                    seen.to == (address, 9999)
                })
            })
            .expect("the machine hears the host once its tap has a queue");

        let any = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 9997))
            .expect("a socket on every address");
        any.set_broadcast(true).expect("broadcasts taken");
        any.set_read_timeout(Some(Duration::from_millis(300)))
            .expect("a timeout");
        let group = Ipv4Addr::new(224, 0, 0, 251);
        let joined = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 5353))
            .expect("a socket for the group");
        joined
            .join_multicast_v4(&group, &GATEWAY)
            .expect("the group joined on the machines' device");
        joined
            .set_read_timeout(Some(Duration::from_millis(300)))
            .expect("a timeout");
        let mut buffer = [0; 64];
        for (to, socket, what) in [
            ((Ipv4Addr::BROADCAST, 9997), &any, "every address at once"),
            ((THIS, 9997), &any, "the host's own address"),
            (
                (group, 5353),
                &joined,
                "a group joined on the machines' device",
            ),
        ] {
            let frame = udp_frame((address, 4444), to, b"to many");
            let heard = (0..3).any(|_| {
                std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
                socket.recv_from(&mut buffer).is_ok()
            });
            assert!(!heard, "the host hears nothing the machine sends to {what}");
        }

        let mut answered = false;
        for _ in 0..10 {
            std::io::Write::write_all(&mut &machine, &question_for_settings(address))
                .expect("the machine asks for its settings");
            let mut wait = libc::pollfd {
                fd: machine.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: poll reads and writes one pollfd, which lives across the call.
            if unsafe { libc::poll(&raw mut wait, 1, 200) } <= 0 {
                continue;
            }
            let mut frame = vec![0; 65_536];
            let read = (&machine).read(&mut frame).expect("a frame from the tap");
            let ip = &frame[VIRTIO_NET_HEADER + 14..read];
            if ip.len() > 24 && ip[9] == 17 && ip[20..24] == [0, 67, 0, 68] {
                answered = true;
                break;
            }
        }
        assert!(
            answered,
            "the machine's question for its settings is still answered"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_datagram_to_where_the_host_has_no_route_is_refused_by_the_host_from_its_own_address() {
    use std::io::Read as _;
    use std::os::fd::AsRawFd as _;
    isolated("no-route", |settings| {
        std::fs::write("/proc/sys/net/ipv4/conf/all/forwarding", "1")
            .expect("the host forwards what machines send, as a worker does");
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-noroute");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let machine = system::queue(&name).expect("a queue of the tap, as a vmm opens it");
        let host = std::net::UdpSocket::bind((THIS, 0)).expect("a socket on the host");
        (0..15)
            .find_map(|_| {
                host.send_to(b"to the machine", (address, 9999))
                    .expect("sent");
                receive(&machine, Duration::from_millis(200), |seen| {
                    seen.to == (address, 9999)
                })
            })
            .expect("the machine hears the host once its tap has a queue");
        let nowhere = Ipv4Addr::new(100, 64, 0, 9);
        let frame = udp_frame((address, 4444), (nowhere, 53), b"to nowhere");
        let mut buffer = vec![0; 65_536];
        let refused = (0..4).find_map(|_| {
            std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
            let deadline = std::time::Instant::now() + Duration::from_millis(1100);
            while std::time::Instant::now() < deadline {
                let mut wait = libc::pollfd {
                    fd: machine.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: poll reads and writes one pollfd, which lives across the call.
                if unsafe { libc::poll(&raw mut wait, 1, 50) } <= 0 {
                    continue;
                }
                let read = (&machine).read(&mut buffer).expect("a frame from the tap");
                let ip = &buffer[VIRTIO_NET_HEADER + 14..read];
                if ip.len() >= 28 && ip[9] == 1 && ip[20] == 3 {
                    let from = Ipv4Addr::new(ip[12], ip[13], ip[14], ip[15]);
                    let quoted = Ipv4Addr::new(ip[44], ip[45], ip[46], ip[47]);
                    return Some((from, ip[21], quoted));
                }
            }
            None
        });
        let (from, code, quoted) = refused.expect("the host answers that it has no route");
        assert_eq!(
            (from, quoted),
            (THIS, nowhere),
            "the host's own address says it, of the datagram sent to nowhere (code {code})"
        );
    });
}

/// A raw socket that sees every TCP segment the host takes for itself.
fn tcp_taken() -> std::os::fd::OwnedFd {
    // SAFETY: socket has no memory preconditions; a descriptor it returns is owned by no one else.
    let raw = unsafe { libc::socket(libc::AF_INET, libc::SOCK_RAW, libc::IPPROTO_TCP) };
    assert!(
        raw >= 0,
        "a raw socket: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: raw is a descriptor just opened here and owned by nothing else.
    let raw = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) };
    let wait = libc::timeval {
        tv_sec: 0,
        tv_usec: 300_000,
    };
    // SAFETY: wait is a timeval that lives across the call, its size given.
    let set = unsafe {
        libc::setsockopt(
            std::os::fd::AsRawFd::as_raw_fd(&raw),
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&raw const wait).cast(),
            u32::try_from(size_of::<libc::timeval>()).expect("small"),
        )
    };
    assert_eq!(set, 0, "a timeout: {}", std::io::Error::last_os_error());
    raw
}

/// A TCP socket of the host's, bound to `from`, asking `to` for a
/// connection: its opening goes out at once and the socket waits.
fn connecting(from: (Ipv4Addr, u16), to: (Ipv4Addr, u16)) -> std::os::fd::OwnedFd {
    let address = |(ip, port): (Ipv4Addr, u16)| libc::sockaddr_in {
        sin_family: libc::sa_family_t::try_from(libc::AF_INET).expect("a family"),
        sin_port: port.to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(ip.octets()),
        },
        sin_zero: [0; 8],
    };
    let length = libc::socklen_t::try_from(size_of::<libc::sockaddr_in>()).expect("a length");
    // SAFETY: socket has no memory preconditions; a descriptor it returns is owned by no one else.
    let raw = unsafe {
        libc::socket(
            libc::AF_INET,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK,
            libc::IPPROTO_TCP,
        )
    };
    assert!(raw >= 0, "a socket: {}", std::io::Error::last_os_error());
    // SAFETY: raw is a descriptor just opened here and owned by nothing else.
    let owned = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(raw) };
    let bound = address(from);
    // SAFETY: bound is a sockaddr_in that lives across the call, its size given.
    let done = unsafe { libc::bind(raw, (&raw const bound).cast(), length) };
    assert_eq!(done, 0, "bound: {}", std::io::Error::last_os_error());
    let peer = address(to);
    // SAFETY: peer is a sockaddr_in that lives across the call, its size given.
    let done = unsafe { libc::connect(raw, (&raw const peer).cast(), length) };
    let error = std::io::Error::last_os_error();
    assert!(
        done == 0 || error.raw_os_error() == Some(libc::EINPROGRESS),
        "connecting: {error}"
    );
    owned
}

/// Whether the host took a TCP segment from `from` to its port `port` before
/// the raw socket's timeout.
fn took(raw: &std::os::fd::OwnedFd, from: Ipv4Addr, port: u16) -> bool {
    let mut buffer = [0u8; 128];
    loop {
        // SAFETY: buffer lives across the call and its length is given.
        let read = unsafe {
            libc::recv(
                std::os::fd::AsRawFd::as_raw_fd(raw),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                0,
            )
        };
        let Ok(read) = usize::try_from(read) else {
            return false;
        };
        let header = usize::from(buffer[0] & 0x0f) * 4;
        if read >= header + 4
            && buffer[12..16] == from.octets()
            && buffer[header + 2..header + 4] == port.to_be_bytes()
        {
            return true;
        }
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_host_hears_a_machine_on_another_worker_answer_through_the_tunnel_under_a_strict_check() {
    isolated("tunnel-host", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-tunhost");
        network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let lo = system::index("lo").expect("lo");
        network
            .netlink
            .add_address(lo, OTHER)
            .expect("the other worker's address, to wrap from");
        let wrapped = |frame: Vec<u8>| {
            let mut inner = frame[VIRTIO_NET_HEADER..].to_vec();
            inner[..6].copy_from_slice(&[0x02, 0, 0, 0, 0, 0x99]);
            let vni = maps::wrapped::NORMAL.to_be_bytes();
            let mut wrapped = vec![0, 0, 0x65, 0x58, vni[1], vni[2], vni[3], 0];
            wrapped.extend(inner);
            wrapped
        };
        let other = std::net::UdpSocket::bind((OTHER, 0)).expect("a socket on the other worker");
        let remote = Ipv4Addr::new(10, 1, 2, 4);

        let taken = tcp_taken();
        let unasked = wrapped(tcp_frame((remote, 4444), (THIS, 9995), 0x12));
        let heard = (0..5).any(|_| {
            other
                .send_to(&unasked, (THIS, maps::GENEVE_PORT))
                .expect("sent wrapped");
            took(&taken, remote, 9995)
        });
        assert!(!heard, "the host hears no answer to what it did not open");
        let _opening = connecting((THIS, 9997), (remote, 4444));
        let answer = wrapped(tcp_frame((remote, 4444), (THIS, 9997), 0x12));
        let heard = (0..10).any(|_| {
            other
                .send_to(&answer, (THIS, maps::GENEVE_PORT))
                .expect("sent wrapped");
            took(&taken, remote, 9997)
        });
        assert!(
            heard,
            "the host hears the machine's answer on the other worker"
        );

        let service = std::net::UdpSocket::bind((THIS, 9996)).expect("a service on the host");
        service
            .set_read_timeout(Some(Duration::from_millis(300)))
            .expect("a timeout");
        let opening = wrapped(udp_frame(
            (remote, 4444),
            (THIS, 9996),
            b"through the tunnel",
        ));
        let mut buffer = [0; 64];
        let heard = (0..5).any(|_| {
            other
                .send_to(&opening, (THIS, maps::GENEVE_PORT))
                .expect("sent wrapped");
            service.recv_from(&mut buffer).is_ok()
        });
        assert!(
            !heard,
            "a machine on another worker opens nothing to this host"
        );
    });
}

fn forwarded() -> u64 {
    let snmp = std::fs::read_to_string("/proc/thread-self/net/snmp").expect("the snmp counters");
    let mut lines = snmp.lines().filter(|line| line.starts_with("Ip:"));
    let names = lines.next().expect("the names");
    let values = lines.next().expect("the values");
    names
        .split_whitespace()
        .zip(values.split_whitespace())
        .find(|(name, _)| *name == "ForwDatagrams")
        .and_then(|(_, value)| value.parse().ok())
        .expect("ForwDatagrams")
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn what_a_machine_sends_to_the_outside_is_forwarded_under_a_strict_check() {
    isolated("outside-strict", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-strict");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        std::fs::write("/proc/sys/net/ipv4/ip_forward", "1").expect("forwarding on");
        let far = Ipv4Addr::new(198, 51, 100, 9);
        network
            .netlink
            .make_pair("vx-out", "vx-outp")
            .expect("a card to the outside");
        for card in ["vx-out", "vx-outp"] {
            let index = system::index(card).expect("the card");
            network.netlink.set(index, Change::Up).expect("up");
        }
        let card = system::index("vx-out").expect("the card");
        let near = Ipv4Addr::new(198, 51, 100, 1);
        network.netlink.add_address(card, near).expect("an address");
        network
            .netlink
            .add_route(card, far, near)
            .expect("a route to the outside");
        let machine = system::queue(&name).expect("a queue of the tap, as a vmm opens it");

        let before = forwarded();
        let frame = udp_frame((address, 4444), (far, 9999), b"to the outside");
        let sent = (0..10).any(|_| {
            std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
            std::thread::sleep(Duration::from_millis(100));
            forwarded() > before
        });
        assert!(
            sent,
            "the host forwards what the machine sends to the outside"
        );
    });
}

/// A public flow whose answers left from the worker the machine comes from
/// leaves from this one under the same public port, from the first packet,
/// when the port's address lies in this worker's own ranges whose answers
/// leave from it; otherwise its answers go back through the ingress node. A
/// carry undone takes the answers away with the flow, and forgetting the
/// machine's connections forgets them.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_public_flow_carried_keeps_its_answers_leaving_from_the_worker_when_they_are_this_workers() {
    use std::net::SocketAddrV4;

    use crate::{Connections, Flow, PublicFlow};
    isolated("carried-answers", |mut settings| {
        settings.answered_from = vec!["198.51.100.0/24".parse().expect("a block")];
        let mut network = Network::open(settings).expect("the network opens");
        let machine = Ipv4Addr::new(10, 1, 2, 3);
        let public = |port: u16, answers: Option<SocketAddrV4>| PublicFlow {
            flow: Flow {
                machine,
                machine_port: 80,
                other: Ipv4Addr::new(203, 0, 113, 7),
                other_port: port,
                transport: Transport::Tcp,
            },
            ingress: INGRESS,
            answers,
        };
        let ours = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443);
        let theirs = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 443);
        for under in [ours, theirs] {
            in_the_view(&mut network, (machine, 80), under, Transport::Tcp);
        }
        let given = Connections {
            public: vec![
                public(40000, Some(ours)),
                public(40001, Some(theirs)),
                public(40002, None),
            ],
            outside: Vec::new(),
        };
        let carried = network
            .carry_for(&[machine], &given, Duration::from_secs(3600))
            .expect("carried");
        let mut kept = network
            .connections(machine)
            .expect("the connections")
            .public;
        kept.sort_by_key(|public| public.flow.other_port);
        assert_eq!(
            kept,
            [
                public(40000, Some(ours)),
                public(40001, None),
                public(40002, None)
            ],
            "only the answers under this worker's own range leave from it"
        );

        network.uncarry(&carried).expect("the carry is undone");
        let answers = table::<maps::FlowKey, maps::Back>(&mut network.ebpf, names::ANSWERS)
            .expect("the answers")
            .keys()
            .count();
        assert_eq!(answers, 0, "the answers go with the carry undone");

        network
            .carry(&given, Duration::from_secs(3600))
            .expect("carried again");
        network
            .forget_connections_of(&[machine])
            .expect("forgotten");
        let answers = table::<maps::FlowKey, maps::Back>(&mut network.ebpf, names::ANSWERS)
            .expect("the answers")
            .keys()
            .count();
        assert_eq!(answers, 0, "forgetting the machine forgets its answers");
    });
}

/// Has the worker's view of the ports, where its programs read it, have
/// the public port `under` point at `machine`, as an apply that follows
/// the cluster writes it.
pub(super) fn in_the_view(
    network: &mut Network,
    machine: (Ipv4Addr, u16),
    under: std::net::SocketAddrV4,
    transport: Transport,
) {
    table::<maps::Pointed, u8>(&mut network.ebpf, names::POINTED)
        .expect("the worker's view of the ports")
        .insert(
            &maps::Pointed {
                machine: machine.0.octets(),
                public: under.ip().octets(),
                machine_port: machine.1.to_be_bytes(),
                public_port: under.port().to_be_bytes(),
                protocol: crate::entries::protocol(transport),
                _pad: [0; 3],
            },
            &1,
            0,
        )
        .expect("a port in the view");
}

/// The ports of machines that public ports point at are written where the
/// programs read them, whatever the port's public address, IPv6 too, and
/// follow the ports: a port taken away takes its machine's port out.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_ports_public_ports_point_at_are_kept_where_the_programs_read_them() {
    isolated("published", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-publish-a");
        let a = Ipv4Addr::new(10, 1, 2, 3);
        let b = Ipv4Addr::new(10, 1, 2, 5);
        network
            .tap(&first, crate::Scope::Cluster, a)
            .expect("the tap");
        let mut given = routes(&first);
        given.nets[0].owner = "mch_a".to_owned();
        let reply = |machine: Ipv4Addr, port: u16, protocol: Transport, v4: bool| ReplyRoute {
            address: machine,
            protocol,
            port,
            ingress: INGRESS,
            public: v4.then(|| std::net::SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 10), 443)),
        };
        let published = |network: &mut Network| {
            let mut kept: Vec<(Address, u16, u8)> =
                table::<maps::Published, u8>(&mut network.ebpf, names::PUBLISHED)
                    .expect("the published ports")
                    .keys()
                    .map(|key| {
                        let key = key.expect("a key");
                        (
                            key.machine,
                            u16::from_be_bytes(key.machine_port),
                            key.protocol,
                        )
                    })
                    .collect();
            kept.sort_unstable();
            kept
        };
        given.replies = vec![
            reply(a, 8080, Transport::Tcp, true),
            reply(a, 53, Transport::Udp, true),
            reply(b, 22, Transport::Tcp, false),
        ];
        network.apply(&given).expect("apply");
        assert_eq!(
            published(&mut network),
            [
                (a.octets(), 53, maps::protocol::UDP),
                (a.octets(), 8080, maps::protocol::TCP),
                (b.octets(), 22, maps::protocol::TCP),
            ]
        );
        given.replies = vec![reply(b, 22, Transport::Tcp, false)];
        network.apply(&given).expect("apply");
        assert_eq!(
            published(&mut network),
            [(b.octets(), 22, maps::protocol::TCP)],
            "a port taken away takes its machine's port out"
        );
    });
}

/// The connections a machine opened itself from a port a public port points
/// at are kept apart: taken from the record of openings at the first look
/// at the ports (an upgrade), carried with a move and undone with it, and
/// let go once idle past the host's own record of them, refreshed from the
/// record of openings while it has them.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machines_own_openings_from_published_ports_are_kept_apart() {
    use crate::{Connections, Flow, OutsideFlow};
    isolated("own-opened", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-own-a");
        let a = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&first, crate::Scope::Cluster, a)
            .expect("the tap");
        let key = |port: u16, other_port: u16| maps::FlowKey {
            machine: a.octets(),
            caller: [203, 0, 113, 7],
            machine_port: port.to_be_bytes(),
            caller_port: other_port.to_be_bytes(),
            protocol: maps::protocol::TCP,
            _pad: [0; 3],
        };
        // The programs' clock as of a host up for days, whatever this one's.
        let now = 1_000_000_000_000_000u64;
        let note = |network: &mut Network, name: &'static str, key: &maps::FlowKey, at: u64| {
            table::<maps::FlowKey, u64>(&mut network.ebpf, name)
                .expect("the map")
                .insert(key, &at, 0)
                .expect("noted");
        };
        let own = |network: &mut Network| {
            let mut kept: Vec<(u16, u16, u64)> =
                table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                    .expect("the own openings")
                    .iter()
                    .map(|entry| {
                        let (key, at) = entry.expect("an entry");
                        (
                            u16::from_be_bytes(key.machine_port),
                            u16::from_be_bytes(key.caller_port),
                            at,
                        )
                    })
                    .collect();
            kept.sort_unstable();
            kept
        };
        // Opened before this build: one from the published port, one not.
        note(&mut network, names::OPENED, &key(4001, 4001), now);
        note(&mut network, names::OPENED, &key(40000, 443), now);
        let mut given = routes(&first);
        given.nets[0].owner = "mch_a".to_owned();
        given.replies = vec![ReplyRoute {
            address: a,
            protocol: Transport::Tcp,
            port: 4001,
            ingress: INGRESS,
            public: Some(std::net::SocketAddrV4::new(
                Ipv4Addr::new(203, 0, 113, 10),
                4001,
            )),
        }];
        network.apply(&given).expect("apply");
        assert!(
            own(&mut network).is_empty(),
            "nothing taken under the lock of an apply"
        );
        assert!(
            network.own_seeding_due(),
            "due once the ports are known, after the load that made the record"
        );
        assert!(!network.own_seeding_due(), "and once");
        assert_eq!(crate::seed_own_openings(&pins).expect("taken"), 1);
        assert_eq!(
            own(&mut network),
            [(4001, 4001, maps::own::value(now, maps::own::OPEN))],
            "taken from the record of openings"
        );

        // A move's carry brings one opened from the published port.
        let carried = network
            .carry_for(
                &[a],
                &Connections {
                    public: Vec::new(),
                    outside: vec![OutsideFlow {
                        flow: Flow {
                            machine: a,
                            machine_port: 4001,
                            other: Ipv4Addr::new(203, 0, 113, 7),
                            other_port: 9000,
                            transport: Transport::Tcp,
                        },
                        card_of: THIS,
                        idle: Duration::from_secs(1),
                        left: None,
                    }],
                },
                Duration::from_secs(3600),
            )
            .expect("carried");
        assert!(
            own(&mut network).iter().any(|(_, other, _)| *other == 9000),
            "carried as the machine's own"
        );
        network.uncarry(&carried).expect("undone");
        assert!(
            own(&mut network).iter().all(|(_, other, _)| *other != 9000),
            "undone with the carry"
        );

        // Each by its own measure, from its last segment: an open one idle
        // past the host's record of it goes, and so does an opening nothing
        // answered and a closing one past the host's wait; an open one the
        // record of openings has lately is refreshed and stays.
        let bounds = crate::OwnBounds {
            idle: Duration::from_secs(600),
            closing: Duration::from_secs(5),
        };

        let ago = |seconds: u64| now.saturating_sub(seconds * 1_000_000_000);
        let state = |at: u64, state: u64| maps::own::value(at, state);
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7000),
            state(ago(900), maps::own::OPEN),
        );
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7001),
            state(ago(240), maps::own::OPENING),
        );
        // Unanswered: the record of openings has nothing later than its SYN.
        note(&mut network, names::OPENED, &key(4001, 7001), ago(240));
        // One a hibernation forgot from the record of openings within the
        // minute after its SYN: not to be taken for unanswered.
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7005),
            state(ago(240), maps::own::OPENING),
        );
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7002),
            state(ago(60), maps::own::CLOSING),
        );
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7003),
            state(ago(60), maps::own::OPEN),
        );
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 4001),
            state(ago(900), maps::own::OPEN),
        );
        // An opening the machine sent more after: answered.
        note(
            &mut network,
            names::OWN_OPENED,
            &key(4001, 7004),
            state(ago(240), maps::own::OPENING),
        );
        let fresh = now;
        note(&mut network, names::OPENED, &key(4001, 4001), fresh);
        note(&mut network, names::OPENED, &key(4001, 7004), fresh);
        for (machine, at) in [(a.octets(), ago(900)), ([10, 1, 2, 9], ago(60))] {
            table::<Address, u64>(&mut network.ebpf, names::OWN_REFUSED)
                .expect("the refused")
                .insert(&machine, &at, 0)
                .expect("refused");
        }

        crate::network::sweep_own_openings_at(&pins, &bounds, now).expect("swept");
        assert_eq!(
            own(&mut network),
            [
                (4001, 4001, state(fresh, maps::own::OPEN)),
                (4001, 7003, state(ago(60), maps::own::OPEN)),
                (4001, 7004, state(fresh, maps::own::OPEN)),
                (4001, 7005, state(ago(240), maps::own::OPEN)),
            ],
            "each by its own measure"
        );
        assert_eq!(
            table::<Address, u64>(&mut network.ebpf, names::OWN_COUNT)
                .expect("the counts")
                .get(&a.octets(), 0)
                .expect("counted"),
            4,
            "the machine's share counted again"
        );
        let refused: Vec<Address> = table::<Address, u64>(&mut network.ebpf, names::OWN_REFUSED)
            .expect("the refused")
            .keys()
            .collect::<Result<_, _>>()
            .expect("keys");
        assert_eq!(
            refused,
            [[10, 1, 2, 9]],
            "a refusal past the host's record of a connection ends"
        );
    });
}

/// A machine that dialled its whole share from a published port, each dial
/// closed by a FIN, has its share back once the host's wait after a close is
/// past: the sweep lets the closed ones go and counts the machine again, so
/// its next opening is noted.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_share_used_by_dials_closed_with_a_fin_comes_back_after_the_hosts_wait() {
    isolated("own-closed", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let machine = [10, 1, 2, 3];
        let share = maps::most::OWN_SHARE;
        let now = 1_000_000_000_000_000u64;
        let closed = maps::own::value(now.saturating_sub(10_000_000_000), maps::own::CLOSING);
        {
            let mut own = table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings");
            for at in 0..share {
                let [_, _, c, d] = u32::try_from(at).expect("a dial").to_be_bytes();
                let key = maps::FlowKey {
                    machine,
                    caller: [203, 0, 113, c],
                    machine_port: 4001u16.to_be_bytes(),
                    caller_port: u16::from_be_bytes([d, 1]).to_be_bytes(),
                    protocol: maps::protocol::TCP,
                    _pad: [0; 3],
                };
                own.insert(&key, &closed, 0).expect("a dial");
            }
        }
        table::<Address, u64>(&mut network.ebpf, names::OWN_COUNT)
            .expect("the counts")
            .insert(&machine, &share, 0)
            .expect("its share used");
        let bounds = crate::OwnBounds {
            idle: Duration::from_secs(600),
            closing: Duration::from_secs(5),
        };

        crate::network::sweep_own_openings_at(&pins, &bounds, now).expect("swept");
        assert_eq!(
            table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings")
                .keys()
                .count(),
            0
        );
        assert!(
            table::<Address, u64>(&mut network.ebpf, names::OWN_COUNT)
                .expect("the counts")
                .get(&machine, 0)
                .is_err(),
            "the share is the machine's again: its next opening is noted"
        );
    });
}

/// What one sweep of a full record of the machines' own openings costs, in
/// an apply and under the network's lock: a measure, run by hand.
#[test]
#[ignore = "a measure, run by hand: needs CAP_NET_ADMIN and CAP_BPF"]
fn what_a_sweep_of_a_full_record_of_own_openings_costs() {
    isolated("own-swept", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let now = u64::try_from(crate::system::monotonic().as_nanos()).expect("nanoseconds");
        let open = maps::own::value(now, maps::own::OPEN);
        {
            let mut opened = table::<maps::FlowKey, u64>(&mut network.ebpf, names::OPENED)
                .expect("the openings");
            for at in 0..maps::most::FLOWS {
                let [a, b, c, d] = at.to_be_bytes();
                let key = maps::FlowKey {
                    machine: [10, 2, a, b],
                    caller: [203, 0, 113, 7],
                    machine_port: 4001u16.to_be_bytes(),
                    caller_port: u16::from_be_bytes([c, d]).to_be_bytes(),
                    protocol: maps::protocol::TCP,
                    _pad: [0; 3],
                };
                opened.insert(&key, &now, 0).expect("room");
            }
            let mut published = table::<maps::Published, u8>(&mut network.ebpf, names::PUBLISHED)
                .expect("the published");
            published
                .insert(
                    &maps::Published {
                        machine: [10, 2, 0, 0],
                        machine_port: 4001u16.to_be_bytes(),
                        protocol: maps::protocol::TCP,
                        _pad: 0,
                    },
                    &1,
                    0,
                )
                .expect("published");
        }
        let started = std::time::Instant::now();
        let taken = crate::seed_own_openings(&pins).expect("taken");
        eprintln!(
            "COSTS taking in a full record of openings ({} of them, {taken} from a published port): {:?}",
            maps::most::FLOWS,
            started.elapsed()
        );
        {
            let mut own = table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings");
            for at in 0..maps::most::OWN_OPENED {
                let [a, b, c, d] = at.to_be_bytes();
                let key = maps::FlowKey {
                    machine: [10, 1, a, b],
                    caller: [203, 0, 113, 7],
                    machine_port: 4001u16.to_be_bytes(),
                    caller_port: u16::from_be_bytes([c, d]).to_be_bytes(),
                    protocol: maps::protocol::TCP,
                    _pad: [0; 3],
                };
                if own.insert(&key, &open, 0).is_err() {
                    break;
                }
            }
        }
        for _ in 0..3 {
            let started = std::time::Instant::now();
            crate::sweep_own_openings(&pins, &crate::OwnBounds::of_this_host()).expect("swept");
            eprintln!(
                "COSTS a sweep of {} own openings, none gone: {:?}",
                maps::most::OWN_OPENED,
                started.elapsed()
            );
        }
    });
}

/// An address that comes back as another machine's takes none of the first
/// machine's own openings, their count or its refusal; one that comes back
/// as the same machine's, as after a hibernation and a wake, keeps them.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_given_to_another_machine_inherits_no_own_openings() {
    isolated("own-anew", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-anew-a");
        let a = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&first, crate::Scope::Cluster, a)
            .expect("the tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        let key = maps::FlowKey {
            machine: a.octets(),
            caller: [203, 0, 113, 7],
            machine_port: 4001u16.to_be_bytes(),
            caller_port: 443u16.to_be_bytes(),
            protocol: maps::protocol::TCP,
            _pad: [0; 3],
        };
        let note = |network: &mut Network| {
            table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings")
                .insert(&key, &maps::own::value(1, maps::own::OPEN), 0)
                .expect("noted");
            for name in [names::OWN_COUNT, names::OWN_REFUSED] {
                table::<Address, u64>(&mut network.ebpf, name)
                    .expect("by machine")
                    .insert(&a.octets(), &1, 0)
                    .expect("noted");
            }
        };
        let kept = |network: &mut Network| {
            (
                table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                    .expect("the own openings")
                    .get(&key, 0)
                    .is_ok(),
                table::<Address, u64>(&mut network.ebpf, names::OWN_COUNT)
                    .expect("the counts")
                    .get(&a.octets(), 0)
                    .is_ok(),
                table::<Address, u64>(&mut network.ebpf, names::OWN_REFUSED)
                    .expect("the refused")
                    .get(&a.octets(), 0)
                    .is_ok(),
            )
        };
        let net = given.nets[0].clone();
        let owned_by = |owner: &str| {
            let mut net = net.clone();
            net.owner = owner.to_owned();
            net
        };
        given.nets = vec![owned_by("mch_a")];
        network.apply(&given).expect("apply");
        note(&mut network);
        // Hibernated and woken: the address leaves and comes back as mch_a's.
        given.nets.clear();
        network.apply(&given).expect("the address leaves");
        given.nets = vec![owned_by("mch_a")];
        network.apply(&given).expect("the same machine's again");
        assert_eq!(
            kept(&mut network),
            (true, true, true),
            "kept through a wake"
        );
        // Removed, and the address given to another machine later.
        given.nets.clear();
        network.apply(&given).expect("the address leaves");
        given.nets = vec![owned_by("mch_b")];
        network.apply(&given).expect("another machine's");
        assert_eq!(kept(&mut network), (false, false, false), "none inherited");
    });
}

/// The answers kept under a public port go once the port no longer points
/// at their machine's port: the port moved to another machine here, or
/// taken away. Those of a machine it points at stay, and so do none of
/// another protocol's.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_public_port_no_longer_a_machines_keeps_none_of_its_answers() {
    use std::net::SocketAddrV4;
    isolated("pointed", |mut settings| {
        settings.answered_from = vec!["203.0.113.0/24".parse().expect("a block")];
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-pointed-a");
        let second = tap("vx-pointed-b");
        let a = Ipv4Addr::new(10, 1, 2, 3);
        let b = Ipv4Addr::new(10, 1, 2, 5);
        network
            .tap(&first, crate::Scope::Cluster, a)
            .expect("the first tap");
        network
            .tap(&second, crate::Scope::Cluster, b)
            .expect("the second tap");
        let port = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 10), 443);
        let mut given = routes(&first);
        given.nets[0].owner = "mch_a".to_owned();
        given.nets.push(NetRoute {
            scope: crate::Scope::Cluster,
            owner: "mch_b".to_owned(),
            name: String::new(),
            address: b,
            network: NetworkId::new("network-a"),
            place: Place::Here {
                tap: second.clone(),
            },
            egress: Egress::Everything,
            at: Position(5),
        });
        let pointing = |machine: Ipv4Addr| ReplyRoute {
            address: machine,
            protocol: Transport::Tcp,
            port: 8080,
            ingress: INGRESS,
            public: Some(port),
        };
        let flow = |machine: Ipv4Addr, caller_port: u16, protocol: u8| maps::FlowKey {
            machine: machine.octets(),
            caller: [198, 51, 100, 7],
            machine_port: 8080u16.to_be_bytes(),
            caller_port: caller_port.to_be_bytes(),
            protocol,
            _pad: [0; 3],
        };
        let under = maps::Back {
            address: port.ip().octets(),
            port: port.port().to_be_bytes(),
            _pad: [0; 2],
        };
        let answer = |network: &mut Network, key: &maps::FlowKey| {
            table::<maps::FlowKey, maps::Back>(&mut network.ebpf, names::ANSWERS)
                .expect("the answers")
                .insert(key, &under, 0)
                .expect("an answer kept");
        };
        let kept = |network: &mut Network| {
            let mut kept: Vec<(Address, u16, u8)> =
                table::<maps::FlowKey, maps::Back>(&mut network.ebpf, names::ANSWERS)
                    .expect("the answers")
                    .keys()
                    .map(|key| {
                        let key = key.expect("a key");
                        (
                            key.machine,
                            u16::from_be_bytes(key.caller_port),
                            key.protocol,
                        )
                    })
                    .collect();
            kept.sort_unstable();
            kept
        };
        let tcp = maps::protocol::TCP;
        let udp = maps::protocol::UDP;

        answer(&mut network, &flow(a, 40000, tcp));
        answer(&mut network, &flow(a, 40001, udp));
        answer(&mut network, &flow(b, 40002, tcp));
        given.replies = vec![pointing(a)];
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network).len(),
            3,
            "nothing is judged before the worker's view names every port"
        );
        network.may_sweep();
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network),
            [(a.octets(), 40000, tcp)],
            "what the map kept from before is looked at once"
        );

        given.replies = vec![pointing(b)];
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network),
            [],
            "a port moved to another machine here leaves nothing of the first"
        );
        answer(&mut network, &flow(b, 40003, tcp));
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network),
            [(b.octets(), 40003, tcp)],
            "the machine the port now points at keeps its answers"
        );
        let carried = |machine: Ipv4Addr, other_port: u16| crate::Connections {
            public: vec![crate::PublicFlow {
                flow: crate::Flow {
                    machine,
                    machine_port: 8080,
                    other: Ipv4Addr::new(198, 51, 100, 7),
                    other_port,
                    transport: Transport::Tcp,
                },
                ingress: INGRESS,
                answers: Some(port),
            }],
            outside: Vec::new(),
        };
        network
            .carry(&carried(a, 40009), Duration::from_secs(3600))
            .expect("carried");
        network
            .carry(&carried(b, 40010), Duration::from_secs(3600))
            .expect("carried");
        assert_eq!(
            kept(&mut network),
            [(b.octets(), 40003, tcp), (b.octets(), 40010, tcp)],
            "a carry that brings the first machine's answers under the port gives it none"
        );

        given.replies = Vec::new();
        let _ = network.apply(&given);
        assert_eq!(kept(&mut network), [], "a port taken away keeps none");
        answer(&mut network, &flow(b, 40012, tcp));
        assert!(
            network.again.load(std::sync::atomic::Ordering::SeqCst),
            "a removal has the next pass apply again"
        );
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network),
            [],
            "what a program wrote under an entry the last apply removed goes at the next"
        );
        network
            .carry(&carried(b, 40011), Duration::from_secs(3600))
            .expect("carried");
        let _ = network.apply(&given);
        let _ = network.apply(&given);
        assert_eq!(
            kept(&mut network),
            [],
            "nor does a carry under a port taken away, at any apply after"
        );
    });
}

/// A worker that opens again with fewer ranges whose answers leave from it
/// forgets the answers it kept under the addresses no longer among them:
/// the map outlives the program, and nothing of those flows leaves under a
/// removed address afterwards.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn opening_with_fewer_ranges_forgets_the_answers_under_the_addresses_taken_out() {
    use std::net::SocketAddrV4;

    use crate::{Connections, Flow, PublicFlow};
    isolated("answers-shrink", |mut settings| {
        let kept = "198.51.100.0/24".parse().expect("a block");
        let taken = "192.0.2.0/24".parse().expect("a block");
        settings.answered_from = vec![kept, taken];
        let machine = Ipv4Addr::new(10, 1, 2, 3);
        let public = |port: u16, answers: SocketAddrV4| PublicFlow {
            flow: Flow {
                machine,
                machine_port: 80,
                other: Ipv4Addr::new(203, 0, 113, 7),
                other_port: port,
                transport: Transport::Udp,
            },
            ingress: INGRESS,
            answers: Some(answers),
        };
        let stays = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 443);
        let goes = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 443);
        let mut network = Network::open(settings.clone()).expect("the network opens");
        for under in [stays, goes] {
            in_the_view(&mut network, (machine, 80), under, Transport::Udp);
        }
        network
            .carry(
                &Connections {
                    public: vec![public(40000, stays), public(40001, goes)],
                    outside: Vec::new(),
                },
                Duration::from_secs(3600),
            )
            .expect("carried");
        drop(network);

        settings.answered_from = vec![kept];
        let mut network = Network::open(settings).expect("the network opens again");
        let mut answers: Vec<(u16, Option<SocketAddrV4>)> = network
            .connections(machine)
            .expect("the connections")
            .public
            .iter()
            .map(|public| (public.flow.other_port, public.answers))
            .collect();
        answers.sort_unstable();
        assert_eq!(answers, [(40000, Some(stays)), (40001, None)]);
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_connections_of_a_machine_are_carried_to_the_worker_it_moves_to() {
    use crate::{Connections, Flow, OutsideFlow, PublicFlow};
    isolated("carried", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let machine = Ipv4Addr::new(10, 1, 2, 3);
        let flow = |port: u16, transport| Flow {
            machine,
            machine_port: port,
            other: Ipv4Addr::new(203, 0, 113, 7),
            other_port: 443,
            transport,
        };
        let hour = Duration::from_secs(3600);
        let given = Connections {
            public: vec![PublicFlow {
                flow: flow(80, Transport::Tcp),
                ingress: INGRESS,
                answers: None,
            }],
            outside: vec![
                OutsideFlow {
                    flow: flow(40000, Transport::Tcp),
                    card_of: OTHER,
                    idle: Duration::from_secs(5),
                    left: None,
                },
                OutsideFlow {
                    flow: flow(40001, Transport::Udp),
                    card_of: OTHER,
                    idle: Duration::ZERO,
                    left: Some(Duration::from_secs(60)),
                },
                OutsideFlow {
                    flow: flow(40002, Transport::Tcp),
                    card_of: THIS,
                    idle: Duration::from_secs(1),
                    left: None,
                },
                OutsideFlow {
                    flow: flow(40003, Transport::Tcp),
                    card_of: OTHER,
                    idle: hour * 2,
                    left: None,
                },
            ],
        };
        network.carry(&given, hour).expect("carried");

        let carried = network.connections(machine).expect("the connections");
        assert_eq!(carried.public, given.public);
        let mut outside = carried.outside.clone();
        outside.sort_by_key(|outside| outside.flow.machine_port);
        let ports: Vec<u16> = outside
            .iter()
            .map(|outside| outside.flow.machine_port)
            .collect();
        assert_eq!(ports, [40000, 40001, 40002]);
        assert_eq!(outside[0].card_of, OTHER);
        let left = outside[0].left.expect("left behind");
        assert!(
            left <= hour && left > hour - Duration::from_secs(60),
            "{left:?}"
        );
        assert_eq!(outside[1].card_of, OTHER);
        assert!(outside[1].left.expect("left behind") <= Duration::from_secs(60));
        assert_eq!(outside[2].card_of, THIS);
        assert!(outside[2].left.is_none());
        assert!(outside[2].idle >= Duration::from_secs(1));

        let elsewhere = network
            .connections(Ipv4Addr::new(10, 1, 2, 4))
            .expect("the connections of another machine");
        assert_eq!(elsewhere, Connections::default());
    });
}

/// A machine that left this worker keeps its outside connections leaving
/// through it; when it moves back and that move is called off, undoing the
/// move's carry removes only what the carry added and what its waiting
/// packets entered, never what the machine left here before.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn undoing_a_carry_keeps_what_the_machine_left_here_from_an_earlier_stay() {
    use crate::{Connections, Flow, OutsideFlow, PublicFlow};
    isolated("uncarried", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let machine = Ipv4Addr::new(10, 1, 2, 3);
        let other = Ipv4Addr::new(10, 1, 2, 4);
        let flow = |at: Ipv4Addr, port: u16| Flow {
            machine: at,
            machine_port: port,
            other: Ipv4Addr::new(203, 0, 113, 7),
            other_port: 443,
            transport: Transport::Tcp,
        };
        let hour = Duration::from_secs(3600);
        let left = |at, port| OutsideFlow {
            flow: flow(at, port),
            card_of: OTHER,
            idle: Duration::from_secs(1),
            left: None,
        };
        network
            .carry(
                &Connections {
                    public: vec![PublicFlow {
                        flow: flow(machine, 80),
                        ingress: INGRESS,
                        answers: None,
                    }],
                    outside: vec![left(machine, 41000)],
                },
                hour,
            )
            .expect("what the machine left here from its earlier stay");
        network
            .carry(
                &Connections {
                    public: vec![PublicFlow {
                        flow: flow(other, 81),
                        ingress: INGRESS,
                        answers: None,
                    }],
                    outside: Vec::new(),
                },
                hour,
            )
            .expect("another machine's");
        let carried = network
            .carry_for(
                &[machine],
                &Connections {
                    public: vec![PublicFlow {
                        flow: flow(machine, 8080),
                        ingress: INGRESS,
                        answers: None,
                    }],
                    outside: vec![
                        left(machine, 41000),
                        left(machine, 42000),
                        OutsideFlow {
                            flow: flow(machine, 43000),
                            card_of: THIS,
                            idle: Duration::from_secs(1),
                            left: None,
                        },
                    ],
                },
                hour,
            )
            .expect("this move's carry");
        network
            .carry(
                &Connections {
                    public: vec![PublicFlow {
                        flow: flow(machine, 9090),
                        ingress: INGRESS,
                        answers: None,
                    }],
                    outside: Vec::new(),
                },
                hour,
            )
            .expect("a public flow entered by a packet that waited here");

        let removed = network.uncarry(&carried).expect("the carry is undone");
        assert_eq!(
            removed, 4,
            "two public flows, the new left-behind flow and the one opened here"
        );
        let kept = network.connections(machine).expect("the connections");
        let ports = |flows: Vec<u16>| {
            let mut flows = flows;
            flows.sort_unstable();
            flows
        };
        assert_eq!(
            ports(
                kept.public
                    .iter()
                    .map(|public| public.flow.machine_port)
                    .collect()
            ),
            [80],
            "the public flow from the earlier stay stays"
        );
        assert_eq!(
            ports(
                kept.outside
                    .iter()
                    .map(|outside| outside.flow.machine_port)
                    .collect()
            ),
            [41000],
            "the flow it left here from its earlier stay still leaves through here"
        );
        assert_eq!(
            network
                .connections(other)
                .expect("the other's")
                .public
                .len(),
            1,
            "another machine's connections stay"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_tap_of_a_machine_on_its_way_holds_more_frames_a_queue() {
    isolated("lengthen", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-lengthen");
        network
            .tap(&name, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        network.lengthen(&name, 10_000).expect("lengthened");
        let shown = std::process::Command::new("ip")
            .args(["-o", "link", "show", name.as_str()])
            .output()
            .expect("ip runs");
        let shown = String::from_utf8_lossy(&shown.stdout);
        assert!(shown.contains("qlen 10000"), "{shown}");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_machine_reaches_a_host_service_at_its_address_and_is_known_by_its_own() {
    isolated("service", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-service");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let machine = system::queue(&name).expect("a queue of the tap, as a vmm opens it");
        carries(&mut network.netlink, &name);

        let at = Ipv4Addr::new(10, 0, 0, 53);
        let service =
            std::net::UdpSocket::bind((at, 5353)).expect("the service listens at its address");
        service
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("a timeout");
        let frame = udp_frame((address, 4444), (at, 5353), b"to the service");
        std::io::Write::write_all(&mut &machine, &frame).expect("the machine sends");
        let mut buffer = [0; 64];
        let (read, from) = service
            .recv_from(&mut buffer)
            .expect("the service hears the machine");
        assert_eq!(&buffer[..read], b"to the service");
        assert_eq!(from, (address, 4444).into());

        let seen = (0..15)
            .find_map(|_| {
                service
                    .send_to(b"from the service", from)
                    .expect("the service answers");
                receive(&machine, Duration::from_millis(200), |seen| {
                    seen.to == (address, 4444)
                })
            })
            .expect("the machine hears the service");
        assert_eq!(seen.from, at);
        assert_eq!(seen.payload, b"from the service");
    });
}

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

const SHOT: u32 = 2;

/// What the machines' program decides for `frame` (with its virtio header)
/// as it comes from the tap at `ifindex`.
fn decided(network: &mut Network, ifindex: u32, frame: &[u8]) -> u32 {
    use std::os::fd::{AsFd as _, AsRawFd as _};
    let frame = &frame[VIRTIO_NET_HEADER..];
    let classifier: &SchedClassifier = network
        .ebpf
        .program("at_the_machine")
        .expect("the machines' program")
        .try_into()
        .expect("a classifier");
    let fd = classifier.fd().expect("loaded").as_fd().as_raw_fd();
    let context = SkBuff {
        ifindex,
        ..SkBuff::default()
    };
    let mut out = vec![0_u8; 4096];
    let mut attr = TestRun {
        program: u32::try_from(fd).expect("a descriptor"),
        size_in: u32::try_from(frame.len()).expect("small"),
        size_out: u32::try_from(out.len()).expect("small"),
        data_in: frame.as_ptr() as u64,
        data_out: out.as_mut_ptr() as u64,
        repeat: 1,
        context_size_in: u32::try_from(size_of::<SkBuff>()).expect("small"),
        context_in: (&raw const context) as u64,
        ..TestRun::default()
    };
    // SAFETY: attr and the buffers it points to live across the call, their sizes given.
    let ran = unsafe {
        libc::syscall(
            libc::SYS_bpf,
            10 as libc::c_long,
            &raw mut attr,
            size_of::<TestRun>(),
        )
    };
    assert_eq!(ran, 0, "BPF_PROG_TEST_RUN: {}", io::Error::last_os_error());
    attr.retval
}

fn sh(script: &str) {
    let status = std::process::Command::new("sh")
        .args(["-c", &format!("set -e\n{script}")])
        .status()
        .expect("sh runs");
    assert!(status.success(), "{script}");
}

/// What the kernel's local table delivers here, but loopback and the
/// machines' own device (the gateway and the host services, which machines
/// reach as their rules say): each single address, and the first, a middle
/// and the last address of each range.
fn local_table() -> BTreeSet<Ipv4Addr> {
    let listed = std::process::Command::new("ip")
        .args(["-4", "route", "show", "table", "local"])
        .output()
        .expect("ip runs");
    let mut delivered = BTreeSet::new();
    for line in String::from_utf8_lossy(&listed.stdout).lines() {
        let mut words = line.split_whitespace();
        let (Some("local" | "broadcast"), Some(destination)) = (words.next(), words.next()) else {
            continue;
        };
        let (first, length) = destination.split_once('/').unwrap_or((destination, "32"));
        let first: Ipv4Addr = first.parse().expect("an address");
        let length: u32 = length.parse().expect("a length");
        if first.octets()[0] == 127 || line.contains(&format!(" dev {DEVICE} ")) {
            continue;
        }
        let last = u32::from(first) | (u32::MAX.checked_shr(length).unwrap_or(0));
        let middle = u32::from(first) + (last - u32::from(first)) / 2;
        delivered.extend([first, Ipv4Addr::from(middle), Ipv4Addr::from(last)]);
    }
    delivered
}

fn wide_held(network: &mut Network) -> u32 {
    aya::maps::Array::<_, u32>::try_from(
        network
            .ebpf
            .map_mut(names::WIDE_HELD)
            .expect("the count of wide ranges"),
    )
    .expect("an array")
    .get(&0, 0)
    .expect("the count")
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn whatever_the_local_table_delivers_here_a_machine_reaches_not() {
    isolated("local", |settings| {
        sh("ip link add vx-loc0 type veth peer name vx-loc1
            ip link set vx-loc0 up
            ip link set vx-loc1 up
            ip address add 192.0.2.1/24 dev vx-loc0
            ip address add 192.0.2.7/24 dev vx-loc0
            ip address add 198.51.100.0/31 dev vx-loc0
            ip address add 198.51.100.9/32 dev vx-loc0
            ip route add local 100.64.0.0/16 dev lo");
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-local");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let ifindex = system::index(name.as_str()).expect("the tap's index");
        sh("ip link add vx-loc2 type veth peer name vx-loc3
            ip link set vx-loc2 up
            ip address add 203.0.113.1/28 dev vx-loc2");
        let later = Ipv4Addr::new(203, 0, 113, 15);
        assert!(
            comes_to(&mut network, |here| here.contains(&later)),
            "a device made later and its broadcast address are kept within {COMES_WITHIN:?}"
        );
        let delivered = local_table();
        for expected in [
            [192, 0, 2, 1],
            [192, 0, 2, 7],
            [192, 0, 2, 255],
            [198, 51, 100, 0],
            [198, 51, 100, 9],
            [203, 0, 113, 1],
            [203, 0, 113, 15],
            [100, 64, 0, 0],
            [100, 64, 127, 255],
            [100, 64, 255, 255],
        ] {
            let expected = Ipv4Addr::from(expected);
            assert!(delivered.contains(&expected), "{expected} in {delivered:?}");
        }
        assert_eq!(wide_held(&mut network), 1);
        for to in &delivered {
            for (what, frame) in [
                (
                    "udp",
                    udp_frame((address, 4444), (*to, 9999), b"to the host"),
                ),
                ("tcp syn", tcp_frame((address, 4444), (*to, 22), 0x02)),
                ("tcp ack", tcp_frame((address, 4444), (*to, 22), 0x10)),
            ] {
                assert_eq!(
                    decided(&mut network, ifindex, &frame),
                    SHOT,
                    "{what} to {to}"
                );
            }
        }
        let outside = udp_frame((address, 4444), (Ipv4Addr::new(192, 0, 3, 9), 9999), b"out");
        assert_ne!(decided(&mut network, ifindex, &outside), SHOT);
        sh("ip route del local 100.64.0.0/16 dev lo");
        let started = std::time::Instant::now();
        while wide_held(&mut network) != 0 && started.elapsed() < COMES_WITHIN {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(wide_held(&mut network), 0, "a range taken away is let go");
        let freed = udp_frame(
            (address, 4444),
            (Ipv4Addr::new(100, 64, 3, 4), 9999),
            b"out",
        );
        assert_ne!(decided(&mut network, ifindex, &freed), SHOT);
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn whatever_any_table_delivers_here_a_machine_reaches_not() {
    isolated("tables", |settings| {
        sh("ip route add local 100.65.0.9 dev lo table main
            ip route add local 100.66.0.0/24 dev lo table 1000
            ip rule add to 100.66.0.0/24 lookup 1000");
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-tables");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let ifindex = system::index(name.as_str()).expect("the tap's index");
        let added = Ipv4Addr::new(100, 67, 0, 1);
        sh("ip route add local 100.67.0.1 dev lo table main");
        assert!(
            comes_to(&mut network, |here| here.contains(&added)),
            "a local route added later to a table but local is kept within {COMES_WITHIN:?}"
        );
        for to in [
            Ipv4Addr::new(100, 65, 0, 9),
            Ipv4Addr::new(100, 66, 0, 0),
            Ipv4Addr::new(100, 66, 0, 77),
            Ipv4Addr::new(100, 66, 0, 255),
            added,
        ] {
            for (what, frame) in [
                (
                    "udp",
                    udp_frame((address, 4444), (to, 9999), b"to the host"),
                ),
                ("tcp syn", tcp_frame((address, 4444), (to, 22), 0x02)),
                ("tcp ack", tcp_frame((address, 4444), (to, 22), 0x10)),
                ("tcp rst", tcp_frame((address, 4444), (to, 22), 0x04)),
            ] {
                assert_eq!(
                    decided(&mut network, ifindex, &frame),
                    SHOT,
                    "{what} to {to}"
                );
            }
        }
        let outside = udp_frame(
            (address, 4444),
            (Ipv4Addr::new(100, 66, 1, 1), 9999),
            b"out",
        );
        assert_ne!(decided(&mut network, ifindex, &outside), SHOT);
    });
}

/// `ip` commands for local ranges `from..to` of table main, one /24 each.
fn local_ranges(verb: &str, from: u32, to: u32) -> String {
    (from..to)
        .map(|at| {
            format!(
                "route {verb} local 100.{}.{}.0/24 dev lo table main\n",
                64 + at / 256,
                at % 256
            )
        })
        .collect()
}

fn ip_batch(commands: &str) {
    let mut ip = std::process::Command::new("ip")
        .args(["-batch", "-"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .expect("ip runs");
    std::io::Write::write_all(ip.stdin.as_mut().expect("its input"), commands.as_bytes())
        .expect("written");
    assert!(ip.wait().expect("ip ends").success(), "ip -batch");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn more_ranges_than_the_programs_keep_are_refused_and_the_last_ones_kept() {
    let most = virtax_network_maps::most::WIDE;
    isolated("too-many", |settings| {
        ip_batch(&local_ranges("add", 0, most + 1));
        match Network::open(settings.clone()) {
            Err(crate::Error::TooManyRanges { held, most: told }) => {
                assert_eq!((held, told), (most as usize + 1, most));
            }
            Err(error) => panic!("refused for something else: {error}"),
            Ok(_) => panic!("a network opened that keeps a range from the machines not"),
        }
        ip_batch(&local_ranges("del", most, most + 1));
        let mut network = Network::open(settings).expect("the network opens at the cap");
        assert_eq!(wide_held(&mut network), most);
        ip_batch(&local_ranges("add", most, most + 1));
        std::thread::sleep(Duration::from_secs(1));
        assert_eq!(
            wide_held(&mut network),
            most,
            "a new set that does not fit leaves the last one kept"
        );
        ip_batch(&local_ranges("del", 0, 2));
        let started = std::time::Instant::now();
        while wide_held(&mut network) != most - 1 && started.elapsed() < COMES_WITHIN {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            wide_held(&mut network),
            most - 1,
            "one that fits again is taken"
        );
    });
}

fn wide_ranges(network: &mut Network) -> BTreeSet<(Address, u32)> {
    aya::maps::LpmTrie::<_, Address, u8>::try_from(
        network.ebpf.map_mut(names::WIDE).expect("the wide ranges"),
    )
    .expect("a trie")
    .keys()
    .map(|key| {
        let key = key.expect("a key");
        (key.data(), key.prefix_len())
    })
    .collect()
}

/// Waits until the wide ranges held are as `wanted` says, or for as long
/// as anything that comes takes; says whether they came to be.
fn wide_comes_to(
    network: &mut Network,
    wanted: impl Fn(&BTreeSet<(Address, u32)>) -> bool,
) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < COMES_WITHIN {
        if wanted(&wide_ranges(network)) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn at_the_cap_a_range_the_host_still_delivers_goes_only_once_what_replaces_it_is_in() {
    let most = virtax_network_maps::most::WIDE;
    let eight = ([198, 0, 0, 0], 8);
    let sixteen = ([198, 18, 0, 0], 16);
    let low = ([198, 0, 0, 0], 9);
    let high = ([198, 128, 0, 0], 9);
    isolated("cap-first", |settings| {
        ip_batch(&local_ranges("add", 0, most - 1));
        sh("ip route add local 198.18.0.0/16 dev lo table main");
        let mut network = Network::open(settings).expect("the network opens at the cap");
        assert_eq!(wide_held(&mut network), most);

        sh("ip route add local 198.0.0.0/8 dev lo table main
            ip route del local 198.18.0.0/16 dev lo table main");
        assert!(
            wide_comes_to(&mut network, |held| held.contains(&eight)
                && !held.contains(&sixteen)),
            "a range the new one covers goes first, and the new one is taken"
        );
        assert_eq!(wide_held(&mut network), most);

        ip_batch(&local_ranges("del", 0, 1));
        assert!(wide_comes_to(&mut network, |held| held.len() == most as usize - 1));
        sh("ip route add local 198.0.0.0/9 dev lo table main
            ip route add local 198.128.0.0/9 dev lo table main
            ip route del local 198.0.0.0/8 dev lo table main");
        std::thread::sleep(Duration::from_secs(1));
        let held = wide_ranges(&mut network);
        assert!(
            held.contains(&eight) && !(held.contains(&low) && held.contains(&high)),
            "with no room for both halves, the range that covers them stays: {:?}",
            held.iter()
                .filter(|(first, _)| first[0] == 198)
                .collect::<Vec<_>>()
        );

        ip_batch(&local_ranges("del", 1, 2));
        assert!(
            wide_comes_to(&mut network, |held| held.contains(&low)
                && held.contains(&high)
                && !held.contains(&eight)),
            "once a range nothing new needs goes, both halves are taken and the whole let go"
        );
        assert_eq!(wide_held(&mut network), most - 1);
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_restart_never_lets_go_of_the_hosts_addresses_while_the_old_programs_run() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    isolated("restart", |settings| {
        sh("ip link add vx-rs0 type veth peer name vx-rs1
            ip link set vx-rs0 up
            ip address add 192.0.2.1/24 dev vx-rs0");
        let first = Network::open(settings.clone()).expect("the network opens");
        drop(first);
        let pin = settings.pins.join(names::NODES);
        let stop = AtomicBool::new(false);
        let looked = AtomicUsize::new(0);
        let missed = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let map: aya::maps::HashMap<_, Address, u8> = aya::maps::HashMap::try_from(
                    aya::maps::Map::from_map_data(
                        aya::maps::MapData::from_pin(&pin).expect("the pinned map"),
                    )
                    .expect("a map"),
                )
                .expect("a hash map");
                while !stop.load(Ordering::Relaxed) {
                    for address in [[192, 0, 2, 1], [192, 0, 2, 255], THIS.octets()] {
                        looked.fetch_add(1, Ordering::Relaxed);
                        if map.get(&address, 0).is_err() {
                            missed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
            std::thread::sleep(Duration::from_millis(20));
            let again = Network::open(settings.clone()).expect("the network opens again");
            std::thread::sleep(Duration::from_millis(20));
            stop.store(true, Ordering::Relaxed);
            drop(again);
        });
        assert!(looked.load(Ordering::Relaxed) > 0);
        assert_eq!(
            missed.load(Ordering::Relaxed),
            0,
            "of {} looks",
            looked.load(Ordering::Relaxed)
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_drops_are_said_by_their_reasons_and_by_no_program() {
    isolated("drops", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-drops");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        network.apply(&routes(&name)).expect("apply");
        let ifindex = system::index(name.as_str()).expect("the tap's index");
        network.drops_since();
        let spoofed = udp_frame(
            (Ipv4Addr::new(10, 1, 2, 99), 4444),
            (Ipv4Addr::new(192, 0, 3, 9), 9999),
            b"not mine",
        );
        let to_a_group = udp_frame(
            (address, 4444),
            (Ipv4Addr::new(224, 0, 0, 251), 5353),
            b"to many",
        );
        for frame in [&spoofed, &to_a_group, &to_a_group] {
            assert_eq!(decided(&mut network, ifindex, frame), SHOT);
        }
        let counted = network.drops_since();
        let mut dropped = counted.dropped.clone();
        dropped.sort_unstable();
        assert_eq!(dropped, [("node", 2), ("spoofed", 1)]);
        assert!(counted.carried_back.is_empty(), "{counted:?}");
        assert!(network.drops_since().dropped.is_empty());
    });
}

fn evpn() -> crate::Scope {
    crate::Scope::Evpn(crate::Vni::new(10042).expect("a number of a routed network"))
}

fn scoped(address: Ipv4Addr) -> maps::Scoped {
    maps::Scoped {
        vni: 10042,
        address: address.octets(),
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_tap_of_a_net_of_a_connected_network_runs_its_own_program_and_is_kept_by_its_scope() {
    isolated("scoped-tap", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-scoped");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        let index = network.tap(&name, evpn(), address).expect("the tap");
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("at_the_connected_machine")]
        );
        assert_eq!(
            read::<u32, maps::Scoped>(&mut network, names::SCOPED_TAPS),
            vec![(index, scoped(address))]
        );
        assert!(read::<u32, maps::Tap>(&mut network, names::TAPS).is_empty());

        let again = network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap of the cluster's own");
        assert_eq!(again, index);
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("at_the_machine")]
        );
        assert!(read::<u32, maps::Scoped>(&mut network, names::SCOPED_TAPS).is_empty());
        assert_eq!(
            read::<u32, maps::Tap>(&mut network, names::TAPS),
            vec![(
                index,
                maps::Tap {
                    address: address.octets()
                }
            )]
        );

        network.tap(&name, evpn(), address).expect("the tap again");
        network.untap(&name).expect("untap");
        assert!(read::<u32, maps::Scoped>(&mut network, names::SCOPED_TAPS).is_empty());
        assert!(read::<u32, maps::Tap>(&mut network, names::TAPS).is_empty());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn nets_of_two_scopes_with_one_address_are_kept_apart_and_only_the_clusters_is_routed_on_the_host()
{
    isolated("scoped-apply", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let own = tap("vx-own");
        let connected = tap("vx-connected");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        let own_index = network
            .tap(&own, crate::Scope::Cluster, address)
            .expect("the tap");
        let connected_index = network.tap(&connected, evpn(), address).expect("the tap");
        let mut given = routes(&own);
        given.nets.truncate(1);
        let mut other = given.nets[0].clone();
        other.scope = evpn();
        other.network = NetworkId::new("network-c");
        other.place = Place::Here {
            tap: connected.clone(),
        };
        let mut remote = other.clone();
        remote.address = Ipv4Addr::new(10, 1, 2, 9);
        remote.place = Place::On { worker: OTHER };
        given.nets.extend([other, remote]);
        network.apply(&given).expect("apply");

        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(nets.len(), 1);
        assert_eq!(nets[0].0, address.octets());
        assert_eq!(
            (nets[0].1.kind, nets[0].1.place),
            (maps::place::HERE, own_index)
        );
        let scoped_nets: Vec<(maps::Scoped, maps::Net)> = read(&mut network, names::SCOPED_NETS);
        let mut scoped_nets: Vec<_> = scoped_nets
            .into_iter()
            .map(|(key, net)| (key.address, key.vni, net.kind, net.place))
            .collect();
        scoped_nets.sort_unstable();
        assert_eq!(
            scoped_nets,
            vec![
                (address.octets(), 10042, maps::place::HERE, connected_index),
                ([10, 1, 2, 9], 10042, maps::place::THERE, underlay(OTHER)),
            ]
        );
        assert_eq!(
            ordered::<Address, maps::Egress>(&mut network, names::EGRESS)
                .into_iter()
                .map(|(address, _)| address)
                .collect::<Vec<_>>(),
            vec![address.octets()]
        );
        let device = system::index(DEVICE).expect("the device");
        assert_eq!(
            network.netlink.routes(device).expect("the routes"),
            vec![address],
            "a net of a connected network has no route on the host"
        );

        network
            .moved(evpn(), address, &Place::On { worker: OTHER }, Position(9))
            .expect("moved");
        let moved = table::<maps::Scoped, maps::Net>(&mut network.ebpf, names::SCOPED_NETS)
            .expect("the map")
            .get(&scoped(address), 0)
            .expect("the net");
        assert_eq!(
            (moved.kind, moved.place, moved.at, moved.moved),
            (maps::place::THERE, underlay(OTHER), 9, 1)
        );
        let own_net = table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
            .expect("the map")
            .get(&address.octets(), 0)
            .expect("the net");
        assert_eq!(
            (own_net.kind, own_net.place),
            (maps::place::HERE, own_index)
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_net_said_to_be_on_another_worker_at_this_workers_own_address_is_on_none_and_never_moved_there()
{
    isolated("never-here", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-never");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].place = Place::On { worker: THIS };
        network.apply(&given).expect("apply");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!((nets[0].1.kind, nets[0].1.place), (0, 0));

        let index = system::index("vx-never").expect("the tap");
        given.nets[0].place = Place::Here { tap: first.clone() };
        given.nets[0].at = Position(6);
        network.apply(&given).expect("apply");
        let moved = network.moved(
            crate::Scope::Cluster,
            Ipv4Addr::new(10, 1, 2, 3),
            &Place::On { worker: THIS },
            Position(7),
        );
        assert!(matches!(moved, Err(Error::MovedHere(_))), "{moved:?}");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(
            (nets[0].1.kind, nets[0].1.place, nets[0].1.moved),
            (maps::place::HERE, index, 0)
        );
    });
}

/// `object` with the first instruction of the program `name` made one no
/// kernel knows, so that the verifier refuses that program alone.
fn spoilt(object: &[u8], name: &str) -> Vec<u8> {
    let word = |at: usize| u64::from_le_bytes(object[at..at + 8].try_into().expect("8 bytes"));
    let half = |at: usize| u16::from_le_bytes(object[at..at + 2].try_into().expect("2 bytes"));
    let quarter = |at: usize| u32::from_le_bytes(object[at..at + 4].try_into().expect("4 bytes"));
    let at = |value: u64| usize::try_from(value).expect("an offset");
    let sections = at(word(0x28));
    let size = usize::from(half(0x3a));
    let section = |index: usize| sections + index * size;
    let count = usize::from(half(0x3c));
    let symbols = (0..count)
        .map(section)
        .find(|header| quarter(header + 4) == 2)
        .expect("a symbol table");
    let strings = section(usize::try_from(quarter(symbols + 0x28)).expect("an index"));
    let (table, length) = (at(word(symbols + 0x18)), at(word(symbols + 0x20)));
    let names = at(word(strings + 0x18));
    let found = (table..table + length).step_by(24).find(|symbol| {
        let start = names + usize::try_from(quarter(*symbol)).expect("an offset");
        let end = start
            + object[start..]
                .iter()
                .position(|byte| *byte == 0)
                .expect("a name");
        &object[start..end] == name.as_bytes()
    });
    let symbol = found.expect("the program's symbol");
    let holder = section(usize::from(half(symbol + 6)));
    let first = at(word(holder + 0x18)) + at(word(symbol + 8));
    let mut spoilt = object.to_vec();
    spoilt[first] = 0xff;
    spoilt
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_kernel_that_refuses_the_program_of_connected_networks_still_carries_the_clusters_own() {
    isolated("refused", |settings| {
        let object = spoilt(crate::programs(), "at_the_connected_machine");
        let mut network = Network::open_with(settings, &object).expect("the network opens");
        let first = tap("vx-refused");
        let refused = network.tap(&tap("vx-refused-c"), evpn(), Ipv4Addr::new(10, 1, 2, 9));
        assert!(
            matches!(refused, Err(Error::NoConnectedScopes { .. })),
            "{refused:?}"
        );
        let index = network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap of the cluster's own");
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("at_the_machine")]
        );
        let mut given = routes(&first);
        given.nets.truncate(1);
        network.apply(&given).expect("apply");
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(
            (nets[0].1.kind, nets[0].1.place),
            (maps::place::HERE, index)
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_full_map_of_connected_nets_leaves_the_clusters_own_brought_and_routed() {
    isolated("scoped-full", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-full");
        let index = network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        {
            let mut full = table::<maps::Scoped, maps::Net>(&mut network.ebpf, names::SCOPED_NETS)
                .expect("the map");
            let filler = entries::net(1, entries::Located::Nowhere, Position(1), false);
            for at in 0..maps::most::NETS {
                let key = maps::Scoped {
                    vni: 1,
                    address: at.to_be_bytes(),
                };
                full.insert(&key, &filler, 0).expect("room");
            }
        }
        let mut given = routes(&first);
        given.nets.truncate(1);
        let mut connected = given.nets[0].clone();
        connected.scope = evpn();
        connected.place = Place::On { worker: OTHER };
        given.nets.push(connected);
        let failed = network.apply(&given);
        assert!(
            matches!(failed, Err(Error::Map { name, .. }) if name == names::SCOPED_NETS),
            "{failed:?}"
        );
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        assert_eq!(
            (nets[0].1.kind, nets[0].1.place),
            (maps::place::HERE, index)
        );
        let device = system::index(DEVICE).expect("the device");
        assert_eq!(
            network.netlink.routes(device).expect("the routes"),
            vec![Ipv4Addr::new(10, 1, 2, 3)]
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn when_a_net_of_a_connected_network_was_last_seen_goes_with_the_net() {
    isolated("scoped-seen", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-seen");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        let gone = Ipv4Addr::new(10, 1, 2, 4);
        network.tap(&first, evpn(), address).expect("the tap");
        {
            let mut seen =
                table::<maps::Scoped, u64>(&mut network.ebpf, names::SCOPED_SEEN).expect("the map");
            seen.insert(&scoped(address), &1, 0).expect("seen");
            seen.insert(&scoped(gone), &1, 0).expect("seen");
        }
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].scope = evpn();
        network.apply(&given).expect("apply");
        let kept: Vec<(maps::Scoped, u64)> = read(&mut network, names::SCOPED_SEEN);
        assert_eq!(kept, vec![(scoped(address), 1)]);
        network.untap(&first).expect("untap");
        assert!(read::<maps::Scoped, u64>(&mut network, names::SCOPED_SEEN).is_empty());
    });
}

fn endpoint() -> crate::Endpoint {
    crate::Endpoint {
        address: Ipv4Addr::new(192, 0, 2, 50),
        router: [2, 0, 0, 0, 0, 0xaa],
        links: vec!["vx-link0".parse().expect("a card's name")],
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_host_that_is_an_endpoint_has_a_tunnel_to_the_fabric_and_one_that_is_not_has_none() {
    isolated("fabric", |settings| {
        let mut with = settings.clone();
        with.endpoint = Some(endpoint());
        let mut network = Network::open(with).expect("the network opens");
        let index = system::index(crate::FABRIC_TUNNEL).expect("the tunnel to the fabric");
        let link = network.netlink.link(index).expect("its link");
        let vxlan: Vec<InfoVxlan> = link
            .attributes
            .iter()
            .filter_map(|attribute| match attribute {
                LinkAttribute::LinkInfo(infos) => Some(infos),
                _ => None,
            })
            .flatten()
            .filter_map(|info| match info {
                LinkInfo::Data(InfoData::Vxlan(vxlan)) => Some(vxlan.clone()),
                _ => None,
            })
            .flatten()
            .collect();
        for wanted in [
            InfoVxlan::CollectMetadata(true),
            InfoVxlan::Port(maps::VXLAN_PORT),
            InfoVxlan::Learning(false),
        ] {
            assert!(vxlan.contains(&wanted), "{wanted:?} in {vxlan:?}");
        }
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("from_the_fabric")]
        );
        let fabric: maps::Fabric = Array::<_, maps::Fabric>::try_from(
            network.ebpf.map_mut(names::FABRIC).expect("the map"),
        )
        .expect("an array")
        .get(&0, 0)
        .expect("the fabric");
        assert_eq!(
            fabric,
            maps::Fabric {
                device: index,
                endpoint: [192, 0, 2, 50],
                router: [2, 0, 0, 0, 0, 0xaa],
                _pad: [0; 2],
            }
        );
        drop(network);

        let mut network = Network::open(settings).expect("the network opens again");
        assert_eq!(system::index(crate::FABRIC_TUNNEL), None);
        let fabric: maps::Fabric = Array::<_, maps::Fabric>::try_from(
            network.ebpf.map_mut(names::FABRIC).expect("the map"),
        )
        .expect("an array")
        .get(&0, 0)
        .expect("the fabric");
        assert_eq!(fabric.device, 0);
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn apply_brings_the_connected_networks_and_the_rules_of_their_nets() {
    isolated("connected", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-conn");
        let address = Ipv4Addr::new(10, 9, 0, 3);
        network.tap(&first, evpn(), address).expect("the tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].scope = evpn();
        given.nets[0].address = address;
        given.nets[0].egress = Egress::Nothing;
        given.connected = vec![crate::ConnectedRoute {
            vni: crate::Vni::new(10042).expect("a number"),
            network: NetworkId::new("network-a"),
            range: Block::new(Ipv4Addr::new(10, 9, 0, 0), 24).expect("a block"),
        }];
        network.apply(&given).expect("apply");
        assert_eq!(
            read::<u32, u8>(&mut network, names::SCOPES),
            vec![(10042, 1)]
        );
        let egress: Vec<(maps::Scoped, maps::Egress)> = read(&mut network, names::SCOPED_EGRESS);
        assert_eq!(egress.len(), 1);
        assert_eq!(
            (egress[0].0, egress[0].1.verdict),
            (scoped(address), maps::verdict::NOTHING)
        );
        let ranges = |network: &mut Network| -> Vec<(u32, maps::Range, u64)> {
            let ranges: LpmTrie<_, maps::Range, u64> =
                LpmTrie::try_from(network.ebpf.map_mut(names::RANGES).expect("the map"))
                    .expect("a trie");
            ranges
                .iter()
                .map(|entry| entry.map(|(key, network)| (key.prefix_len(), key.data(), network)))
                .collect::<Result<_, _>>()
                .expect("the ranges")
        };
        assert_eq!(
            ranges(&mut network),
            vec![(
                56,
                maps::Range {
                    vni: 10042,
                    address: [10, 9, 0, 0],
                },
                entries::number(&NetworkId::new("network-a")),
            )]
        );

        given.connected.clear();
        given.nets.clear();
        network.apply(&given).expect("apply without them");
        assert!(read::<u32, u8>(&mut network, names::SCOPES).is_empty());
        assert!(read::<maps::Scoped, maps::Egress>(&mut network, names::SCOPED_EGRESS).is_empty());
        assert!(ranges(&mut network).is_empty());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_restarted_worker_keeps_its_tunnel_to_the_fabric_and_gives_it_the_program_anew() {
    isolated("fabric-again", |mut settings| {
        settings.endpoint = Some(endpoint());
        let network = Network::open(settings.clone()).expect("the network opens");
        let index = system::index(crate::FABRIC_TUNNEL).expect("the tunnel to the fabric");
        let before = programs(&[(index, TcAttachType::Ingress)]);
        drop(network);
        let _network = Network::open(settings).expect("the network opens again");
        assert_eq!(system::index(crate::FABRIC_TUNNEL), Some(index));
        let after = programs(&[(index, TcAttachType::Ingress)]);
        assert_eq!(after.len(), 1);
        assert_ne!(
            after, before,
            "the program loaded anew runs on the kept link"
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("from_the_fabric")]
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_pinned_map_of_learned_routes_of_another_shape_is_never_made_anew_and_the_open_says_why() {
    const MAP_CREATE: libc::c_long = 0;
    const OBJ_PIN: libc::c_long = 6;
    const LPM_TRIE: u32 = 11;
    const NO_PREALLOC: u32 = 1;
    isolated("learned-shape", |settings| {
        let pins = settings.pins.clone();
        std::fs::create_dir_all(&pins).expect("the pin directory");
        let path = pins.join(virtax_fabric_maps::LEARNED);
        let mut create = [0u32; 32];
        create[..5].copy_from_slice(&[LPM_TRIE, 12, 96, 16, NO_PREALLOC]);
        // SAFETY: create is a BPF_MAP_CREATE request of the size given, all zero but its type, sizes and flags.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_bpf,
                MAP_CREATE,
                create.as_mut_ptr(),
                size_of_val(&create),
            )
        };
        assert!(fd >= 0, "a map: {}", io::Error::last_os_error());
        let name = CString::new(path.as_os_str().as_encoded_bytes()).expect("no NUL");
        let mut pin = [0u64; 4];
        pin[0] = name.as_ptr() as u64;
        pin[1] = u64::try_from(fd).expect("a descriptor");
        // SAFETY: pin is a BPF_OBJ_PIN request naming a live path and the map's descriptor.
        let pinned =
            unsafe { libc::syscall(libc::SYS_bpf, OBJ_PIN, pin.as_mut_ptr(), size_of_val(&pin)) };
        assert_eq!(pinned, 0, "pinning: {}", io::Error::last_os_error());
        // SAFETY: fd is the map's descriptor, owned here; the pin keeps the map.
        unsafe { libc::close(i32::try_from(fd).expect("a descriptor")) };

        let Err(refused) = Network::open(settings) else {
            panic!("the speaker's map is not unpinned");
        };
        assert!(
            matches!(&refused, Error::SpeakersMap { map, .. } if map == virtax_fabric_maps::LEARNED),
            "the open names the map: {refused}"
        );
        let info = aya::maps::MapData::from_pin(&path)
            .expect("the map is pinned still")
            .info()
            .expect("its shape");
        assert_eq!(
            (info.key_size(), info.value_size()),
            (12, 96),
            "the map the speaker holds is left as it is"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tunnel_to_the_fabric_over_a_taken_port_leaves_the_clusters_own_carried() {
    isolated("fabric-taken", |mut settings| {
        let status = std::process::Command::new("ip")
            .args([
                "link",
                "add",
                "other-vxlan",
                "type",
                "vxlan",
                "external",
                "dstport",
                "4789",
            ])
            .status()
            .expect("ip runs");
        assert!(status.success(), "another external VXLAN device on 4789");
        settings.endpoint = Some(endpoint());
        let mut network = Network::open(settings).expect("the network opens all the same");
        assert_eq!(system::index(crate::FABRIC_TUNNEL), None);
        let fabric: maps::Fabric = Array::<_, maps::Fabric>::try_from(
            network.ebpf.map_mut(names::FABRIC).expect("the map"),
        )
        .expect("an array")
        .get(&0, 0)
        .expect("the fabric");
        assert_eq!(fabric.device, 0);
        let first = tap("vx-taken");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap of the cluster's own");
        network.apply(&routes(&first)).expect("apply");
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_device_of_the_tunnels_name_and_another_kind_is_made_anew_as_the_tunnel() {
    isolated("fabric-other-kind", |mut settings| {
        let status = std::process::Command::new("ip")
            .args([
                "link",
                "add",
                crate::FABRIC_TUNNEL,
                "type",
                "veth",
                "peer",
                "name",
                "vx-fab-peer",
            ])
            .status()
            .expect("ip runs");
        assert!(status.success(), "a pair of cards of the tunnel's name");
        settings.endpoint = Some(endpoint());
        let mut network = Network::open(settings).expect("the network opens");
        let index = system::index(crate::FABRIC_TUNNEL).expect("the tunnel to the fabric");
        assert!(
            network
                .netlink
                .is_made_as(
                    index,
                    crate::netlink::Kind::Fabric {
                        port: maps::VXLAN_PORT
                    }
                )
                .expect("its link")
        );
        assert_eq!(
            attached(index, TcAttachType::Ingress),
            vec![kernel_name("from_the_fabric")]
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_tunnel_to_the_fabric_that_learns_where_hosts_are_is_made_anew_without() {
    isolated("fabric-learning", |mut settings| {
        let status = std::process::Command::new("ip")
            .args([
                "link",
                "add",
                crate::FABRIC_TUNNEL,
                "type",
                "vxlan",
                "external",
                "dstport",
                &maps::VXLAN_PORT.to_string(),
                "learning",
            ])
            .status()
            .expect("ip runs");
        assert!(status.success(), "a tunnel of the right kind that learns");
        settings.endpoint = Some(endpoint());
        let mut network = Network::open(settings).expect("the network opens");
        let index = system::index(crate::FABRIC_TUNNEL).expect("the tunnel to the fabric");
        let link = network.netlink.link(index).expect("its link");
        let learns = link
            .attributes
            .iter()
            .filter_map(|attribute| match attribute {
                LinkAttribute::LinkInfo(infos) => Some(infos),
                _ => None,
            })
            .flatten()
            .filter_map(|info| match info {
                LinkInfo::Data(InfoData::Vxlan(vxlan)) => Some(vxlan),
                _ => None,
            })
            .flatten()
            .any(|vxlan| *vxlan == netlink_packet_route::link::InfoVxlan::Learning(true));
        assert!(!learns, "made anew, learning nothing");
    });
}

/// Pins at `path` a map of `kind` with the sizes, count and flags given, as
/// a program other than the worker's makes one.
fn pin_a_map_of(path: &Path, kind: u32, sizes: (u32, u32), entries: u32, flags: u32) {
    const MAP_CREATE: libc::c_long = 0;
    const OBJ_PIN: libc::c_long = 6;
    let mut create = [0u32; 32];
    create[..5].copy_from_slice(&[kind, sizes.0, sizes.1, entries, flags]);
    // SAFETY: create is a BPF_MAP_CREATE request of the size given, all zero but its type, sizes, count and flags.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_bpf,
            MAP_CREATE,
            create.as_mut_ptr(),
            size_of_val(&create),
        )
    };
    assert!(fd >= 0, "a map: {}", io::Error::last_os_error());
    let name = CString::new(path.as_os_str().as_encoded_bytes()).expect("no NUL");
    let mut pin = [0u64; 4];
    pin[0] = name.as_ptr() as u64;
    pin[1] = u64::try_from(fd).expect("a descriptor");
    // SAFETY: pin is a BPF_OBJ_PIN request naming a live path and the map's descriptor.
    let pinned =
        unsafe { libc::syscall(libc::SYS_bpf, OBJ_PIN, pin.as_mut_ptr(), size_of_val(&pin)) };
    assert_eq!(pinned, 0, "pinning: {}", io::Error::last_os_error());
    // SAFETY: fd is the map's descriptor, owned here; the pin keeps the map.
    unsafe { libc::close(i32::try_from(fd).expect("a descriptor")) };
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_fabrics_maps_the_speaker_makes_are_kept_and_those_the_worker_makes_are_the_crates() {
    use virtax_fabric_maps::{ENDPOINTS_SHAPE, LEARNED_SHAPE, Shape};
    let pin_as = |path: &Path, shape: Shape| {
        pin_a_map_of(
            path,
            shape.kind,
            (shape.key, shape.value),
            shape.entries,
            shape.flags,
        );
    };
    isolated("fabric-maps", |settings| {
        let pins = settings.pins.clone();
        std::fs::create_dir_all(&pins).expect("the pin directory");
        let learned = pins.join(virtax_fabric_maps::LEARNED);
        let endpoints = pins.join(virtax_fabric_maps::ENDPOINTS);
        pin_as(&learned, LEARNED_SHAPE);
        pin_as(&endpoints, ENDPOINTS_SHAPE);
        let key = aya::maps::lpm_trie::Key::new(
            32 + 16,
            virtax_fabric_maps::Reached {
                vni: 10042,
                address: [172, 16, 0, 0],
            },
        );
        LpmTrie::<_, virtax_fabric_maps::Reached, virtax_fabric_maps::Ways>::try_from(
            aya::maps::Map::LpmTrie(aya::maps::MapData::from_pin(&learned).expect("pinned")),
        )
        .expect("a trie")
        .insert(&key, &virtax_fabric_maps::Ways::default(), 0)
        .expect("a route the speaker learned");
        aya::maps::HashMap::<_, [u8; 4], u8>::try_from(aya::maps::Map::HashMap(
            aya::maps::MapData::from_pin(&endpoints).expect("pinned"),
        ))
        .expect("a hash")
        .insert(&[192, 0, 2, 61], &1, 0)
        .expect("a far endpoint the speaker knows");

        let mut network = Network::open(settings.clone()).expect("the network opens over them");
        let kept = LpmTrie::<_, virtax_fabric_maps::Reached, virtax_fabric_maps::Ways>::try_from(
            network
                .ebpf
                .map_mut(virtax_fabric_maps::LEARNED)
                .expect("the map"),
        )
        .expect("a trie")
        .get(&key, 0)
        .is_ok();
        assert!(kept, "the loader keeps the learned routes the speaker made");
        let kept = aya::maps::HashMap::<_, [u8; 4], u8>::try_from(
            network
                .ebpf
                .map_mut(virtax_fabric_maps::ENDPOINTS)
                .expect("the map"),
        )
        .expect("a hash")
        .get(&[192, 0, 2, 61], 0)
        .is_ok();
        assert!(kept, "the loader keeps the far endpoints the speaker made");
        drop(network);

        for path in [&learned, &endpoints] {
            std::fs::remove_file(path).expect("the speaker's map unpinned");
        }
        let _network = Network::open(settings).expect("the network makes them");
        for (path, shape) in [(&learned, LEARNED_SHAPE), (&endpoints, ENDPOINTS_SHAPE)] {
            let info = aya::maps::MapData::from_pin(path)
                .expect("pinned by the loader")
                .info()
                .expect("its shape");
            assert_eq!(
                shape.judge_map(&info),
                Ok(()),
                "the loader makes {} as the speaker judges it",
                shape.name
            );
        }
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_outside_cards_translation_is_written_only_when_the_nets_it_names_change_and_never_for_a_move()
 {
    isolated("outside-once", |mut settings| {
        settings.outside = Some(Outside {
            card: "vx-out".parse::<CardName>().expect("a card's name"),
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        });
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-out-1");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("a tap");
        let mut given = routes(&first);
        let before = network.translations;
        network.apply(&given).expect("apply");
        assert_eq!(
            network.translations,
            before + 1,
            "written for the nets the routes name"
        );
        network.apply(&given).expect("the same apply");
        assert_eq!(
            network.translations,
            before + 1,
            "an apply that changes no net writes nothing"
        );
        given.nets[0].place = Place::On { worker: OTHER };
        given.nets[0].at = Position(6);
        network.apply(&given).expect("the machine here moves away");
        given.nets[0].place = Place::Here { tap: first.clone() };
        given.nets[0].at = Position(7);
        network
            .apply(&given)
            .expect("and moves back, switched here");
        assert_eq!(
            network.translations,
            before + 1,
            "a move's applies change no net's address: nft is not run"
        );
        let mut another = given.nets[1].clone();
        another.address = Ipv4Addr::new(10, 1, 2, 9);
        given.nets.push(another);
        network.apply(&given).expect("a net more");
        assert_eq!(network.translations, before + 2, "a net more is written");
    });
}

/// On a single node the outside card's address is the range: what machines
/// open leaves with its TCP and UDP source ports in the span outside the
/// range's ports, so that no answer to a machine arrives on a port the range
/// gives out; anything else is still translated.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_single_nodes_masquerade_keeps_its_source_ports_off_the_range() {
    isolated("outside-span", |mut settings| {
        let card = "vx-span".parse::<CardName>().expect("a card's name");
        settings.outside = Some(Outside {
            card: card.clone(),
            source_ports: crate::widest_outside(&[30_000..=32_767, 80..=80]),
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        });
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-span-1");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("a tap");
        network.apply(&routes(&first)).expect("apply");
        let listed = std::process::Command::new("nft")
            .args(["list", "table", "ip", "virtax-net"])
            .output()
            .expect("nft runs");
        let text = String::from_utf8_lossy(&listed.stdout);
        assert!(
            text.contains("masquerade to :32768-65535"),
            "TCP and UDP take their source ports above the range: {text}"
        );
        let lines: Vec<&str> = text.lines().map(str::trim).collect();
        let within = lines
            .iter()
            .position(|line| line.ends_with("masquerade to :32768-65535"));
        let plain = lines
            .iter()
            .position(|line| line.ends_with("@nets masquerade"));
        assert!(
            matches!((within, plain), (Some(within), Some(plain)) if within < plain),
            "the rest is translated plainly, after TCP and UDP took the span: {text}"
        );
        let (_, nets, _) = network.outside_written().expect("written");
        assert!(
            crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "the look over the table still finds it whole"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_outside_table_wiped_behind_the_network_is_found_and_written_again_with_its_nets() {
    isolated("outside-wiped", |mut settings| {
        let card = "vx-wiped".parse::<CardName>().expect("a card's name");
        settings.outside = Some(Outside {
            card: card.clone(),
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        });
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-wiped-1");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("a tap");
        network.apply(&routes(&first)).expect("apply");
        let (written_card, nets, unanswered) = network.outside_written().expect("written");
        assert!(unanswered, "this kernel takes the table");
        assert_eq!(written_card, card);
        assert_eq!(
            nets,
            [Ipv4Addr::new(10, 1, 2, 3), Ipv4Addr::new(10, 1, 2, 4)]
                .into_iter()
                .collect::<BTreeSet<_>>()
        );
        assert!(crate::outside_holds(&card, &nets, true).expect("nft runs"));
        let wiped = std::process::Command::new("nft")
            .args(["flush", "ruleset"])
            .status()
            .expect("nft runs");
        assert!(
            wiped.success(),
            "something else on the host wipes every rule"
        );
        assert!(
            !crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "the look finds the table gone"
        );
        network.outside_again().expect("written again");
        assert!(
            crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "back, with its rule and its nets"
        );
        let unanswered = std::process::Command::new("nft")
            .args(["delete", "table", "ip", "virtax-unanswered"])
            .status()
            .expect("nft runs");
        assert!(
            unanswered.success(),
            "the table that answers nothing taken away alone"
        );
        assert!(
            !crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "the look finds it gone"
        );
        network.outside_again().expect("written again");
        assert!(
            crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "back"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_outside_net_deleted_from_the_set_behind_the_network_is_found_and_written_again() {
    isolated("outside-element", |mut settings| {
        let card = "vx-element".parse::<CardName>().expect("a card's name");
        settings.outside = Some(Outside {
            card: card.clone(),
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        });
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-element-1");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("a tap");
        network.apply(&routes(&first)).expect("apply");
        let (_, nets, _) = network.outside_written().expect("written");
        assert!(crate::outside_holds(&card, &nets, true).expect("nft runs"));
        let deleted = std::process::Command::new("nft")
            .args([
                "delete",
                "element",
                "ip",
                "virtax-net",
                "nets",
                "{ 10.1.2.4 }",
            ])
            .status()
            .expect("nft runs");
        assert!(
            deleted.success(),
            "one net taken from the set, the table left"
        );
        assert!(
            !crate::outside_holds(&card, &nets, true).expect("nft runs"),
            "the look finds the set short of a net"
        );
        network.outside_again().expect("written again");
        assert!(crate::outside_holds(&card, &nets, true).expect("nft runs"));
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_moved_entry_has_every_pass_apply_until_the_state_caught_up_and_then_none() {
    isolated("moved-again", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        // A worker whose view follows, as the worker lets it sweep then.
        network.may_sweep();
        let first = tap("vx-again");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let given = routes(&first);
        network.apply(&given).expect("apply");
        assert!(!network.wants_again(), "nothing waits");
        network
            .moved(
                crate::Scope::Cluster,
                Ipv4Addr::new(10, 1, 2, 3),
                &Place::On { worker: OTHER },
                Position(6),
            )
            .expect("moved");
        let again = network.again();
        assert!(
            again.load(std::sync::atomic::Ordering::SeqCst),
            "a move's entry waits: the next pass applies, though the routes are the same"
        );
        let mut later = given.clone();
        later.nets[0].at = Position(7);
        network
            .apply(&later)
            .expect("a state that has not caught up");
        assert!(network.wants_again(), "it still waits");
        later.nets[0].place = Place::On { worker: OTHER };
        later.nets[0].at = Position(8);
        network.apply(&later).expect("the state that caught up");
        assert!(
            !again.load(std::sync::atomic::Ordering::SeqCst),
            "nothing waits any more: the passes after apply only what changes"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_clusters_nets_moved_mark_clears_once_the_state_caught_up_though_nothing_else_changed() {
    isolated("own-mark", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        // A worker whose view follows, as the worker lets it sweep then.
        network.may_sweep();
        let first = tap("vx-mark");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&first, crate::Scope::Cluster, address)
            .expect("the tap");
        let mut given = routes(&first);
        let at = |given: &mut Routes, at: u64| {
            for net in &mut given.nets {
                net.at = Position(at);
            }
        };
        at(&mut given, 5);
        network.apply(&given).expect("apply at 5");
        network
            .moved(
                crate::Scope::Cluster,
                address,
                &Place::Here { tap: first.clone() },
                Position(50),
            )
            .expect("moved where the state already has it");
        at(&mut given, 10);
        network
            .apply(&given)
            .expect("a pass whose routes were read before the move");
        for later in [60, 61, 62] {
            at(&mut given, later);
            network.apply(&given).expect("a later pass");
        }
        let nets: Vec<(Address, maps::Net)> = ordered(&mut network, names::NETS);
        let entry = nets
            .iter()
            .find(|(key, _)| *key == address.octets())
            .map(|(_, net)| (net.at, net.moved))
            .expect("the net's entry");
        assert_eq!(entry, (62, 0));
        assert!(!network.wants_again());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_map_emptied_behind_the_network_is_found_and_written_again_by_the_next_apply() {
    isolated("drift-map", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-drift");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let given = routes(&first);
        network.apply(&given).expect("apply");
        assert_eq!(network.drifted().expect("compared"), None);
        let keys: Vec<Address> = table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
            .expect("the nets")
            .keys()
            .collect::<Result<_, _>>()
            .expect("keys");
        for key in &keys {
            table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
                .expect("the nets")
                .remove(key)
                .expect("removed behind the worker");
        }
        let why = network.drifted().expect("compared").expect("found");
        assert!(why.contains(names::NETS), "{why}");
        network.redo();
        assert!(
            network.wants_again(),
            "the next pass applies whatever the routes"
        );
        network.apply(&given).expect("the next apply");
        assert_eq!(network.drifted().expect("compared"), None, "written again");
        assert_eq!(
            ordered::<Address, maps::Net>(&mut network, names::NETS).len(),
            keys.len()
        );
    });
}

/// A connection the programs keep of `machine`, from a caller's `port`.
fn connection(machine: [u8; 4], port: u8) -> maps::FlowKey {
    maps::FlowKey {
        machine,
        caller: [192, 0, 2, 7],
        machine_port: [0, 80],
        caller_port: [0, port],
        protocol: 6,
        _pad: [0; 3],
    }
}

fn flow_of(network: &mut Network, machine: [u8; 4], port: u8) {
    table::<maps::FlowKey, maps::Through>(&mut network.ebpf, names::FLOWS)
        .expect("the flows")
        .insert(
            &connection(machine, port),
            &maps::Through {
                ingress: [192, 168, 0, 20],
            },
            0,
        )
        .expect("a flow");
}

fn flows(network: &mut Network) -> Vec<maps::FlowKey> {
    table::<maps::FlowKey, maps::Through>(&mut network.ebpf, names::FLOWS)
        .expect("the flows")
        .keys()
        .collect::<Result<_, _>>()
        .expect("keys")
}

/// The job's walk: what it takes from the marks, walked with no lock and
/// forgotten connection by connection.
fn walk_late(network: &mut Network, pins: &Path) {
    let addresses = {
        let marks = network.to_forget();
        let mut marks = marks.lock().expect("the marks");
        let taken = std::mem::take(&mut marks.pending);
        marks.walking.extend(taken.iter().copied());
        taken
    };
    for (map, key) in crate::connections_of(pins, &addresses).expect("walked with no lock") {
        network
            .forget_connection(map, key)
            .expect("forgotten or kept");
    }
    let marks = network.to_forget();
    let mut marks = marks.lock().expect("the marks");
    for address in &addresses {
        marks.walking.remove(address);
    }
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_left_and_given_to_a_new_machine_loses_its_old_connections_and_keeps_the_new_ones() {
    isolated("forget-late", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-forget");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets[0].owner = String::from("mch_old");
        given.nets[1].owner = String::from("mch_away");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 3], 1);
        flow_of(&mut network, [10, 1, 2, 4], 2);
        for (machine, port) in [([10, 1, 2, 3], 1), ([10, 1, 2, 4], 2)] {
            table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings")
                .insert(&connection(machine, port), &1, 0)
                .expect("an own opening");
        }

        let reowned = given.nets[0].clone();
        given.nets.clear();
        network
            .apply(&given)
            .expect("both addresses leave their machines");
        let mut again = reowned.clone();
        again.owner = String::from("mch_new");
        given.nets.push(again);
        network
            .apply(&given)
            .expect("a new machine takes one before the walk");
        assert!(
            !flows(&mut network).contains(&connection([10, 1, 2, 3], 1)),
            "the old machine's flow is forgotten as the new one takes the address"
        );
        flow_of(&mut network, [10, 1, 2, 3], 3);
        assert_eq!(
            network.to_forget().lock().expect("the marks").pending,
            [Ipv4Addr::new(10, 1, 2, 4)]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            "only the address that stayed gone is left to the walk"
        );

        walk_late(&mut network, &pins);
        let own: Vec<maps::FlowKey> =
            table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                .expect("the own openings")
                .keys()
                .collect::<Result<_, _>>()
                .expect("keys");
        assert_eq!(
            own,
            [connection([10, 1, 2, 4], 2)],
            "the old machine's own openings go with the address; one that only left keeps its own, as through a hibernation"
        );
        let after = flows(&mut network);
        assert!(
            after.contains(&connection([10, 1, 2, 3], 3)),
            "the new owner's flow survives"
        );
        assert!(
            !after.contains(&connection([10, 1, 2, 3], 1)),
            "the old owner's does not"
        );
        assert!(
            !after.iter().any(|flow| flow.machine == [10, 1, 2, 4]),
            "the address that stayed gone is forgotten"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_given_to_a_new_machine_while_it_is_walked_loses_its_old_connections_at_once() {
    isolated("forget-walking", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-walked");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].owner = String::from("mch_old");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 3], 1);
        let net = given.nets[0].clone();
        given.nets.clear();
        network.apply(&given).expect("the address leaves");
        {
            let marks = network.to_forget();
            let mut marks = marks.lock().expect("the marks");
            let taken = std::mem::take(&mut marks.pending);
            marks.walking.extend(taken);
        }
        let mut again = net;
        again.owner = String::from("mch_new");
        given.nets.push(again);
        network
            .apply(&given)
            .expect("a new machine takes it while it is walked");
        assert!(
            !flows(&mut network).contains(&connection([10, 1, 2, 3], 1)),
            "forgotten under the lock, not left to the walk that keeps an owned address's"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_worker_stopped_with_marks_pending_forgets_their_connections_at_its_next_start() {
    isolated("forget-stopped", |settings| {
        let mut network = Network::open(settings.clone()).expect("the network opens");
        let first = tap("vx-stopped");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets[0].owner = String::from("mch_here");
        given.nets[1].owner = String::from("mch_away");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 3], 1);
        flow_of(&mut network, [10, 1, 2, 4], 2);
        given.nets.truncate(1);
        network.apply(&given).expect("one address leaves");
        assert!(
            !network
                .to_forget()
                .lock()
                .expect("the marks")
                .pending
                .is_empty()
        );
        drop(network);

        let mut network = Network::open(settings).expect("the network opens again");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap again");
        network
            .apply(&given)
            .expect("an apply before the view has this program's own report");
        assert!(
            flows(&mut network)
                .iter()
                .any(|flow| flow.machine == [10, 1, 2, 4]),
            "nothing is swept before the view can name every machine that ran here"
        );
        network.may_sweep();
        network
            .apply(&given)
            .expect("its first apply once the view follows");
        let after = flows(&mut network);
        assert!(
            !after.iter().any(|flow| flow.machine == [10, 1, 2, 4]),
            "the mark lost with the program is forgotten at its next start"
        );
        assert!(
            after.contains(&connection([10, 1, 2, 3], 1)),
            "and a machine the first apply names keeps its connections"
        );
    });
}

/// A worker started again whose first apply comes before its view follows:
/// the passes after it apply though their routes are the same, so the sweep
/// runs as the view follows; an address freed before the stop and given to
/// another machine later has its old connections forgotten, never the new
/// owner's. The pass is the worker's: it applies when the routes changed or
/// the network wants it again, and lets the sweep run once the view follows.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_restarted_worker_sweeps_as_its_view_follows_though_no_route_changes() {
    fn pass(network: &mut Network, routes: &Routes, changed: bool, follows: bool) -> bool {
        if !changed && !network.wants_again() {
            return false;
        }
        if follows {
            network.may_sweep();
        }
        network.apply(routes).expect("apply");
        true
    }
    isolated("forget-follows", |settings| {
        let mut network = Network::open(settings.clone()).expect("the network opens");
        let first = tap("vx-follows");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets[0].owner = String::from("mch_here");
        given.nets[1].owner = String::from("mch_old");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 4], 2);
        let freed = given.nets[1].clone();
        given.nets.truncate(1);
        network
            .apply(&given)
            .expect("an address is freed before the stop");
        drop(network);

        let mut network = Network::open(settings).expect("the network opens again");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap again");
        assert!(
            pass(&mut network, &given, true, false),
            "the first pass applies"
        );
        pass(&mut network, &given, false, true);
        let mut reused = freed;
        reused.owner = String::from("mch_new");
        given.nets.push(reused);
        assert!(pass(&mut network, &given, true, true));
        flow_of(&mut network, [10, 1, 2, 4], 3);
        given.nets[1].at = Position(9);
        pass(&mut network, &given, false, true);
        let after = flows(&mut network);
        assert!(
            !after.contains(&connection([10, 1, 2, 4], 2)),
            "the old owner's connection is forgotten"
        );
        assert!(
            after.contains(&connection([10, 1, 2, 4], 3)),
            "the new owner's is kept"
        );
        assert!(
            !pass(&mut network, &given, false, true),
            "once swept, a pass with the same routes applies nothing"
        );
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_new_owners_connection_survives_every_apply_while_the_old_owners_are_walked() {
    isolated("forget-reowned-walking", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-reowned");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("the tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].owner = String::from("mch_old");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 3], 1);
        let net = given.nets[0].clone();
        given.nets.clear();
        network.apply(&given).expect("the address leaves");
        let taken = {
            let marks = network.to_forget();
            let mut marks = marks.lock().expect("the marks");
            let taken = std::mem::take(&mut marks.pending);
            marks.walking.extend(taken.iter().copied());
            taken
        };
        let mut again = net;
        again.owner = String::from("mch_new");
        given.nets.push(again);
        network
            .apply(&given)
            .expect("a new machine takes it while it is walked");
        assert!(!flows(&mut network).contains(&connection([10, 1, 2, 3], 1)));
        flow_of(&mut network, [10, 1, 2, 3], 2);
        given.nets[0].at = Position(9);
        network
            .apply(&given)
            .expect("one more agreed change before the walk ends");
        assert!(
            flows(&mut network).contains(&connection([10, 1, 2, 3], 2)),
            "the new owner's connection is not forgotten by a later apply"
        );
        for (map, key) in crate::connections_of(&pins, &taken).expect("walked") {
            network
                .forget_connection(map, key)
                .expect("forgotten or kept");
        }
        assert!(
            flows(&mut network).contains(&connection([10, 1, 2, 3], 2)),
            "nor by the walk that ends late"
        );
    });
}

/// What only something else on the host changes, behind the network, with
/// the routes as they were: a route to a net on the network's device
/// deleted, and a net's entry given another value with the count of the map
/// unchanged. The look's full apply (redo, then the same routes) puts both
/// back.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_looks_full_apply_puts_back_a_route_and_a_nets_value_changed_behind_the_network() {
    isolated("look-applies", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let name = tap("vx-look");
        let address = Ipv4Addr::new(10, 1, 2, 3);
        network
            .tap(&name, crate::Scope::Cluster, address)
            .expect("the tap");
        let given = routes(&name);
        network.apply(&given).expect("apply");
        let routed = || {
            let shown = std::process::Command::new("ip")
                .args(["route", "show", "dev", DEVICE])
                .output()
                .expect("ip runs");
            String::from_utf8_lossy(&shown.stdout).contains(&address.to_string())
        };
        let entry = |network: &mut Network| {
            table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
                .expect("the nets")
                .get(&address.octets(), 0)
                .expect("the net's entry")
        };
        assert!(routed(), "the apply routes the net on {DEVICE}");
        let written = entry(&mut network);
        let count = |network: &mut Network| {
            table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
                .expect("the nets")
                .keys()
                .count()
        };
        let entries = count(&mut network);

        sh(&format!("ip route del {address} dev {DEVICE}"));
        table::<Address, maps::Net>(&mut network.ebpf, names::NETS)
            .expect("the nets")
            .insert(
                &address.octets(),
                &maps::Net {
                    network: written.network ^ 1,
                    place: written.place + 1,
                    ..written
                },
                0,
            )
            .expect("another value");
        assert!(!routed(), "the route is gone");
        assert_eq!(count(&mut network), entries, "the count is unchanged");
        assert_eq!(
            network.drifted().expect("the look"),
            None,
            "the look's count finds nothing"
        );

        network.redo();
        network.apply(&given).expect("the look's full apply");
        assert!(routed(), "the route is back");
        assert_eq!(entry(&mut network), written, "the net's value is back");
    });
}

/// How long the look's full apply holds the network's lock on a worker with
/// a few hundred nets: 300 here on taps of their own and 300 on another
/// worker. Said, and kept well under a second.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_looks_full_apply_of_six_hundred_nets_holds_the_lock_briefly() {
    isolated("look-measured", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let mut given = routes(&tap("vx-m0"));
        given.nets.clear();
        for index in 0..300_u16 {
            let name = tap(&format!("vx-m{index}"));
            let address = Ipv4Addr::from(u32::from(Ipv4Addr::new(10, 1, 0, 2)) + u32::from(index));
            network
                .tap(&name, crate::Scope::Cluster, address)
                .expect("a tap");
            given.nets.push(NetRoute {
                scope: crate::Scope::Cluster,
                owner: format!("m{index}"),
                name: String::from("eth0"),
                address,
                network: NetworkId::new("network-a"),
                place: Place::Here { tap: name },
                egress: Egress::Everything,
                at: Position(5),
            });
            given.nets.push(NetRoute {
                scope: crate::Scope::Cluster,
                owner: format!("o{index}"),
                name: String::from("eth0"),
                address: Ipv4Addr::from(u32::from(Ipv4Addr::new(10, 2, 0, 2)) + u32::from(index)),
                network: NetworkId::new("network-a"),
                place: Place::On { worker: OTHER },
                egress: Egress::Everything,
                at: Position(5),
            });
        }
        network.apply(&given).expect("the first apply");
        let mut took: Vec<Duration> = (0..20)
            .map(|_| {
                let started = std::time::Instant::now();
                network.redo();
                network.apply(&given).expect("a full apply");
                started.elapsed()
            })
            .collect();
        took.sort_unstable();
        eprintln!(
            "the look's full apply of {} nets: median {:?}, slowest {:?}",
            given.nets.len(),
            took[took.len() / 2],
            took[took.len() - 1]
        );
        assert!(took[took.len() - 1] < Duration::from_secs(1), "{took:?}");
    });
}

/// A place of its own, for one network a test opens, to keep the table the
/// host loads as it boots.
fn kept_for_boot() -> std::path::PathBuf {
    static OPENED: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let opened = OPENED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "virtax-unanswered-{}-{opened}.nft",
        std::process::id()
    ))
}

/// A network namespace of a name of its own, which other threads may enter;
/// deleted when dropped, at a test's end and at its panic alike. Each is
/// named for this test binary and numbered, so that tests running at once
/// never share one.
struct Named(String);

impl Named {
    fn new(name: &str) -> Self {
        static MADE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let made = MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let named = Self(format!("{name}-{}-{made}", std::process::id()));
        let _ = std::process::Command::new("ip")
            .args(["netns", "del", &named.0])
            .stderr(std::process::Stdio::null())
            .status();
        sh(&format!(
            "ip netns add {0}\nip -n {0} link set lo up",
            named.0
        ));
        named
    }

    /// Whether no named namespace can be made here, said as the test's
    /// skip: `ip netns add` needs CAP_SYS_ADMIN and a /run/netns it may
    /// mount, which a container without them refuses.
    fn cannot_be_made() -> bool {
        let cannot = !Self::can_be_made();
        if cannot {
            eprintln!(
                "skipped: no named network namespace can be made here (ip netns add needs CAP_SYS_ADMIN and a /run/netns it may mount)"
            );
        }
        cannot
    }

    /// Whether named namespaces can be made here at all; asked once.
    fn can_be_made() -> bool {
        static CAN: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *CAN.get_or_init(|| {
            let name = format!("vx-netns-probe-{}", std::process::id());
            let made = std::process::Command::new("ip")
                .args(["netns", "add", &name])
                .stderr(std::process::Stdio::null())
                .status()
                .is_ok_and(|status| status.success());
            let _ = std::process::Command::new("ip")
                .args(["netns", "del", &name])
                .stderr(std::process::Stdio::null())
                .status();
            made
        })
    }

    /// Runs `inside` on a thread of its own in this namespace.
    fn within<T: Send>(&self, inside: impl FnOnce() -> T + Send) -> T {
        let path = format!("/run/netns/{}", self.0);
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let namespace = std::fs::File::open(&path).expect("the namespace");
                    // SAFETY: setns touches no memory; it moves only this thread into the namespace whose descriptor it is given.
                    let entered = unsafe {
                        libc::setns(
                            std::os::fd::AsRawFd::as_raw_fd(&namespace),
                            libc::CLONE_NEWNET,
                        )
                    };
                    assert_eq!(entered, 0, "setns: {}", io::Error::last_os_error());
                    inside()
                })
                .join()
                .expect("the thread in the namespace")
        })
    }
}

impl Drop for Named {
    fn drop(&mut self) {
        let _ = std::process::Command::new("ip")
            .args(["netns", "del", &self.0])
            .status();
    }
}

const FIN: u8 = 0x01;
const SYN: u8 = 0x02;
const RST: u8 = 0x04;
const ACK: u8 = 0x10;

/// Whether the host at `to` answers a TCP segment of `flags` that `from`
/// sends it, out of nowhere, with a reset, within a short while: what it
/// does for a segment of a connection it has no record of.
fn reset_for(from: (Ipv4Addr, u16), to: (Ipv4Addr, u16), flags: u8) -> bool {
    let raw = tcp_taken();
    let mut segment = Vec::with_capacity(20);
    segment.extend(from.1.to_be_bytes());
    segment.extend(to.1.to_be_bytes());
    segment.extend(0x1234_5678_u32.to_be_bytes());
    segment.extend(0x0000_1000_u32.to_be_bytes());
    segment.extend([0x50, flags]);
    segment.extend(1024_u16.to_be_bytes());
    segment.extend([0, 0, 0, 0]);
    let mut pseudo = Vec::with_capacity(32);
    pseudo.extend(from.0.octets());
    pseudo.extend(to.0.octets());
    pseudo.extend([0, 6]);
    pseudo.extend(u16::try_from(segment.len()).expect("small").to_be_bytes());
    pseudo.extend(&segment);
    let sum = checksum(&pseudo);
    segment[16..18].copy_from_slice(&sum.to_be_bytes());
    let towards = libc::sockaddr_in {
        sin_family: libc::sa_family_t::try_from(libc::AF_INET).expect("a family"),
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(to.0.octets()),
        },
        sin_zero: [0; 8],
    };
    // SAFETY: segment and towards live across the call, their sizes given.
    let sent = unsafe {
        libc::sendto(
            std::os::fd::AsRawFd::as_raw_fd(&raw),
            segment.as_ptr().cast(),
            segment.len(),
            0,
            (&raw const towards).cast(),
            libc::socklen_t::try_from(size_of::<libc::sockaddr_in>()).expect("a length"),
        )
    };
    assert_eq!(
        usize::try_from(sent).ok(),
        Some(segment.len()),
        "sendto: {}",
        io::Error::last_os_error()
    );
    let began = std::time::Instant::now();
    let mut taken = [0_u8; 1500];
    while began.elapsed() < Duration::from_millis(600) {
        // SAFETY: taken is a buffer of its given size that lives across the call.
        let read = unsafe {
            libc::recv(
                std::os::fd::AsRawFd::as_raw_fd(&raw),
                taken.as_mut_ptr().cast(),
                taken.len(),
                0,
            )
        };
        let Ok(read) = usize::try_from(read) else {
            continue;
        };
        let ip = &taken[..read];
        let header = usize::from(ip[0] & 0x0f) * 4;
        if read < header + 14 {
            continue;
        }
        let tcp = &ip[header..];
        let source = Ipv4Addr::new(ip[12], ip[13], ip[14], ip[15]);
        if source == to.0
            && u16::from_be_bytes([tcp[0], tcp[1]]) == to.1
            && u16::from_be_bytes([tcp[2], tcp[3]]) == from.1
            && tcp[13] & RST != 0
        {
            return true;
        }
    }
    false
}

/// The host as a worker's outside card has it: `vx-un` at 198.51.100.1, with
/// a public address 203.0.113.10 on it too, and the other end of its cable
/// in a namespace of the outside's own at 198.51.100.2.
fn cabled_to_the_outside() -> Named {
    let outside = Named::new("vx-un-outside");
    sh(&format!(
        "ip link add vx-un type veth peer name vx-un-o netns {0}
ip addr add 198.51.100.1/24 dev vx-un
ip addr add 203.0.113.10/32 dev vx-un
ip link set vx-un up
ip -n {0} addr add 198.51.100.2/24 dev vx-un-o
ip -n {0} link set vx-un-o up
ip -n {0} route add 203.0.113.0/24 via 198.51.100.1",
        outside.0
    ));
    outside
}

const CALLER: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 2);
const HOST: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 1);
const PUBLIC: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 10);

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn what_could_be_a_machine_s_and_no_socket_of_the_host_s_takes_is_not_answered() {
    isolated("unanswered", |_| {
        let outside = cabled_to_the_outside();
        let kept = kept_for_boot();
        assert!(
            outside.within(|| reset_for((CALLER, 9000), (HOST, 50000), ACK)),
            "before the worker's table, the host resets a segment of a connection it has no record of"
        );
        let card = Outside {
            card: "vx-un".parse().expect("a card's name"),
            source_ports: None,
            public: vec!["203.0.113.0/24".parse().expect("a block")],
            public_ports: Vec::new(),
            kept_for_boot: kept.clone(),
        };
        assert!(crate::outside::keep(&card).expect("the table"));
        let listening =
            std::net::TcpListener::bind((HOST, 2222)).expect("a listener of the host's");
        let answered = |to: (Ipv4Addr, u16), flags: u8| {
            outside.within(|| reset_for((CALLER, 9001), to, flags))
        };
        assert!(
            !answered((HOST, 50000), ACK),
            "a machine's, as after a boot: dropped"
        );
        assert!(!answered((HOST, 50000), ACK | FIN), "and its last segment");
        assert!(
            answered((HOST, 2222), ACK),
            "a caller's old session to a listener of the host's: answered, as before"
        );
        assert!(
            answered((PUBLIC, 50000), ACK),
            "for a public port: answered, as before"
        );
        assert!(
            answered((HOST, 50001), SYN),
            "an opening: answered, as before"
        );
        drop(listening);
        assert!(
            !answered((HOST, 2222), ACK),
            "the listener gone, nothing of the host's takes it"
        );
        assert_eq!(
            std::fs::read_to_string(&kept).expect("kept for the boot"),
            crate::outside::unanswered(&card)
        );

        let single = Outside {
            source_ports: Some(32_768..=65_535),
            public: Vec::new(),
            public_ports: std::iter::once(30_000..=32_767).collect(),
            ..card.clone()
        };
        assert!(crate::outside::keep(&single).expect("the table, of a single node"));
        assert!(
            !answered((HOST, 50000), ACK),
            "in the span the machines' connections take theirs from: dropped"
        );
        assert!(
            !answered((HOST, 30001), ACK),
            "a public port of a single node, before its programs carry it: dropped"
        );
        assert!(
            answered((HOST, 2000), ACK),
            "neither the machines' nor a public port: answered"
        );

        crate::outside::remove(&single).expect("removed");
        assert!(nft(&["list", "table", "ip", "virtax-unanswered"]).is_err());
        assert!(!kept.exists());
    });
}

/// A machine's connection to the outside leaves through the host, which
/// translates it; the host goes down and comes back with nothing it had, as a
/// worker's host after a boot, while the outside still has something the
/// machine has not taken. With `kept` the host loads what the worker kept for
/// its boot before its address answers. The outside sends again before the
/// worker is back; then the worker is, and the machine sends. Says whether the outside's side of
/// the connection was reset, and whether the machine took anything after.
fn through_a_boot(kept: bool) -> (bool, bool) {
    let out = Named::new("vx-boot-o");
    let host = Named::new("vx-boot-w");
    let machine = Named::new("vx-boot-m");
    let file = kept_for_boot();
    let card = Outside {
        card: "card".parse().expect("a card's name"),
        source_ports: None,
        public: Vec::new(),
        public_ports: Vec::new(),
        kept_for_boot: file.clone(),
    };
    let cable = |host: &Named, booted: bool| {
        sh(&format!(
            "ip -n {h} link add card type veth peer name cable netns {o}
ip -n {h} link add mach type veth peer name eth0 netns {m}",
            h = host.0,
            o = out.0,
            m = machine.0
        ));
        if booted && kept {
            sh(&format!(
                "ip netns exec {} nft -f {}",
                host.0,
                file.display()
            ));
        }
        sh(&format!(
            "ip netns exec {h} sysctl -qw net.ipv4.ip_forward=1
ip -n {h} addr add 198.51.100.1/24 dev card
ip -n {h} link set card up
ip -n {h} addr add 10.64.0.1/24 dev mach
ip -n {h} link set mach up
ip -n {o} addr replace 198.51.100.2/24 dev cable
ip -n {o} link set cable up
ip -n {m} addr replace 10.64.0.6/24 dev eth0
ip -n {m} link set eth0 up
ip -n {m} route replace default via 10.64.0.1",
            h = host.0,
            o = out.0,
            m = machine.0
        ));
        if !booted {
            host.within(|| {
                crate::outside::keep(&card).expect("the worker's table");
                crate::outside::translate([Ipv4Addr::new(10, 64, 0, 6)])
                    .expect("the machine's net");
            });
        }
    };
    cable(&host, false);
    let (said, reset) = std::sync::mpsc::channel();
    let (send, sends) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let listener = out
            .within(|| std::net::TcpListener::bind((CALLER, 9000)).expect("the outside listens"));
        scope.spawn(move || {
            let (mut stream, _) = listener.accept().expect("the machine's connection");
            stream
                .set_write_timeout(Some(Duration::from_millis(200)))
                .expect("a timeout");
            let began = std::time::Instant::now();
            while began.elapsed() < Duration::from_secs(20) {
                match std::io::Write::write(&mut stream, &[b'x'; 1000]) {
                    Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {
                        said.send(true).expect("said");
                        return;
                    }
                    _ => {}
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            said.send(false).expect("said");
        });
        let mut stream = machine
            .within(|| std::net::TcpStream::connect((CALLER, 9000)).expect("the machine connects"));
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .expect("a timeout");
        let taken_after = scope.spawn(move || {
            let mut buffer = [0_u8; 65536];
            let mut after = 0_usize;
            let mut sent = false;
            let began = std::time::Instant::now();
            while began.elapsed() < Duration::from_secs(20) {
                if !sent && sends.try_recv().is_ok() {
                    let _ = std::io::Write::write_all(&mut stream, b"!");
                    sent = true;
                }
                match std::io::Read::read(&mut stream, &mut buffer) {
                    Ok(0) => break,
                    Ok(read) if sent => after += read,
                    Ok(_) => {}
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            || error.kind() == io::ErrorKind::TimedOut => {}
                    Err(_) => break,
                }
            }
            after
        });
        std::thread::sleep(Duration::from_secs(2));
        // The boot cuts the host's cables first: a namespace deleted is torn
        // down later, its tables and connections before its devices, and
        // for that while the old host would hold its address with no table
        // and answer the outside with a reset that no boot gives.
        sh(&format!(
            "ip -n {0} link del card\nip -n {0} link del mach\nip netns del {0}\nip netns add {0}\nip -n {0} link set lo up",
            host.0
        ));
        std::thread::sleep(Duration::from_secs(3));
        cable(&host, true);
        std::thread::sleep(Duration::from_secs(5));
        host.within(|| {
            crate::outside::keep(&card).expect("the worker's table, the worker back");
            crate::outside::translate([Ipv4Addr::new(10, 64, 0, 6)]).expect("the machine's net");
        });
        send.send(()).expect("the machine sends again");
        let reset = reset.recv().expect("the outside says");
        (reset, taken_after.join().expect("the machine") > 0)
    })
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_machine_s_connection_through_a_host_that_boots_is_reset_without_the_table_kept_for_the_boot() {
    if Named::cannot_be_made() {
        return;
    }
    let (reset, _) = through_a_boot(false);
    assert!(reset, "the host answers the outside's repeat with a reset");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_machine_s_connection_through_a_host_that_boots_goes_on_with_the_table_kept_for_the_boot() {
    if Named::cannot_be_made() {
        return;
    }
    let (reset, taken) = through_a_boot(true);
    assert!(!reset, "nothing of the outside's is answered with a reset");
    assert!(
        taken,
        "the machine sends again and takes what the outside sends"
    );
}

#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_kernel_that_refuses_the_table_that_answers_nothing_still_gives_machines_their_way_out() {
    isolated("unanswered-refused", |mut settings| {
        let made = tempfile::tempdir().expect("a directory");
        let refusing = made.path().join("nft");
        std::fs::write(
            &refusing,
            "#!/bin/sh\n\
             if [ \"$1\" = -f ]; then\n\
             \tinput=$(cat)\n\
             \tcase \"$input\" in *'socket transparent'*) echo 'Error: Could not process rule: No such file or directory' >&2; exit 1 ;; esac\n\
             \tprintf '%s\\n' \"$input\" | exec nft \"$@\"\n\
             fi\n\
             exec nft \"$@\"\n",
        )
        .expect("an nft of a kernel without nft_socket");
        std::fs::set_permissions(
            &refusing,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .expect("runnable");
        crate::outside::NFT.with(|nft| *nft.borrow_mut() = Some(refusing));
        let mut netlink = Netlink::open().expect("a netlink socket");
        netlink
            .make_pair("vx-refused", "vx-refused-peer")
            .expect("a card");
        let card: CardName = "vx-refused".parse().expect("a device name");
        let kept = kept_for_boot();
        std::fs::write(&kept, "kept by a kernel that took it once").expect("kept before");
        settings.outside = Some(Outside {
            card: card.clone(),
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept.clone(),
        });
        let mut network = Network::open(settings).expect("the network opens all the same");
        let first = tap("vx-refused-1");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("a tap");
        network.apply(&routes(&first)).expect("apply");
        let table = nft(&["list", "table", "ip", "virtax-net"]).expect("the machines' way out");
        assert!(
            table.contains("oifname \"vx-refused\" ip saddr @nets masquerade")
                && table.contains("10.1.2.3"),
            "{table}"
        );
        assert!(nft(&["list", "table", "ip", "virtax-unanswered"]).is_err());
        assert!(
            !kept.exists(),
            "nothing is left for the boot to load and the kernel to refuse"
        );
        let (_, nets, unanswered) = network.outside_written().expect("written");
        assert!(!unanswered);
        assert!(
            crate::outside_holds(&card, &nets, false).expect("nft runs"),
            "the look counts only what the host took"
        );
        network
            .outside_again()
            .expect("written again, the refusal said once and not failed");
        assert!(!kept.exists());
    });
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn an_ingress_node_s_host_answers_no_caller_s_segment_for_a_public_port_its_programs_do_not_carry_yet()
 {
    isolated("unanswered-edge", |_| {
        let outside = cabled_to_the_outside();
        let kept = kept_for_boot();
        let answered = |to: (Ipv4Addr, u16), flags: u8| {
            outside.within(|| reset_for((CALLER, 9002), to, flags))
        };
        assert!(
            answered((PUBLIC, 443), ACK),
            "before the table, the host resets a caller's segment for a public port"
        );
        let card: CardName = "vx-un".parse().expect("a card's name");
        let public = ["203.0.113.0/24".parse().expect("a block")];
        assert!(crate::keep_unanswered_at_the_edge(
            std::slice::from_ref(&card),
            &public,
            &kept
        ));
        assert!(
            !answered((PUBLIC, 443), ACK),
            "a caller's, as after a boot: dropped"
        );
        assert!(
            answered((PUBLIC, 443), SYN),
            "an opening: answered, as before"
        );
        assert!(
            answered((HOST, 50000), ACK),
            "the host's own address is not the ingress node's to keep"
        );
        let listening =
            std::net::TcpListener::bind((PUBLIC, 53)).expect("the ingress node's own listener");
        assert!(
            answered((PUBLIC, 53), ACK),
            "what the ingress node listens for itself: answered, as before"
        );
        drop(listening);
        assert_eq!(
            std::fs::read_to_string(&kept).expect("kept for the boot"),
            crate::outside::unanswered_at_the_edge(std::slice::from_ref(&card), &public)
        );
        assert!(
            !crate::keep_unanswered_at_the_edge(std::slice::from_ref(&card), &[], &kept),
            "no address, nothing kept"
        );
        assert!(!kept.exists());
        assert!(nft(&["list", "table", "ip", "virtax-unanswered-edge"]).is_err());
        assert!(answered((PUBLIC, 443), ACK));
    });
}

/// The host's own rules as `nft` and iptables read them, in a host
/// namespace: a forward policy of drop is found, whichever iptables set it,
/// and one that accepts, or rules that let the machines' block through,
/// are not.
#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn a_host_whose_forward_path_drops_what_machines_send_out_is_found_by_its_rules() {
    if Named::cannot_be_made() {
        return;
    }
    let machines: crate::Block = "10.64.0.0/10".parse().expect("a block");
    for (what, rules, drops) in [
        ("accepting", "", None),
        (
            "iptables-nft",
            "iptables-nft -P FORWARD DROP",
            Some("table ip filter, chain FORWARD"),
        ),
        (
            "iptables-legacy",
            "iptables-legacy -P FORWARD DROP",
            Some("iptables-legacy, chain FORWARD"),
        ),
        (
            "let through",
            "iptables-nft -P FORWARD DROP\niptables-nft -I FORWARD 1 -s 10.64.0.0/10 -j ACCEPT\niptables-nft -I FORWARD 1 -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
            None,
        ),
        (
            "out alone",
            "iptables-nft -P FORWARD DROP\niptables-nft -I FORWARD 1 -s 10.64.0.0/10 -j ACCEPT",
            Some("table ip filter, chain FORWARD"),
        ),
        (
            "a drop before the lines",
            "iptables-nft -P FORWARD DROP\niptables-nft -A FORWARD -s 10.64.0.0/10 -j DROP\niptables-nft -A FORWARD -s 10.64.0.0/10 -j ACCEPT\niptables-nft -A FORWARD -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
            Some("table ip filter, chain FORWARD"),
        ),
        (
            "let through by iptables-legacy",
            "iptables-legacy -P FORWARD DROP\niptables-legacy -I FORWARD 1 -s 10.64.0.0/10 -j ACCEPT\niptables-legacy -I FORWARD 1 -d 10.64.0.0/10 -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT",
            None,
        ),
    ] {
        let host = Named::new("vx-fwd");
        for rule in rules.lines() {
            sh(&format!("ip netns exec {} {rule}", host.0));
        }
        let found = host
            .within(|| crate::forward::forward_path(&crate::forward::Looks::new(), machines))
            .expect("the rules are read");
        assert_eq!(
            found.as_ref().map(|dropping| dropping.chain.as_str()),
            drops,
            "{what}: {found:?}"
        );
    }
}

/// nft's generation moves on at every change of the host's rules, and the
/// ruleset is read again only then: an unchanged host is asked one number.
#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn the_host_s_rules_are_read_again_only_once_they_changed() {
    if Named::cannot_be_made() {
        return;
    }
    let machines: crate::Block = "10.64.0.0/10".parse().expect("a block");
    let host = Named::new("vx-fwd-gen");
    let looks = crate::forward::Looks::new();
    host.within(|| {
        let first = crate::forward::nft_generation().expect("the generation");
        assert_eq!(crate::forward::forward_path(&looks, machines), Some(None));
        assert_eq!(crate::forward::forward_path(&looks, machines), Some(None));
        assert_eq!(looks.dumps(), 1, "read once while nothing changed");
        sh("iptables-nft -P FORWARD DROP");
        assert_ne!(crate::forward::nft_generation(), Some(first), "moved on");
        assert!(
            matches!(
                crate::forward::forward_path(&looks, machines),
                Some(Some(_))
            ),
            "a change is read"
        );
        assert_eq!(looks.dumps(), 2);
        assert!(matches!(
            crate::forward::forward_path(&looks, machines),
            Some(Some(_))
        ));
        assert_eq!(looks.dumps(), 2, "and not again until the next change");
    });
}

/// A machine started from a point of another arrives with a net of its own,
/// at an address of its own: the apply that brings it, here or on another
/// worker, takes nothing from the machine the point was captured from. None
/// of that machine's addresses is left to the walk, and its connections,
/// through a public port and its own, stay through the walk.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_copy_arriving_from_a_point_takes_no_connection_from_the_machine_it_was_captured_from() {
    isolated("fork-apply", |settings| {
        let pins = settings.pins.clone();
        let mut network = Network::open(settings).expect("the network opens");
        let first = tap("vx-fork-src");
        network
            .tap(&first, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 3))
            .expect("fork-src's tap");
        let mut given = routes(&first);
        given.nets.truncate(1);
        given.nets[0].owner = String::from("mch_src");
        network.apply(&given).expect("apply");
        flow_of(&mut network, [10, 1, 2, 3], 1);
        table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
            .expect("the own openings")
            .insert(&connection([10, 1, 2, 3], 2), &1, 0)
            .expect("an own opening");
        let kept = |network: &mut Network| {
            let own: Vec<maps::FlowKey> =
                table::<maps::FlowKey, u64>(&mut network.ebpf, names::OWN_OPENED)
                    .expect("the own openings")
                    .keys()
                    .collect::<Result<_, _>>()
                    .expect("keys");
            (
                flows(network).contains(&connection([10, 1, 2, 3], 1)),
                own.contains(&connection([10, 1, 2, 3], 2)),
            )
        };

        // The copy on this worker: a tap and a net of its own.
        let copy = tap("vx-fork-copy");
        network
            .tap(&copy, crate::Scope::Cluster, Ipv4Addr::new(10, 1, 2, 9))
            .expect("the copy's tap");
        let mut here = given.nets[0].clone();
        here.owner = String::from("mch_copy");
        here.address = Ipv4Addr::new(10, 1, 2, 9);
        here.place = crate::Place::Here { tap: copy.clone() };
        let mut with_copy = given.clone();
        with_copy.nets.push(here);
        network.apply(&with_copy).expect("the copy arrives here");
        assert!(
            network
                .to_forget()
                .lock()
                .expect("the marks")
                .pending
                .is_empty(),
            "nothing of fork-src's is left to the walk"
        );
        walk_late(&mut network, &pins);
        assert_eq!(
            kept(&mut network),
            (true, true),
            "with the copy here, fork-src keeps its connections"
        );

        // The copy on another worker instead.
        let mut there = given.nets[0].clone();
        there.owner = String::from("mch_copy");
        there.address = Ipv4Addr::new(10, 1, 2, 9);
        there.place = crate::Place::On {
            worker: Ipv4Addr::new(192, 168, 0, 11),
        };
        let mut elsewhere = given.clone();
        elsewhere.nets.push(there);
        network
            .apply(&elsewhere)
            .expect("the copy runs on another worker");
        assert!(
            !network
                .to_forget()
                .lock()
                .expect("the marks")
                .pending
                .contains(&Ipv4Addr::new(10, 1, 2, 3)),
            "fork-src's address is not left to the walk"
        );
        walk_late(&mut network, &pins);
        assert_eq!(
            kept(&mut network),
            (true, true),
            "with the copy elsewhere, fork-src keeps its connections"
        );
    });
}

/// Makes this namespace's kernel track the connections it opens, as the
/// masquerade to the outside has it do on a worker's host, and opens one
/// from `from`:5555 to `to`:7000 over UDP.
fn tracked_from(from: Ipv4Addr, to: Ipv4Addr) {
    sh("nft -f - <<'EOF'
table ip vx-tracking {
	chain out {
		type filter hook output priority 0; policy accept;
		ct state new counter
	}
}
EOF");
    let socket = std::net::UdpSocket::bind((from, 5555)).expect("bound at the address");
    socket.send_to(b"once", (to, 7000)).expect("sent");
}

/// Whether the host's kernel cannot be asked of its tracking over netlink,
/// said as the test's skip: a kernel without nf_conntrack_netlink refuses
/// every such request.
fn cannot_track() -> bool {
    let cannot = !crate::conntrack::answers();
    if cannot {
        eprintln!(
            "skipped: the kernel answers no connection tracking over netlink (nf_conntrack_netlink is not there)"
        );
    }
    cannot
}

/// `settings` as a worker's: its host translates its machines' connections
/// to the outside, and so forgets the host's tracking of them.
fn as_a_worker(settings: Settings) -> Settings {
    Settings {
        outside: Some(Outside {
            card: "card".parse().expect("a card's name"),
            source_ports: None,
            public: Vec::new(),
            public_ports: Vec::new(),
            kept_for_boot: kept_for_boot(),
        }),
        ..settings
    }
}

/// Whether the host's kernel tracks a connection of `address`.
fn tracks(address: Ipv4Addr) -> bool {
    crate::conntrack::tracked()
        .expect("the host's tracking reads")
        .iter()
        .any(|(source, destination)| *source == address || *destination == address)
}

fn owned_by(owner: &str, address: Ipv4Addr) -> Routes {
    Routes {
        nets: vec![NetRoute {
            scope: crate::Scope::Cluster,
            owner: owner.to_owned(),
            name: String::from("eth0"),
            address,
            network: NetworkId::new("network-a"),
            place: Place::On { worker: OTHER },
            egress: Egress::Everything,
            at: Position(5),
        }],
        hosts: vec![HostRoute {
            address: OTHER,
            underlay: OTHER,
            kind: HostKind::Worker,
        }],
        ..routes_with_no_nets()
    }
}

fn routes_with_no_nets() -> Routes {
    Routes {
        nets: Vec::new(),
        hosts: vec![HostRoute {
            address: OTHER,
            underlay: OTHER,
            kind: HostKind::Worker,
        }],
        services: Vec::new(),
        nodes: Vec::new(),
        replies: Vec::new(),
        public: Vec::new(),
        ..Routes::default()
    }
}

/// When an address another machine has now, the host's own tracking of the
/// old one's connections goes with it, before the new owner's net is
/// written: nothing the outside still sends to the old owner reaches the new
/// one. A machine that leaves the routes and comes back the same machine (a
/// hibernation, a move) keeps it, and so does another address.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_another_machine_has_now_takes_the_hosts_tracking_of_its_connections_with_it() {
    if cannot_track() {
        return;
    }
    isolated("tracking-owner", |settings| {
        let settings = as_a_worker(settings);
        let address = Ipv4Addr::new(10, 0, 5, 6);
        let lo = system::index("lo").expect("lo");
        Netlink::open()
            .expect("a netlink socket")
            .add_address(lo, address)
            .expect("the machine's address here");
        let mut network = Network::open(settings).expect("the network opens");
        tracked_from(address, Ipv4Addr::LOCALHOST);
        tracked_from(THIS, Ipv4Addr::LOCALHOST);
        assert!(tracks(address), "the machine's connection is tracked");
        network
            .apply(&owned_by("machine-a", address))
            .expect("applied");
        assert!(tracks(address), "its own machine keeps it");
        network.apply(&routes_with_no_nets()).expect("applied");
        network
            .apply(&owned_by("machine-a", address))
            .expect("applied");
        assert!(
            tracks(address),
            "a machine that left the routes and came back keeps it"
        );
        network
            .apply(&owned_by("machine-b", address))
            .expect("applied");
        assert!(
            !tracks(address),
            "another machine has the address: the old one's tracking is gone"
        );
        assert!(tracks(THIS), "another address keeps its own");
    });
}

/// What the outside still sends to an address whose tracking is gone comes
/// to nothing there: a machine listening at the address from then on, as a
/// new owner would, receives none of it.
#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn once_the_hosts_tracking_of_an_address_is_forgotten_the_outside_s_answers_reach_it_no_more() {
    if Named::cannot_be_made() || cannot_track() {
        return;
    }
    let out = Named::new("vx-track-o");
    let host = Named::new("vx-track-w");
    let machine = Named::new("vx-track-m");
    let card = Outside {
        card: "card".parse().expect("a card's name"),
        source_ports: None,
        public: Vec::new(),
        public_ports: Vec::new(),
        kept_for_boot: kept_for_boot(),
    };
    sh(&format!(
        "ip -n {h} link add card type veth peer name cable netns {o}
ip -n {h} link add mach type veth peer name eth0 netns {m}
ip netns exec {h} sysctl -qw net.ipv4.ip_forward=1
ip -n {h} addr add 198.51.100.1/24 dev card
ip -n {h} link set card up
ip -n {h} addr add 10.64.0.1/24 dev mach
ip -n {h} link set mach up
ip -n {o} addr replace 198.51.100.2/24 dev cable
ip -n {o} link set cable up
ip -n {m} addr replace 10.64.0.6/24 dev eth0
ip -n {m} link set eth0 up
ip -n {m} route replace default via 10.64.0.1",
        h = host.0,
        o = out.0,
        m = machine.0
    ));
    let machine_address = Ipv4Addr::new(10, 64, 0, 6);
    host.within(|| {
        crate::outside::keep(&card).expect("the worker's table");
        crate::outside::translate([machine_address]).expect("the machine's net");
    });
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let outside = out.within(|| std::net::UdpSocket::bind((CALLER, 7000)).expect("bound"));
        let stop = &stop;
        scope.spawn(move || {
            let mut buffer = [0_u8; 16];
            outside
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("a timeout");
            let Ok((_, caller)) = outside.recv_from(&mut buffer) else {
                return;
            };
            let began = std::time::Instant::now();
            while !stop.load(std::sync::atomic::Ordering::Relaxed)
                && began.elapsed() < Duration::from_secs(30)
            {
                let _ = outside.send_to(b"answer", caller);
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        let heard = |forget: bool| {
            machine.within(|| {
                let first = std::net::UdpSocket::bind((machine_address, 5555)).expect("bound");
                first.send_to(b"once", (CALLER, 7000)).expect("sent");
                first
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("a timeout");
                let mut buffer = [0_u8; 16];
                first.recv(&mut buffer).expect("the outside answers it");
                drop(first);
                if forget {
                    host.within(|| {
                        crate::conntrack::forget(|address| address == machine_address)
                            .expect("forgotten")
                    });
                }
                let next = std::net::UdpSocket::bind((machine_address, 5555)).expect("bound again");
                next.set_read_timeout(Some(Duration::from_secs(1)))
                    .expect("a timeout");
                next.recv(&mut buffer).is_ok()
            })
        };
        let kept = heard(false);
        let forgotten = heard(true);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(
            kept,
            "while the host tracks it, a new listener at the address hears the outside"
        );
        assert!(!forgotten, "once forgotten, it hears nothing more");
    });
}

/// The last owner of each address outlives the program: a change of owner
/// while it was not running is seen at its next start, and the host's
/// tracking of the old owner's connections goes with it then, as within one
/// run.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_address_another_machine_has_after_a_restart_takes_the_hosts_tracking_with_it() {
    if cannot_track() {
        return;
    }
    let kept = tempfile::tempdir().expect("a directory");
    let owners = kept.path().join("owners");
    isolated("tracking-restart", |settings| {
        let settings = as_a_worker(settings);
        let settings = Settings {
            owners: Some(owners.clone()),
            ..settings
        };
        let address = Ipv4Addr::new(10, 0, 5, 7);
        let lo = system::index("lo").expect("lo");
        Netlink::open()
            .expect("a netlink socket")
            .add_address(lo, address)
            .expect("the machine's address here");
        {
            let mut network = Network::open(settings.clone()).expect("the network opens");
            network
                .apply(&owned_by("machine-a", address))
                .expect("applied");
            tracked_from(address, Ipv4Addr::LOCALHOST);
            assert!(tracks(address), "machine-a's connection is tracked");
        }
        // The program started again: machine-b has the address now.
        let mut network = Network::open(settings).expect("the network opens again");
        network
            .apply(&owned_by("machine-b", address))
            .expect("applied");
        assert!(
            !tracks(address),
            "machine-a's tracking goes once machine-b has its address, across the restart"
        );
    });
}

/// The start's sweep of the host's tracking spares every address a machine
/// of the cluster holds, routed or not (a hibernated machine is routed
/// nowhere), and takes one that no machine holds.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn the_start_s_sweep_spares_what_a_machine_holds_and_takes_what_none_does() {
    if cannot_track() {
        return;
    }
    isolated("tracking-sweep", |settings| {
        let settings = as_a_worker(settings);
        let asleep = Ipv4Addr::new(10, 0, 5, 8);
        let nobody_s = Ipv4Addr::new(10, 0, 5, 9);
        let lo = system::index("lo").expect("lo");
        let mut netlink = Netlink::open().expect("a netlink socket");
        for address in [asleep, nobody_s] {
            netlink.add_address(lo, address).expect("an address here");
        }
        let mut network = Network::open(settings).expect("the network opens");
        tracked_from(asleep, Ipv4Addr::LOCALHOST);
        tracked_from(nobody_s, Ipv4Addr::LOCALHOST);
        network.may_sweep();
        network
            .apply(&Routes {
                held: vec![asleep],
                ..routes_with_no_nets()
            })
            .expect("applied");
        assert!(tracks(asleep), "a hibernated machine keeps its tracking");
        assert!(!tracks(nobody_s), "an address no machine holds is swept");
    });
}

/// An ingress node's host translates no machine's connections: its network
/// forgets none of the host's tracking at a change of owner, and never
/// leaves the new owner's net out for it.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn an_ingress_node_s_network_forgets_none_of_the_host_s_tracking() {
    if cannot_track() {
        return;
    }
    isolated("tracking-ingress", |settings| {
        assert!(settings.outside.is_none(), "an ingress node's settings");
        let address = Ipv4Addr::new(10, 0, 5, 10);
        let lo = system::index("lo").expect("lo");
        Netlink::open()
            .expect("a netlink socket")
            .add_address(lo, address)
            .expect("an address here");
        let mut network = Network::open(settings).expect("the network opens");
        tracked_from(address, Ipv4Addr::LOCALHOST);
        network
            .apply(&owned_by("machine-a", address))
            .expect("applied");
        network
            .apply(&owned_by("machine-b", address))
            .expect("applied");
        assert!(
            tracks(address),
            "nothing of the host's tracking is forgotten here"
        );
    });
}

/// A change of owner whose forget of the host's tracking failed is seen again
/// at the next start: the file keeps the old owner until the forget has gone
/// through, so the new owner's net stays out until it does.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_change_of_owner_whose_forget_failed_is_seen_again_after_a_restart() {
    let kept = tempfile::tempdir().expect("a directory");
    let owners = kept.path().join("owners");
    isolated("tracking-refused", |settings| {
        let settings = Settings {
            owners: Some(owners.clone()),
            ..as_a_worker(settings)
        };
        let address = Ipv4Addr::new(10, 0, 5, 11);
        let written = |network: &mut Network| {
            read::<Address, maps::Net>(network, names::NETS)
                .iter()
                .any(|(at, _)| *at == address.octets())
        };
        {
            let mut network = Network::open(settings.clone()).expect("the network opens");
            network
                .apply(&owned_by("machine-a", address))
                .expect("applied");
            assert!(written(&mut network), "machine-a's net");
            crate::conntrack::REFUSED.set(true);
            network
                .apply(&owned_by("machine-b", address))
                .expect("applied");
            assert!(
                !written(&mut network),
                "the forget is refused: machine-b's net is left out"
            );
        }
        // The program started again before a forget went through.
        let mut network = Network::open(settings).expect("the network opens again");
        network
            .apply(&owned_by("machine-b", address))
            .expect("applied");
        assert!(
            !written(&mut network),
            "the change is seen again: machine-b's net stays out until the forget goes through"
        );
        crate::conntrack::REFUSED.set(false);
        // Where the kernel answers, the next pass forgets, writes the net, and
        // only then keeps the new owner in the file.
        if crate::conntrack::answers() {
            network
                .apply(&owned_by("machine-b", address))
                .expect("applied");
            assert!(
                written(&mut network),
                "the forget went through: machine-b's net"
            );
            assert!(
                std::fs::read_to_string(&owners)
                    .expect("the file")
                    .contains(&format!("{address} machine-b")),
                "the file names machine-b now"
            );
        }
    });
}

fn waking_routes(owner: Option<&str>, address: Ipv4Addr) -> Routes {
    Routes {
        nets: owner
            .map(|owner| NetRoute {
                scope: crate::Scope::Cluster,
                owner: owner.to_owned(),
                name: String::from("eth0"),
                address,
                network: NetworkId::new("network-a"),
                place: Place::On { worker: OTHER },
                egress: Egress::Everything,
                at: Position(5),
            })
            .into_iter()
            .collect(),
        hosts: vec![HostRoute {
            address: OTHER,
            underlay: OTHER,
            kind: HostKind::Worker,
        }],
        ..Routes::default()
    }
}

/// A machine that slept and wakes where it slept has its kept connections
/// carried back once the network names it its address's owner again: one
/// carried before that apply is taken by the forgetting of the address that
/// left its machine, and one carried after it stays through the applies that
/// follow.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_woken_machine_s_connections_carried_once_it_owns_its_address_again_stay() {
    use crate::Connections;
    isolated("woken-carry", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let address = Ipv4Addr::new(10, 0, 7, 8);
        let kept = Connections {
            public: Vec::new(),
            outside: vec![crate::OutsideFlow {
                flow: crate::Flow {
                    machine: address,
                    machine_port: 40000,
                    other: Ipv4Addr::new(203, 0, 113, 7),
                    other_port: 443,
                    transport: Transport::Tcp,
                },
                card_of: THIS,
                idle: Duration::from_secs(65),
                left: None,
            }],
        };
        let outside = |network: &mut Network| {
            network
                .connections(address)
                .expect("its connections read")
                .outside
                .len()
        };
        network
            .apply(&waking_routes(Some("machine-a"), address))
            .expect("applied");
        assert_eq!(network.owner_of(address), Some("machine-a"));
        // It hibernates: its address leaves the routes, and is to be forgotten.
        network
            .apply(&waking_routes(None, address))
            .expect("applied");
        assert_eq!(network.owner_of(address), None);
        network
            .carry(&kept, Duration::from_secs(3600))
            .expect("carried too early");
        network
            .apply(&waking_routes(Some("machine-a"), address))
            .expect("applied");
        assert_eq!(
            outside(&mut network),
            0,
            "carried before the apply that names its owner again: forgotten with the address that left"
        );
        assert_eq!(network.owner_of(address), Some("machine-a"));
        network
            .carry(&kept, Duration::from_secs(3600))
            .expect("carried");
        network
            .apply(&waking_routes(Some("machine-a"), address))
            .expect("applied");
        assert_eq!(outside(&mut network), 1, "carried after it: it stays");
    });
}

/// A public flow kept from before is the machine's own only while the routes
/// last applied still give a public port to its machine's port: once that
/// port points elsewhere, it is not.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_kept_public_flow_is_its_machine_s_only_while_its_port_points_at_it() {
    isolated("publishes", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        let address = Ipv4Addr::new(10, 0, 7, 9);
        let flow = crate::Flow {
            machine: address,
            machine_port: 8443,
            other: Ipv4Addr::new(203, 0, 113, 7),
            other_port: 51000,
            transport: Transport::Tcp,
        };
        assert!(!network.publishes(&flow), "nothing applied yet");
        let mut routes = waking_routes(Some("machine-a"), address);
        routes.replies = vec![ReplyRoute {
            address,
            protocol: Transport::Tcp,
            port: 8443,
            ingress: INGRESS,
            public: None,
        }];
        network.apply(&routes).expect("applied");
        assert!(network.publishes(&flow));
        assert!(
            !network.publishes(&crate::Flow {
                machine_port: 8444,
                ..flow
            }),
            "another port"
        );
        network
            .apply(&waking_routes(Some("machine-a"), address))
            .expect("applied");
        assert!(!network.publishes(&flow), "its port points elsewhere now");
    });
}

/// A kept public flow's answers leave under a public port only while that
/// port still points at its machine's port: re-pointed, it does not.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_kept_public_flow_s_answers_leave_under_its_port_only_while_it_points_at_it() {
    isolated("points", |settings| {
        let mut network = Network::open(settings).expect("the network opens");
        network.may_sweep();
        let address = Ipv4Addr::new(10, 0, 7, 11);
        let flow = crate::Flow {
            machine: address,
            machine_port: 8443,
            other: Ipv4Addr::new(203, 0, 113, 7),
            other_port: 51000,
            transport: Transport::Tcp,
        };
        let first = std::net::SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 10), 443);
        let second = std::net::SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 11), 443);
        let reply = |public| ReplyRoute {
            address,
            protocol: Transport::Tcp,
            port: 8443,
            ingress: INGRESS,
            public: Some(public),
        };
        let mut routes = waking_routes(Some("machine-a"), address);
        routes.replies = vec![reply(first), reply(second)];
        network.apply(&routes).expect("applied");
        assert!(network.points(&flow, first) && network.points(&flow, second));
        // The second public port points at another machine now.
        routes.replies = vec![reply(first)];
        network.apply(&routes).expect("applied");
        assert!(network.points(&flow, first), "still its own");
        assert!(!network.points(&flow, second), "pointed elsewhere");
    });
}
/// What a test's own subscriber was told: each line's level, and its message
/// and fields as written.
#[derive(Clone, Default)]
struct Told(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

impl Told {
    fn lines(&self, level: tracing::Level) -> Vec<String> {
        self.0
            .lock()
            .expect("the lines")
            .iter()
            .filter(|(at, _)| *at == level)
            .map(|(_, line)| line.clone())
            .collect()
    }
}

impl tracing::Subscriber for Told {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Written(String);
        impl tracing::field::Visit for Written {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!(" {}={value:?}", field.name()));
            }
        }
        let mut written = Written(String::new());
        event.record(&mut written);
        self.0
            .lock()
            .expect("the lines")
            .push((*event.metadata().level(), written.0));
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// A stand-in host whose kernel refuses its connection tracking with `errno`,
/// with `files` (a path under its root, and what it holds) for its /proc,
/// /boot and /lib/modules; this thread's stand-ins are put back when it is
/// dropped.
struct Refusing {
    _root: tempfile::TempDir,
}

impl Refusing {
    fn with(errno: i32, files: &[(&str, &str)]) -> Self {
        let root = tempfile::tempdir().expect("a directory");
        for (path, text) in files {
            let path = root.path().join(path);
            std::fs::create_dir_all(path.parent().expect("a directory")).expect("its directory");
            std::fs::write(path, text).expect("written");
        }
        crate::conntrack::KERNEL.set(crate::conntrack::StandIn::Fails(errno));
        crate::conntrack::HOST.set(Some(root.path().to_owned()));
        Self { _root: root }
    }
}

impl Drop for Refusing {
    fn drop(&mut self) {
        crate::conntrack::KERNEL.set(crate::conntrack::StandIn::Real);
        crate::conntrack::HOST.set(None);
    }
}

/// What a worker's start says of a host whose kernel refuses its connection
/// tracking with `errno`, its files `files`; and that an address that goes to
/// another machine is cut off there, as ever.
fn said_at_the_start(errno: i32, files: &[(&str, &str)]) -> Vec<String> {
    let told = Told::default();
    isolated("tracking-said", |settings| {
        let dispatch = tracing::Dispatch::new(told.clone());
        tracing::dispatcher::with_default(&dispatch, || {
            let _host = Refusing::with(errno, files);
            let address = Ipv4Addr::new(10, 0, 5, 21);
            let written = |network: &mut Network| {
                read::<Address, maps::Net>(network, names::NETS)
                    .iter()
                    .any(|(at, _)| *at == address.octets())
            };
            let mut network = Network::open(as_a_worker(settings)).expect("the network opens");
            network
                .apply(&owned_by("machine-a", address))
                .expect("applied");
            network
                .apply(&owned_by("machine-b", address))
                .expect("applied");
            assert!(!written(&mut network), "machine-b's net is left out");
        });
    });
    told.lines(tracing::Level::ERROR)
}

/// A worker whose kernel refuses connection tracking over netlink says so at
/// its start, with which case it is and what would give it.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_worker_on_a_kernel_that_refuses_the_way_says_which_case_and_what_would_give_it() {
    let said = said_at_the_start(
        libc::EINVAL,
        &[
            ("proc/modules", ""),
            ("proc/sys/kernel/osrelease", "6.1.0-test\n"),
            ("boot/config-6.1.0-test", "CONFIG_NF_CT_NETLINK=m\n"),
        ],
    );
    assert!(
        said.iter().any(
            |line| line.contains("refuses connection tracking over netlink")
                && line.contains("has it as a module, which is not loaded")
                && line.contains("modprobe nf_conntrack_netlink")
        ),
        "{said:?}"
    );
}

/// A worker whose read of its kernel's connection tracking fails otherwise
/// says that the read failed, with why, and never that the kernel lacks it.
#[test]
#[ignore = "needs CAP_NET_ADMIN and CAP_BPF: ./check runs it with sudo"]
fn a_worker_whose_read_fails_otherwise_says_why_and_not_that_the_kernel_lacks_it() {
    let said = said_at_the_start(libc::ENOBUFS, &[]);
    let reason = std::io::Error::from_raw_os_error(libc::ENOBUFS).to_string();
    assert!(
        said.iter()
            .any(|line| line.contains("failed") && line.contains(&reason)),
        "{said:?}"
    );
    assert!(
        said.iter().all(|line| !line.contains("refuses")
            && !line.contains("lacks")
            && !line.contains("needs")),
        "{said:?}"
    );
}

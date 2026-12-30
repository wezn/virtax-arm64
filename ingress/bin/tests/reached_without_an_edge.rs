//! An ingress node given no edge card reaches the machines it serves, as
//! root: two network namespaces stand for two hosts joined by a link, a
//! worker's network and a machine behind its tap on one, and on the other
//! the ingress node's network as its start opens it, with no card, while the
//! node holds a public port that can arrive nowhere. The ingress host has the
//! cluster's tunnel and gateway device, and the machine answers it.
//! worker/kernel/try/in-stock-vm runs it on each kernel.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use virtax_network::{
    Egress, HostKind, HostRoute, NetRoute, Network, NetworkId, Place, Position, Routes, Scope,
    Settings,
};

const WORKER: Ipv4Addr = Ipv4Addr::new(10, 99, 0, 1);
const INGRESS: Ipv4Addr = Ipv4Addr::new(10, 99, 0, 2);
const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 1);
const MACHINE: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 2);
const SERVED: u16 = 80;
const TAP: &str = "vx-ne-m1";
const LINK: &str = "vx-ne-wk";
const PEER: &str = "vx-ne-ig";
const PATIENCE: Duration = Duration::from_secs(3);

fn run(program: &str, arguments: &[&str]) -> String {
    let output = Command::new(program)
        .args(arguments)
        .output()
        .expect("the command runs");
    assert!(
        output.status.success(),
        "{program} {arguments:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn enter(name: &str) {
    let file = std::fs::File::open(format!("/run/netns/{name}")).expect("the namespace");
    // SAFETY: setns takes a descriptor that stays open across the call and moves only this thread.
    let moved = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
    assert_eq!(moved, 0, "setns: {}", std::io::Error::last_os_error());
}

/// What a connection to `to` answers, from this thread's namespace, asked a
/// few times: a network just opened takes a moment to carry.
fn answered(to: SocketAddrV4) -> Option<String> {
    (0..10).find_map(|_| {
        let ask = || {
            let mut stream = TcpStream::connect_timeout(&SocketAddr::V4(to), PATIENCE).ok()?;
            stream.set_read_timeout(Some(PATIENCE)).ok()?;
            let mut answer = String::new();
            stream.read_to_string(&mut answer).ok()?;
            Some(answer)
        };
        let got = ask();
        if got.is_none() {
            std::thread::sleep(Duration::from_millis(300));
        }
        got
    })
}

/// A machine: a namespace of its own behind a veth that stands for its tap,
/// its hardware address made of its address as its vmm makes it, answering
/// `word` on its port SERVED.
fn machine(namespace: &str) {
    run("ip", &["netns", "add", namespace]);
    run(
        "ip",
        &[
            "link", "add", TAP, "type", "veth", "peer", "name", "eth0", "netns", namespace,
        ],
    );
    let inside = |arguments: &[&str]| {
        let mut all = vec!["-n", namespace];
        all.extend_from_slice(arguments);
        run("ip", &all);
    };
    let [a, b, c, d] = MACHINE.octets();
    inside(&["link", "set", "lo", "up"]);
    inside(&[
        "link",
        "set",
        "eth0",
        "mtu",
        &virtax_network::MTU.to_string(),
    ]);
    inside(&[
        "link",
        "set",
        "eth0",
        "address",
        &format!("02:00:{a:02x}:{b:02x}:{c:02x}:{d:02x}"),
    ]);
    inside(&["address", "add", &format!("{MACHINE}/10"), "dev", "eth0"]);
    inside(&["link", "set", "eth0", "up"]);
    inside(&["route", "add", "default", "via", &GATEWAY.to_string()]);
    let namespace = namespace.to_owned();
    std::thread::spawn(move || {
        enter(&namespace);
        let listener =
            TcpListener::bind(SocketAddrV4::new(MACHINE, SERVED)).expect("the machine listens");
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            drop(stream.write_all(b"machine"));
        }
    });
}

fn worker_settings(pins: PathBuf) -> Settings {
    Settings {
        addresses: "10.64.0.0/10".parse().expect("a block"),
        gateway: GATEWAY,
        this: WORKER,
        mtu: virtax_network::MTU,
        name_servers: Vec::new(),
        underlay: WORKER,
        pins,
        outside: None,
        edges: Vec::new(),
        answered_from: Vec::new(),
        largest_segments: Vec::new(),
        endpoint: None,
        single_node: None,
        owners: None,
        single_node_ingress: false,
    }
}

fn worker_routes() -> Routes {
    Routes {
        held: Vec::new(),
        nets: vec![NetRoute {
            scope: Scope::Cluster,
            address: MACHINE,
            network: NetworkId::new("net_1"),
            place: Place::Here {
                tap: TAP.parse().expect("the tap's name"),
            },
            egress: Egress::Everything,
            at: Position(1),
            owner: String::from("m1"),
            name: String::from("eth0"),
        }],
        hosts: vec![HostRoute {
            address: INGRESS,
            underlay: INGRESS,
            kind: HostKind::Ingress,
        }],
        services: Vec::new(),
        nodes: Vec::new(),
        replies: Vec::new(),
        public: Vec::new(),
        connected: Vec::new(),
    }
}

/// The cluster as the ingress node reads it: the worker, the machine on it,
/// and a public port held by this node, which with no edge card arrives
/// nowhere and must not keep the machines from being reached.
fn state() -> String {
    format!(
        r#"
        at = 1

        [[ranges]]
        name = "ports"
        use = "ports"
        blocks = ["{INGRESS}/32"]
        held = [{{ address = "{INGRESS}", by = "ingress-0" }}]

        [[workers]]
        name = "worker-0"
        at = "{WORKER}"

        [[machines]]
        id = "m1"
        on = "worker-0"
        phase = "running"
        nets = [{{ name = "eth0", network = "net_1", address = "{MACHINE}" }}]

        [[ports]]
        address = "{INGRESS}"
        port = 30000
        protocol = "tcp"
        to = {{ machine = "m1", net = "eth0", port = {SERVED} }}
        "#
    )
}

#[test]
#[ignore = "needs root: worker/kernel/try/in-stock-vm runs it"]
fn an_ingress_node_given_no_edge_card_reaches_the_machines_it_serves() {
    std::thread::spawn(|| {
        // SAFETY: unshare touches no memory; CLONE_NEWNET moves only this thread, and what it starts, to a namespace of its own: the worker's host here.
        let unshared = unsafe { libc::unshare(libc::CLONE_NEWNET) };
        assert_eq!(unshared, 0, "unshare: {}", std::io::Error::last_os_error());
        let id = std::process::id();
        let ingress_host = format!("vx-ne-ing-{id}");
        let machine_ns = format!("vx-ne-mach-{id}");
        let worker_pins = PathBuf::from(format!("/sys/fs/bpf/virtax-noedge-worker-{id}"));
        let ingress_pins = PathBuf::from(format!("/sys/fs/bpf/virtax-noedge-ingress-{id}"));
        let directory = tempfile::tempdir().expect("a directory");
        let state_file = directory.path().join("state.toml");
        std::fs::write(&state_file, state()).expect("the state written");

        run("ip", &["link", "set", "lo", "up"]);
        run("ip", &["netns", "add", &ingress_host]);
        run(
            "ip",
            &[
                "link",
                "add",
                LINK,
                "type",
                "veth",
                "peer",
                "name",
                PEER,
                "netns",
                &ingress_host,
            ],
        );
        run(
            "ip",
            &["address", "add", &format!("{WORKER}/24"), "dev", LINK],
        );
        run("ip", &["link", "set", LINK, "up"]);
        for arguments in [
            vec!["link", "set", "lo", "up"],
            vec!["address", "add", &format!("{INGRESS}/24"), "dev", PEER],
            vec!["link", "set", PEER, "up"],
        ] {
            let mut all = vec!["-n", ingress_host.as_str()];
            all.extend(arguments.iter().map(|argument| &**argument));
            run("ip", &all);
        }

        machine(&machine_ns);
        let mut worker = Network::open(worker_settings(worker_pins.clone()))
            .expect("the worker's network opens");
        worker
            .tap(
                &TAP.parse().expect("the tap's name"),
                Scope::Cluster,
                MACHINE,
            )
            .expect("the machine's tap");
        worker.apply(&worker_routes()).expect("the worker's routes");

        // The ingress node's start, on its own host: its network opened as
        // the node opens it, given no card, and the cluster's view learned.
        let (reached, devices, route) = {
            let ingress_host = ingress_host.clone();
            let ingress_pins = ingress_pins.clone();
            std::thread::spawn(move || {
                enter(&ingress_host);
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .expect("a runtime");
                let stop = tokio_util::sync::CancellationToken::new();
                let carried = runtime.block_on(async {
                    assert!(
                        virtax_ingress::joins_the_network(false, &[]),
                        "a node that learns the cluster joins its network with no edge card"
                    );
                    let learned = virtax_ingress::state::learn(
                        virtax_ingress::state::Source::File(state_file),
                        stop.clone(),
                    )
                    .expect("the state is read");
                    virtax_ingress::public::serve(
                        virtax_ingress::public::settings(
                            &INGRESS.to_string(),
                            "10.64.0.0/10",
                            Vec::new(),
                            ingress_pins,
                            &[],
                            &[],
                            false,
                        )
                        .expect("the settings"),
                        String::from("ingress-0").into(),
                        None,
                        None,
                        learned,
                        stop.clone(),
                    )
                    .expect("the ingress node's network opens with no edge card")
                });
                let devices = ["virtax-net-tun", "virtax-net0"].map(|device| {
                    Command::new("ip")
                        .args(["link", "show", "dev", device])
                        .status()
                        .is_ok_and(|status| status.success())
                });
                let route = run("ip", &["route", "get", &MACHINE.to_string()]);
                let reached = answered(SocketAddrV4::new(MACHINE, SERVED));
                stop.cancel();
                drop(carried.join());
                drop(runtime);
                (reached, devices, route)
            })
            .join()
            .expect("the ingress host's thread")
        };

        drop(worker);
        run("ip", &["netns", "del", &machine_ns]);
        run("ip", &["netns", "del", &ingress_host]);
        for pins in [&worker_pins, &ingress_pins] {
            if pins.exists() {
                drop(std::fs::remove_dir_all(pins));
            }
        }
        assert_eq!(
            devices,
            [true, true],
            "the ingress host has the cluster's tunnel and gateway device"
        );
        assert!(
            route.contains("dev virtax-net0"),
            "the machine is reached over the cluster's network: {route}"
        );
        assert_eq!(
            reached.as_deref(),
            Some("machine"),
            "the machine answers the ingress node"
        );
    })
    .join()
    .expect("the worker host's thread");
}

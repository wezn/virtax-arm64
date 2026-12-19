//! The shape of a cluster on two small arm64 hosts: the control node beside a worker on the first, each at an address
//! of its own there, a worker alone on the second, the pool a target on the first, and no ingress node, so no range
//! and neither the API nor the console published. The installer takes it as two hosts, not a single node, and gives
//! each host its own nodes' files and units, none twice; the two nodes of the first host at one address are refused,
//! since every node takes the same ports at its address.

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

use tempfile::TempDir;

use crate::render::render_all;
use crate::spec::ClusterSpec;
use crate::state::ClusterState;
use crate::stubs::executable;
use crate::up::{
    ReleaseManifest, addresses, addresses_by_host, control_probe_script, host_check,
    hosts_by_target, ingress_beside_worker, listens, listens_by_host, reached_by_host,
    worker_probe_script,
};

const VERSION: &str = "0.1.15";

/// A worker reached through its host's address `host` and at `at`, an address of that host.
fn worker(name: &str, host: u8, at: u8) -> String {
    format!(
        r#"
[[worker]]
name = "{name}"
ssh = "ubuntu@10.0.0.{host}"
at = "10.0.0.{at}"

[worker.storage.target]
paths = ["10.0.0.1:4420"]
subsystem = "nqn.2026-12.example:pool"
host_nqn = "nqn.2014-08.example:{name}"
host_id = "00000000-0000-4000-8000-0000000000{at:02}"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#
    )
}

/// The Pi's shape, the first host's worker at `first_worker` of that host.
fn shape(first_worker: u8) -> String {
    format!(
        r#"
[release]
url = "https://releases.example.com/virtax"
version = "{VERSION}"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
{}{}"#,
        worker("worker-0", 1, first_worker),
        worker("worker-1", 2, 2)
    )
}

fn pi_shape() -> String {
    shape(3)
}

/// Each node on the host `machine 1111` but `worker-1`, on `machine 2222`.
fn hosts_of(names: &[&str]) -> BTreeMap<String, String> {
    names
        .iter()
        .map(|name| {
            let host = if *name == "worker-1" {
                "machine 2222 boot-b"
            } else {
                "machine 1111 boot-a"
            };
            ((*name).to_owned(), host.to_owned())
        })
        .collect()
}

/// What the probe of a host's nodes checks there: each file by its path, each service by its unit.
fn checked(scripts: &[String]) -> (Vec<String>, Vec<String>) {
    let mut files = Vec::new();
    let mut units = Vec::new();
    for line in scripts.iter().flat_map(|script| script.lines()) {
        let mut words = line.split_whitespace();
        match (words.next(), words.next()) {
            (Some("check_file"), Some(path)) => files.push(path.trim_matches('\'').to_owned()),
            (Some("check_service"), Some(unit)) => units.push(unit.to_owned()),
            _ => {}
        }
    }
    (files, units)
}

#[test]
fn two_arm64_hosts_with_control_beside_a_worker_and_no_ingress_node_are_two_hosts_each_with_its_own_files()
 {
    let spec = ClusterSpec::parse(&pi_shape()).expect("the file is taken");
    assert!(spec.ingress.is_empty() && spec.cluster.ranges.is_empty());
    assert!(spec.cluster.api.is_none() && spec.cluster.console.is_none());
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("state");
    let rendered = render_all(&spec, &state).expect("renders");
    assert!(rendered.ingress.is_empty());

    let first = "machine 1111 boot-a";
    let second = "machine 2222 boot-b";
    let hosts: BTreeMap<String, String> =
        [("ctl-0", first), ("worker-0", first), ("worker-1", second)]
            .into_iter()
            .map(|(node, host)| (node.to_owned(), host.to_owned()))
            .collect();
    let said: Vec<&str> = hosts.values().map(String::as_str).collect();
    assert!(
        !crate::one_host::all_on_one(&said),
        "two hosts are not a single node"
    );
    assert_eq!(
        addresses_by_host(&hosts, &addresses(&spec)),
        Vec::<String>::new()
    );
    assert_eq!(
        listens_by_host(&hosts, &listens(&spec).expect("listens")),
        Vec::<String>::new(),
        "the control node and the worker beside it each listen at an address of their own"
    );
    assert_eq!(
        reached_by_host(&hosts, &addresses(&spec), &listens(&spec).expect("listens")),
        Vec::<String>::new(),
        "and each is reached at an address of its own"
    );

    let control = control_probe_script(VERSION, &rendered.controls[0]);
    let worker = |index: usize| worker_probe_script(VERSION, &rendered.workers[index]);
    let (first_files, first_units) = checked(&[control, worker(0)]);
    let (second_files, second_units) = checked(&[worker(1)]);
    for (files, units) in [(&first_files, &first_units), (&second_files, &second_units)] {
        let once: BTreeSet<&String> = files.iter().collect();
        assert_eq!(
            once.len(),
            files.len(),
            "no file twice on one host: {files:?}"
        );
        let once: BTreeSet<&String> = units.iter().collect();
        assert_eq!(
            once.len(),
            units.len(),
            "no unit twice on one host: {units:?}"
        );
        assert!(
            !files
                .iter()
                .chain(units)
                .any(|it| it.contains("ingress") || it.contains("single-node")),
            "nothing of an ingress node or a single node: {files:?} {units:?}"
        );
    }
    for path in [
        "/etc/virtax/control.toml",
        "/etc/virtax/console.env",
        "/etc/virtax/worker.toml",
        "/etc/virtax/storage.toml",
    ] {
        assert!(
            first_files.iter().any(|file| file == path),
            "{path} on the first host: {first_files:?}"
        );
    }
    for unit in [
        "virtax-control.service",
        "virtax-console.service",
        "virtax-worker.service",
        "virtax-storage.service",
    ] {
        assert!(
            first_units.iter().any(|it| it == unit),
            "{unit} on the first host: {first_units:?}"
        );
    }
    assert!(second_files.contains(&"/etc/virtax/worker.toml".to_owned()));
    assert!(
        !second_files
            .iter()
            .chain(&second_units)
            .any(|it| it.contains("control") || it.contains("console")),
        "the second host is a worker alone: {second_files:?} {second_units:?}"
    );
    let worker_files: Vec<&String> = first_files
        .iter()
        .filter(|file| second_files.contains(file))
        .collect();
    assert_eq!(
        worker_files.len(),
        second_files.len(),
        "each worker has the same files at the same paths on its own host"
    );

    let manifest: ReleaseManifest = serde_json::from_str(&format!(
        r#"{{"version":"{VERSION}","guest_library":"g","glibc":"2.34","architectures":{{"x86-64":{{"glibc":"2.34"}},"arm64":{{"glibc":"2.34"}}}}}}"#
    ))
    .expect("a manifest");
    let dir = TempDir::new().expect("a directory");
    executable(&dir.path().join("uname"), "#!/bin/sh\necho aarch64\n");
    executable(
        &dir.path().join("getconf"),
        "#!/bin/sh\necho 'glibc 2.43'\n",
    );
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\nexport PATH={}:$PATH\n{}",
            dir.path().display(),
            host_check(&manifest.version, &manifest.carried())
        ))
        .output()
        .expect("sh runs");
    assert!(
        output.status.success(),
        "an arm64 host with Ubuntu 26.04's glibc is taken: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn the_control_node_and_the_worker_beside_it_at_one_address_are_refused_naming_both() {
    let spec = ClusterSpec::parse(&shape(1)).expect("the file is taken as a file");
    assert_eq!(
        listens_by_host(
            &hosts_of(&["ctl-0", "worker-0", "worker-1"]),
            &listens(&spec).expect("listens")
        ),
        [
            "ctl-0 and worker-0 both listen on 10.0.0.1, and every node takes ports 7401 and 7402 there: give one of them an address of its own (`at`, or `listen`)"
        ]
    );
}

/// What vf-roll's mixed cluster met: an ingress node beside the control node at the host's one address; and a node that
/// listens on every address meets any other of its host.
#[test]
fn an_ingress_node_beside_the_control_node_at_one_address_is_refused_and_every_address_meets_each()
{
    let host = |name: &str| (name.to_owned(), "machine 3333 boot-c".to_owned());
    let elsewhere = ("worker-0".to_owned(), "machine 4444 boot-d".to_owned());
    let hosts: BTreeMap<String, String> = [host("ctl-0"), host("ingress-0"), elsewhere]
        .into_iter()
        .collect();
    let at = |text: &str| text.parse::<std::net::IpAddr>().expect("an address");
    let worker = ("worker-0".to_owned(), at("10.77.1.230"));
    assert_eq!(
        listens_by_host(
            &hosts,
            &[
                ("ctl-0".to_owned(), at("10.77.1.220")),
                ("ingress-0".to_owned(), at("10.77.1.220")),
                worker.clone(),
            ]
        ),
        [
            "ctl-0 and ingress-0 both listen on 10.77.1.220, and every node takes ports 7401 and 7402 there: give one of them an address of its own (`at`, or `listen`)"
        ]
    );
    assert_eq!(
        listens_by_host(
            &hosts,
            &[
                ("ctl-0".to_owned(), at("0.0.0.0")),
                ("ingress-0".to_owned(), at("10.77.1.221")),
                worker.clone(),
            ]
        ),
        [
            "ctl-0 listens on 0.0.0.0 and ingress-0 on 10.77.1.221 of one host, and every node takes ports 7401 and 7402 there: give one of them an address of its own (`at`, or `listen`)"
        ]
    );
    let apart: BTreeMap<String, String> = [
        host("ctl-0"),
        ("ingress-0".to_owned(), "machine 4444 boot-d".to_owned()),
    ]
    .into_iter()
    .collect();
    assert!(
        listens_by_host(
            &apart,
            &[
                ("ctl-0".to_owned(), at("0.0.0.0")),
                ("ingress-0".to_owned(), at("0.0.0.0"))
            ]
        )
        .is_empty(),
        "nodes on hosts of their own are not refused"
    );
}

/// A single node's file says the host's one address for all three; the installer gives each an address of its own, so
/// it is not refused.
#[test]
fn a_single_node_is_not_refused_for_its_one_address() {
    let at: std::net::IpAddr = "192.0.2.10".parse().expect("an address");
    let host = |name: &str| (name.to_owned(), "machine 5555 boot-e".to_owned());
    let hosts: BTreeMap<String, String> = [host("ctl-0"), host("worker-0"), host("ingress-0")]
        .into_iter()
        .collect();
    let listens: Vec<(String, std::net::IpAddr)> = ["ctl-0", "worker-0", "ingress-0"]
        .iter()
        .map(|name| ((*name).to_owned(), at))
        .collect();
    assert!(listens_by_host(&hosts, &listens).is_empty());
}

/// The worker beside the control node listens at an address of its own but the file has the other nodes reach it at
/// the control node's: they would reach one of the two for both, and it is refused, naming both; once only when the
/// two also listen at one address.
#[test]
fn the_control_node_and_the_worker_beside_it_reached_at_one_address_are_refused_naming_both() {
    let one_at = shape(1).replacen(
        "name = \"worker-0\"\nssh = \"ubuntu@10.0.0.1\"\nat = \"10.0.0.1\"\n",
        "name = \"worker-0\"\nssh = \"ubuntu@10.0.0.1\"\nat = \"10.0.0.1\"\nlisten = \"10.0.0.3\"\n",
        1,
    );
    assert_ne!(one_at, shape(1), "worker-0 is given a listen of its own");
    let spec = ClusterSpec::parse(&one_at).expect("the file is taken as a file");
    let hosts = hosts_of(&["ctl-0", "worker-0", "worker-1"]);
    let listening = listens(&spec).expect("listens");
    assert_eq!(listens_by_host(&hosts, &listening), Vec::<String>::new());
    assert_eq!(
        reached_by_host(&hosts, &addresses(&spec), &listening),
        [
            "ctl-0 and worker-0 are both reached at 10.0.0.1, and every node takes ports 7401 and 7402 there: give one of them an address of its own (`at`, or `listen`)"
        ]
    );

    let spec = ClusterSpec::parse(&shape(1)).expect("the file is taken as a file");
    let listening = listens(&spec).expect("listens");
    assert_eq!(listens_by_host(&hosts, &listening).len(), 1);
    assert_eq!(
        reached_by_host(&hosts, &addresses(&spec), &listening),
        Vec::<String>::new(),
        "one address for both is refused once, as listening at it"
    );
}

/// A single node's three are reached at the host's one address in its file; the installer gives each an address of its
/// own, so it is not refused.
#[test]
fn a_single_node_is_not_refused_for_its_one_address_to_be_reached_at() {
    let host = |name: &str| (name.to_owned(), "machine 5555 boot-e".to_owned());
    let hosts: BTreeMap<String, String> = [host("ctl-0"), host("worker-0"), host("ingress-0")]
        .into_iter()
        .collect();
    let names = ["ctl-0", "worker-0", "ingress-0"];
    let reached: Vec<(String, String)> = names
        .iter()
        .map(|name| ((*name).to_owned(), "192.0.2.10".to_owned()))
        .collect();
    let listening: Vec<(String, std::net::IpAddr)> = names
        .iter()
        .zip(["10.237.0.3", "10.237.0.1", "10.237.0.2"])
        .map(|(name, at)| ((*name).to_owned(), at.parse().expect("an address")))
        .collect();
    assert!(reached_by_host(&hosts, &reached, &listening).is_empty());
}

/// The Pi's shape with an ingress node on host `machine`'s, reached at `ssh`.
fn with_ingress(ssh: &str) -> ClusterSpec {
    let file = format!(
        "{}\n[[ingress]]\nname = \"ingress-0\"\nssh = \"{ssh}\"\nat = \"10.0.0.4\"\naddresses = [\"203.0.113.10\"]\n",
        pi_shape()
    );
    ClusterSpec::parse(&file).expect("the file is taken as a file")
}

/// An ingress node beside a worker on one host of a cluster of several is refused, naming both and the host; beside
/// the control node alone it is taken.
#[test]
fn an_ingress_node_beside_a_worker_outside_a_single_node_is_refused_and_beside_the_control_node_taken()
 {
    let spec = with_ingress("ubuntu@10.0.0.1");
    let mut hosts = hosts_of(&["ctl-0", "worker-0", "worker-1"]);
    hosts.insert("ingress-0".to_owned(), "machine 1111 boot-a".to_owned());
    assert_eq!(
        ingress_beside_worker(&spec, &hosts),
        [
            "ingress node 'ingress-0' and worker 'worker-0' are on one host, the host at ubuntu@10.0.0.1: an ingress node shares a host with a worker only on a single node, where it is set apart; on a host of a cluster of several the two set up one network over each other and the second does not start. Put the ingress node on a host of its own, or beside the control node"
        ]
    );
    let mut beside_control = hosts_of(&["ctl-0", "worker-1"]);
    beside_control.insert("worker-0".to_owned(), "machine 3333 boot-c".to_owned());
    beside_control.insert("ingress-0".to_owned(), "machine 1111 boot-a".to_owned());
    assert!(
        ingress_beside_worker(&spec, &beside_control).is_empty(),
        "beside the control node alone"
    );
}

/// A single node, every node on one host, is never refused: it sets its ingress node apart.
#[test]
fn a_single_node_is_not_refused_for_its_ingress_node_beside_its_worker() {
    let file = "[[control]]\nname = \"ctl-0\"\nssh = \"u@h\"\nat = \"192.0.2.10\"\n[[worker]]\nname = \"worker-0\"\nssh = \"u@h\"\nat = \"192.0.2.10\"\n[worker.storage.pools.local]\nfile = \"/var/lib/virtax/pool.img\"\nsize = \"32GiB\"\n[[ingress]]\nname = \"ingress-0\"\nssh = \"u@h\"\nat = \"192.0.2.10\"\naddresses = [\"192.0.2.10\"]\n";
    let spec = ClusterSpec::parse(file).expect("a single node's file");
    let one: BTreeMap<String, String> = ["ctl-0", "worker-0", "ingress-0"]
        .iter()
        .map(|name| ((*name).to_owned(), "machine 5555 boot-e".to_owned()))
        .collect();
    assert!(ingress_beside_worker(&spec, &one).is_empty());
    assert!(
        ingress_beside_worker(&spec, &hosts_by_target(&spec)).is_empty(),
        "nor in the dry run"
    );
}

/// The dry run knows the hosts by the target each node is reached at: an ingress node and a worker reached at one
/// target, beside others elsewhere, are refused there too.
#[test]
fn the_dry_run_refuses_an_ingress_node_reached_at_a_worker_s_target() {
    let beside = with_ingress("ubuntu@10.0.0.1");
    let said = ingress_beside_worker(&beside, &hosts_by_target(&beside));
    assert_eq!(said.len(), 1);
    assert!(said[0].starts_with("ingress node 'ingress-0' and worker 'worker-0' are on one host, the host at ubuntu@10.0.0.1:"), "{}", said[0]);
    let apart = with_ingress("ubuntu@10.0.0.4");
    assert!(ingress_beside_worker(&apart, &hosts_by_target(&apart)).is_empty());
}

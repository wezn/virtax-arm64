//! The firewall's warnings on the hosts of a cluster of several, by each host's nodes' kinds, in each firewall's own
//! words and from the file's own ports and addresses.

use std::collections::BTreeMap;

use crate::firewall::{TUNNEL, dry_run, dry_run_forward_path, needs, warnings};
use crate::spec::ClusterSpec;

const FILE: &str = r#"
[cluster]
[[cluster.ranges]]
name = "ports"
use = "ports"
blocks = ["203.0.113.10/32"]
only = [{ from = 30000, to = 32767 }]

[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.11/32"]

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
[worker.storage.pools.local]
file = "/var/lib/virtax/pool.img"
size = "32GiB"

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.4"
at = "10.0.0.4"
addresses = ["203.0.113.10", "203.0.113.11"]
dns = { address = "203.0.113.11", name = "ns1.cluster.test" }
"#;

const MACHINES: &str = "10.240.0.0/12";
const FIREWALLD: &str =
    "ufw Status: inactive\nforward -P FORWARD ACCEPT\ndocker-user \nfirewalld running\n";
const UFW: &str = "ufw Status: active\nforward -P FORWARD DROP\ndocker-user \nfirewalld \n";
const NONE: &str = "ufw Status: inactive\nforward -P FORWARD ACCEPT\ndocker-user \nfirewalld \n";

fn hosts(of: &[(&str, &str)]) -> BTreeMap<String, String> {
    of.iter()
        .map(|(node, host)| ((*node).to_owned(), format!("machine {host} boot")))
        .collect()
}

fn apart() -> BTreeMap<String, String> {
    hosts(&[("ctl-0", "a"), ("worker-0", "b"), ("ingress-0", "c")])
}

fn file() -> ClusterSpec {
    ClusterSpec::parse(FILE).expect("the file")
}

#[test]
fn each_host_is_told_what_its_firewall_drops_of_its_nodes_by_their_kinds() {
    let spec = file();
    let all = needs(&spec, &apart());
    assert_eq!(
        all.iter()
            .map(|needs| needs.nodes.join(","))
            .collect::<Vec<_>>(),
        ["ctl-0", "worker-0", "ingress-0"]
    );
    let said = |index: usize, firewall: &str| warnings(firewall, &all[index], MACHINES);
    assert_eq!(
        said(0, FIREWALLD),
        [
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, the API's callers and the other nodes; let them: firewall-cmd --permanent --add-port=7400/tcp --add-port=7480/tcp; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.2/32; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.4/32; firewall-cmd --reload"
        ]
    );
    assert_eq!(
        said(1, FIREWALLD),
        [format!(
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, what machines send out and what the other nodes send it; let them: firewall-cmd --permanent --zone=trusted --add-source=10.0.0.1/32; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.4/32; firewall-cmd --permanent --zone=trusted --add-interface={TUNNEL}; firewall-cmd --permanent --zone=trusted --add-source={MACHINES}; firewall-cmd --reload"
        )]
    );
    assert_eq!(
        said(2, FIREWALLD),
        [
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, what reaches the public ports and hosts, and the other nodes; let them: firewall-cmd --permanent --add-port=53/tcp --add-port=80/tcp --add-port=443/tcp --add-port=30000-32767/tcp --add-port=53/udp --add-port=30000-32767/udp; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.1/32; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.2/32; firewall-cmd --reload"
        ]
    );
    let worker = said(1, UFW);
    assert_eq!(
        worker[0],
        format!(
            "ufw is on: with its defaults it drops, with no word, what machines send out and what the other nodes send it; allow them: ufw allow from 10.0.0.1/32; ufw allow from 10.0.0.4/32; ufw route allow in on {TUNNEL}; ufw route allow from {MACHINES}; ufw route allow to {MACHINES}"
        )
    );
    assert!(
        worker[1].starts_with("the host forwards nothing unless a rule lets it")
            && worker[1].contains(&format!("iptables -I FORWARD -s {MACHINES} -j ACCEPT"))
    );
    assert_eq!(
        said(0, UFW).len(),
        1,
        "a control node's host is not told of forwarding"
    );
    assert_eq!(
        said(2, UFW)[0],
        "ufw is on: with its defaults it drops, with no word, what reaches the public ports and hosts, and the other nodes; allow them: ufw allow 53/tcp; ufw allow 80/tcp; ufw allow 443/tcp; ufw allow 30000:32767/tcp; ufw allow 53/udp; ufw allow 30000:32767/udp; ufw allow from 10.0.0.1/32; ufw allow from 10.0.0.2/32"
    );
    for index in 0..3 {
        assert!(said(index, NONE).is_empty(), "no firewall, nothing said");
    }
}

/// A control node beside a worker on one host: the host is told once, of both, and the other is not let in as a
/// node of another host.
#[test]
fn nodes_on_one_host_are_said_together_once() {
    let spec = file();
    let all = needs(
        &spec,
        &hosts(&[("ctl-0", "a"), ("worker-0", "a"), ("ingress-0", "c")]),
    );
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].nodes, ["ctl-0", "worker-0"]);
    assert_eq!(
        all[0].others.iter().cloned().collect::<Vec<_>>(),
        ["10.0.0.4/32"]
    );
    let said = warnings(FIREWALLD, &all[0], MACHINES);
    assert_eq!(said.len(), 1);
    assert!(said[0].contains("the API's callers and the other nodes, what machines send out and what the other nodes send it;"), "{}", said[0]);
    assert!(
        said[0].contains("--add-port=7400/tcp --add-port=7480/tcp;")
            && said[0].contains(&format!("--add-interface={TUNNEL}"))
    );
}

/// The API's own port the file gives is let in beside 7400, and a node the file gives as a name is said as such:
/// its address is not the file's to give.
#[test]
fn the_file_s_own_api_port_is_let_in_and_a_node_at_a_name_is_said() {
    let with = FILE
        .replacen(
            "at = \"10.0.0.1\"\n",
            "at = \"10.0.0.1\"\napi_listen = \"198.51.100.10:8443\"\n",
            1,
        )
        .replacen(
            "at = \"10.0.0.4\"",
            "at = \"ingress.cluster.test\"\nlisten = \"10.0.0.4\"",
            1,
        );
    let spec = ClusterSpec::parse(&with).expect("the file");
    let all = needs(&spec, &apart());
    let said = warnings(FIREWALLD, &all[0], MACHINES);
    assert!(
        said[0].contains("--add-port=7400/tcp --add-port=7480/tcp --add-port=8443/tcp;"),
        "{}",
        said[0]
    );
    assert!(
        said[0].ends_with("firewall-cmd --reload; and the addresses of ingress-0 at ingress.cluster.test, which the file gives as names"),
        "{}",
        said[0]
    );
}

#[test]
fn the_dry_run_says_each_host_s_lines_and_that_it_did_not_look() {
    let said = dry_run(&file());
    assert_eq!(said.len(), 3);
    assert_eq!(
        said[0],
        "  firewall: ubuntu@10.0.0.1 (ctl-0): not looked at in a dry run; a run warns if one drops the API's callers and the other nodes. Should firewalld run there: firewall-cmd --permanent --add-port=7400/tcp --add-port=7480/tcp; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.2/32; firewall-cmd --permanent --zone=trusted --add-source=10.0.0.4/32; firewall-cmd --reload. Should ufw be on: ufw allow 7400/tcp; ufw allow 7480/tcp; ufw allow from 10.0.0.2/32; ufw allow from 10.0.0.4/32"
    );
}

/// A file whose nodes all have one ssh target may be a single node: the dry run gives none of the several hosts'
/// lines for it, which would leave a single node's own network dropped, and says its run gives its own.
#[test]
fn the_dry_run_gives_a_single_node_no_several_hosts_lines() {
    let one = FILE
        .replace("ubuntu@10.0.0.2", "ubuntu@10.0.0.1")
        .replace("ubuntu@10.0.0.4", "ubuntu@10.0.0.1");
    let said = dry_run(&ClusterSpec::parse(&one).expect("the file"));
    assert_eq!(
        said,
        [
            "  firewall: ubuntu@10.0.0.1: not looked at in a dry run; every node is reached at this one target, and a single node's run says its firewall's lines from its own network"
        ]
    );
    assert!(said.iter().all(|line| !line.contains(TUNNEL)
        && !line.contains("firewall-cmd")
        && !line.contains("ufw allow")));
}

/// The dry run says of a worker's host that a FORWARD policy of DROP forwards nothing machines send out, with the
/// lines that let them, from the file's own block of machines' addresses.
#[test]
fn the_dry_run_says_what_a_forward_policy_of_drop_does_to_machines_and_the_lines() {
    let spec = file();
    let machines = crate::firewall::machines(&spec);
    let said = dry_run_forward_path(&spec).expect("a file with a worker");
    assert!(said.contains("iptables FORWARD policy is DROP"), "{said}");
    assert!(
        said.ends_with(&format!(
            "iptables -I DOCKER-USER -s {machines} -j ACCEPT; iptables -I DOCKER-USER -d {machines} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"
        )),
        "{said}"
    );
    let mut none = file();
    none.worker.clear();
    assert_eq!(
        dry_run_forward_path(&none),
        None,
        "no worker, no machines to forward"
    );
}

#[test]
fn a_worker_s_host_whose_rules_let_the_machines_through_is_not_told_of_forwarding() {
    let spec = file();
    let all = needs(&spec, &apart());
    let let_through = format!(
        "ufw Status: inactive\nforward -P FORWARD DROP\nforward -A FORWARD -j DOCKER-USER\ndocker-user -N DOCKER-USER\ndocker-user -A DOCKER-USER -d {MACHINES} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT\ndocker-user -A DOCKER-USER -s {MACHINES} -j ACCEPT\nfirewalld \n"
    );
    assert!(warnings(&let_through, &all[1], MACHINES).is_empty());
    let not_yet = "ufw Status: inactive\nforward -P FORWARD DROP\nforward -A FORWARD -j DOCKER-USER\ndocker-user -N DOCKER-USER\ndocker-user -A DOCKER-USER -j RETURN\nfirewalld \n";
    let said = warnings(not_yet, &all[1], MACHINES);
    assert_eq!(said.len(), 1);
    assert!(
        said[0].contains(&format!(
            "has no rule of the two below's shapes letting {MACHINES} out and back before anything that may drop them), so machines reach nothing outside; let them, in Docker's chain for the host's own rules: iptables -I DOCKER-USER -s {MACHINES} -j ACCEPT"
        )),
        "{}",
        said[0]
    );
}

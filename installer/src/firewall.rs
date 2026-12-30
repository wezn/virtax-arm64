//! A host firewall the installer does not manage, on any host of a cluster: the run looks at it before it goes on
//! and says, as a warning, what it would drop of what the host's nodes need, with the lines that let it through in
//! that firewall's own words, made from the file's own ports and addresses. Nothing of the firewall is changed. A
//! single node's host is said by [`crate::one_host`], from its own network.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;

use crate::one_host::{ingress_own_ports, spans};
use crate::spec::{ClusterSpec, MACHINE_ADDRESSES};

/// The tunnel a worker's machines' packets cross between hosts, by the worker's network's own name for it.
pub(crate) const TUNNEL: &str = "virtax-net-tun";
/// The port a fabric endpoint's speaker answers BGP on, on each of its links.
const BGP: u16 = 179;
/// The port a fabric endpoint's VXLAN takes in.
const VXLAN: u16 = 4789;

/// What the nodes of one host need of its firewall: the ports any caller reaches, the other nodes it takes in, and
/// whether machines' packets cross it.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Needs {
    /// How the host is reached, and its nodes' names.
    pub(crate) ssh: String,
    pub(crate) nodes: Vec<String>,
    pub(crate) tcp: BTreeSet<(u16, u16)>,
    pub(crate) udp: BTreeSet<(u16, u16)>,
    /// The addresses of the nodes on other hosts, each taken in whole: the ports the nodes say to each other on
    /// (7401, 7402, 7403) and the tunnel between workers and ingress nodes.
    pub(crate) others: BTreeSet<String>,
    /// Nodes on other hosts at a name, not an address: the file cannot say what to let in for them.
    pub(crate) named: BTreeSet<String>,
    /// What the firewall drops of them, in words, by the host's nodes' kinds.
    pub(crate) drops: Vec<&'static str>,
    /// A worker is here: machines' packets cross the host.
    pub(crate) forwards: bool,
}

fn address(at: &str) -> Option<Ipv4Addr> {
    at.split('/')
        .next()
        .and_then(|address| address.parse().ok())
}

/// Each host's needs, its nodes told apart by the host each one is on, as preflight read it (`hosts`, by node name);
/// a node whose host said nothing is a host of its own.
pub(crate) fn needs(spec: &ClusterSpec, hosts: &BTreeMap<String, String>) -> Vec<Needs> {
    let mut nodes: Vec<(&str, &str, &str, String)> = Vec::new();
    for node in &spec.control {
        nodes.push(("control", &node.name, &node.ssh, node.at.clone()));
    }
    for node in &spec.worker {
        nodes.push(("worker", &node.name, &node.ssh, node.at.to_string()));
    }
    for node in &spec.ingress {
        nodes.push(("ingress", &node.name, &node.ssh, node.at.clone()));
    }
    let host_of = |name: &str, ssh: &str| {
        hosts
            .get(name)
            .cloned()
            .unwrap_or_else(|| format!("ssh {ssh}"))
    };
    let mut by_host: BTreeMap<String, Needs> = BTreeMap::new();
    let mut order = Vec::new();
    for (kind, name, ssh, _) in &nodes {
        let host = host_of(name, ssh);
        if !by_host.contains_key(&host) {
            order.push(host.clone());
        }
        let needs = by_host.entry(host.clone()).or_insert_with(|| Needs {
            ssh: (*ssh).to_owned(),
            ..Needs::default()
        });
        needs.nodes.push((*name).to_owned());
        for (other_kind, other, other_ssh, at) in &nodes {
            let _ = other_kind;
            if host_of(other, other_ssh) == host {
                continue;
            }
            match address(at) {
                Some(address) => needs.others.insert(format!("{address}/32")),
                None => needs.named.insert(format!("{other} at {at}")),
            };
        }
        let mut drop = |what: &'static str| {
            if !needs.drops.contains(&what) {
                needs.drops.push(what);
            }
        };
        match *kind {
            "control" => {
                drop("the API's callers and the other nodes");
                let node = spec
                    .control
                    .iter()
                    .find(|node| node.name == *name)
                    .expect("a control node");
                if let Ok(api) = node.api_listen_addr() {
                    needs.tcp.insert((api.port(), api.port()));
                }
                needs
                    .tcp
                    .insert((virtax_control_api::PORT, virtax_control_api::PORT));
                if let Ok(console) = node.console_listen_addr() {
                    needs.tcp.insert((console.port(), console.port()));
                }
            }
            "worker" => {
                drop("what machines send out and what the other nodes send it");
                needs.forwards = true;
                let node = spec
                    .worker
                    .iter()
                    .find(|node| node.name == *name)
                    .expect("a worker");
                if node.evpn.is_some() {
                    needs.tcp.insert((BGP, BGP));
                    needs.udp.insert((VXLAN, VXLAN));
                }
            }
            _ => {
                drop("what reaches the public ports and hosts, and the other nodes");
                let node = spec
                    .ingress
                    .iter()
                    .find(|node| node.name == *name)
                    .expect("an ingress node");
                for public in node.addresses.iter().filter_map(|at| address(at)) {
                    for span in spans(spec, public) {
                        needs.tcp.insert(span);
                        needs.udp.insert(span);
                    }
                    for (port, protocol, _) in ingress_own_ports(spec, public) {
                        match protocol {
                            "udp" => needs.udp.insert((port, port)),
                            _ => needs.tcp.insert((port, port)),
                        };
                    }
                }
            }
        }
    }
    order
        .into_iter()
        .filter_map(|host| by_host.remove(&host))
        .collect()
}

fn span(span: &(u16, u16), between: char) -> String {
    match span.0 == span.1 {
        true => span.0.to_string(),
        false => format!("{}{between}{}", span.0, span.1),
    }
}

/// firewalld's lines that let the host's nodes' traffic through.
pub(crate) fn firewalld_lines(needs: &Needs, machines: &str) -> Vec<String> {
    let mut ports: Vec<String> = needs
        .tcp
        .iter()
        .map(|s| format!("--add-port={}/tcp", span(s, '-')))
        .collect();
    ports.extend(
        needs
            .udp
            .iter()
            .map(|s| format!("--add-port={}/udp", span(s, '-'))),
    );
    let mut lines = Vec::new();
    if !ports.is_empty() {
        lines.push(format!("firewall-cmd --permanent {}", ports.join(" ")));
    }
    for other in &needs.others {
        lines.push(format!(
            "firewall-cmd --permanent --zone=trusted --add-source={other}"
        ));
    }
    if needs.forwards {
        lines.push(format!(
            "firewall-cmd --permanent --zone=trusted --add-interface={TUNNEL}"
        ));
        lines.push(format!(
            "firewall-cmd --permanent --zone=trusted --add-source={machines}"
        ));
    }
    lines.push("firewall-cmd --reload".to_owned());
    lines
}

/// ufw's lines that let the host's nodes' traffic through.
pub(crate) fn ufw_lines(needs: &Needs, machines: &str) -> Vec<String> {
    let mut lines: Vec<String> = needs
        .tcp
        .iter()
        .map(|s| format!("ufw allow {}/tcp", span(s, ':')))
        .collect();
    lines.extend(
        needs
            .udp
            .iter()
            .map(|s| format!("ufw allow {}/udp", span(s, ':'))),
    );
    for other in &needs.others {
        lines.push(format!("ufw allow from {other}"));
    }
    if needs.forwards {
        lines.extend([
            format!("ufw route allow in on {TUNNEL}"),
            format!("ufw route allow from {machines}"),
            format!("ufw route allow to {machines}"),
        ]);
    }
    lines
}

fn named(needs: &Needs) -> String {
    match needs.named.is_empty() {
        true => String::new(),
        false => format!(
            "; and the addresses of {}, which the file gives as names",
            needs.named.iter().cloned().collect::<Vec<_>>().join(", ")
        ),
    }
}

/// What the host's firewalls, as [`crate::one_host::FIREWALL_LOOK`] said them, would drop of what its nodes need, in
/// words, each with the lines that let it through: warnings, never a refusal.
pub(crate) fn warnings(said: &str, needs: &Needs, machines: &str) -> Vec<String> {
    let line = |key: &str| {
        said.lines()
            .find_map(|line| line.strip_prefix(&format!("{key} ")))
            .unwrap_or("")
            .trim()
            .to_owned()
    };
    let drops = needs.drops.join(", ");
    let mut warnings = Vec::new();
    if line("ufw") == "Status: active" {
        warnings.push(format!(
            "ufw is on: with its defaults it drops, with no word, {drops}; allow them: {}{}",
            ufw_lines(needs, machines).join("; "),
            named(needs)
        ));
    }
    if line("firewalld") == "running" {
        warnings.push(format!(
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, {drops}; let them: {}{}",
            firewalld_lines(needs, machines).join("; "),
            named(needs)
        ));
    }
    if needs.forwards
        && let Some((chain, whose)) = crate::one_host::forward_dropping(said, machines)
    {
        warnings.push(format!(
            "the host forwards nothing unless a rule lets it (iptables' FORWARD policy is DROP, as Docker or ufw sets it, and FORWARD, or the DOCKER-USER it jumps to, has no rule of the two below's shapes letting {machines} out and back before anything that may drop them), so machines reach nothing outside; let them, in {whose}: iptables -I {chain} -s {machines} -j ACCEPT; iptables -I {chain} -d {machines} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT. Rules added so are gone at the host's next start unless kept (iptables-persistent, or the firewall's own files)"
        ));
    }
    warnings
}

/// The machines' block the file gives, or the default.
pub(crate) fn machines(spec: &ClusterSpec) -> &str {
    spec.cluster
        .addresses
        .as_deref()
        .unwrap_or(MACHINE_ADDRESSES)
}

/// Looks at each host's firewalls and says what they would drop, with what to add; a host whose firewalls cannot be
/// read is said so, and the run goes on.
pub(crate) async fn look(spec: &ClusterSpec, hosts: &BTreeMap<String, String>) {
    let machines = machines(spec);
    for needs in needs(spec, hosts) {
        match crate::ssh::run(&needs.ssh, crate::one_host::FIREWALL_LOOK).await {
            Ok(said) => {
                for warning in warnings(&said.stdout, &needs, machines) {
                    println!(
                        "  warning: {} ({}): {warning}",
                        needs.ssh,
                        needs.nodes.join(", ")
                    );
                }
            }
            Err(error) => println!(
                "  warning: {} ({}): its firewalls could not be read ({error:#}); if one runs there, let through what its nodes need",
                needs.ssh,
                needs.nodes.join(", ")
            ),
        }
    }
}

/// What the dry run says of a worker's host's forward path, when the file has a worker: a host that forwards is left
/// as it is, and one whose iptables FORWARD policy drops (as Docker and ufw leave it) forwards nothing of the
/// machines' until a rule lets it, which the run warns of and the worker says in its log.
pub(crate) fn dry_run_forward_path(spec: &ClusterSpec) -> Option<String> {
    let machines = machines(spec);
    (!spec.worker.is_empty()).then(|| {
        format!(
            "  forward path: not looked at in a dry run; a worker's host whose iptables FORWARD policy is DROP (as Docker or ufw leaves it) forwards nothing machines send out until a rule lets it, which the run warns of and the worker says in its log; the lines, in DOCKER-USER where Docker is (else FORWARD): iptables -I DOCKER-USER -s {machines} -j ACCEPT; iptables -I DOCKER-USER -d {machines} -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"
        )
    })
}

/// What the dry run says of each host's firewall: it is not looked at, and the lines each firewall would need. A file
/// whose nodes all have one ssh target may be a single node, whose firewall's lines come from its own network: none
/// of these is said for it, only that its run says them.
pub(crate) fn dry_run(spec: &ClusterSpec) -> Vec<String> {
    let machines = machines(spec);
    let targets: BTreeSet<&str> = spec
        .control
        .iter()
        .map(|node| node.ssh.as_str())
        .chain(spec.worker.iter().map(|node| node.ssh.as_str()))
        .chain(spec.ingress.iter().map(|node| node.ssh.as_str()))
        .collect();
    if targets.len() == 1 {
        return vec![format!(
            "  firewall: {}: not looked at in a dry run; every node is reached at this one target, and a single node's run says its firewall's lines from its own network",
            targets.first().copied().unwrap_or_default()
        )];
    }
    needs(spec, &BTreeMap::new())
        .into_iter()
        .map(|needs| {
            format!(
                "  firewall: {} ({}): not looked at in a dry run; a run warns if one drops {}. Should firewalld run there: {}. Should ufw be on: {}{}",
                needs.ssh,
                needs.nodes.join(", "),
                needs.drops.join(", "),
                firewalld_lines(&needs, machines).join("; "),
                ufw_lines(&needs, machines).join("; "),
                named(&needs)
            )
        })
        .collect()
}

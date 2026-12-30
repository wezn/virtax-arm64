use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use virtax_cluster::proto::{Member, Membership};
use virtax_fabric_endpoint::Endpoint;

use crate::control_api::{ControlSession, DrainFor, MemberKind, member_name_and_kind};
use crate::render::{
    RenderedCluster, RenderedControl, RenderedIngress, RenderedWorker, render_all,
};
use crate::spec::ClusterSpec;
use crate::ssh::{self, shell_quote};
use crate::state::ClusterState;

const INSTALL_NODE_SCRIPT: &str = include_str!("../node/install-node.sh");
const WORKER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a joined ingress node is given for the cluster to record its
/// holds: it reports every 10 s, and its first report after the join takes them.
const INGRESS_HOLDS_WITHIN: Duration = Duration::from_secs(60);

/// An ingress node's ready line: ready, and, when another node holds one of
/// its addresses (an address has one holder, the first), without it.
pub(crate) fn ingress_ready_said(name: &str, holds: &crate::control_api::Holds) -> String {
    if holds.another.is_empty() {
        return format!("ingress '{name}' is healthy and ready");
    }
    let without: Vec<String> = holds
        .another
        .iter()
        .map(|(address, by)| format!("{address} (held by '{by}')"))
        .collect();
    format!(
        "ingress '{name}' is healthy and ready, without {}",
        without.join(", ")
    )
}
/// How far apart two looks at a drained worker must both find it holding
/// nothing of any machine before it is changed.
const HOLDS_APART: Duration = Duration::from_secs(5);
const HOLDS_POLL: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
pub(crate) struct ReleaseManifest {
    pub(crate) version: String,
    #[allow(dead_code)]
    guest_library: String,
    /// The keys of the cluster's configuration the release's nodes know that
    /// a node of an older release refuses.
    #[serde(default)]
    knows: Vec<String>,
    /// The release's package of the host module's source, which every
    /// worker gets its module from; none before releases carried one.
    #[serde(default)]
    host_module_deb: Option<String>,
    /// The GNU C library the release's programs need at the least: the highest version any of them requires of
    /// it, weak requirements left out; none before releases said it, and then nothing is asked of the host's.
    #[serde(default)]
    pub(crate) glibc: Option<String>,
    /// What the release carries for each architecture, by the word the spec gives it; none before releases carried
    /// more than x86-64's, which the fields above then say.
    #[serde(default)]
    architectures: Option<BTreeMap<String, Carried>>,
    /// The rules the release's build applies, as its built program says
    /// them; none before releases said it, taken as from the first rules to
    /// rules not known.
    #[serde(default)]
    pub(crate) applies: Option<crate::failure::Applies>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Carried {
    #[serde(default)]
    glibc: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Architecture {
    X86_64,
    Arm64,
}

impl Architecture {
    fn parse(word: &str) -> Option<Self> {
        match word {
            "x86-64" => Some(Self::X86_64),
            "arm64" => Some(Self::Arm64),
            _ => None,
        }
    }

    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::X86_64 => "x86-64",
            Self::Arm64 => "arm64",
        }
    }

    pub(crate) const fn machine(self) -> &'static str {
        match self {
            Self::X86_64 => "x86_64",
            Self::Arm64 => "aarch64",
        }
    }
}

impl ReleaseManifest {
    /// Each architecture the release carries, with the C library its programs need there.
    pub(crate) fn carried(&self) -> Vec<(Architecture, Option<&str>)> {
        match &self.architectures {
            None => vec![(Architecture::X86_64, self.glibc.as_deref())],
            Some(each) => {
                let mut carried: Vec<_> = each
                    .iter()
                    .filter_map(|(word, carried)| {
                        Architecture::parse(word)
                            .map(|architecture| (architecture, carried.glibc.as_deref()))
                    })
                    .collect();
                carried.sort_by_key(|(architecture, _)| *architecture);
                carried
            }
        }
    }
}

/// The key of a range that says how the answers to its public ports leave.
pub(crate) const ANSWERS: &str = "ranges.answers";

/// The key of a range that caps the largest TCP segment callers offer.
pub(crate) const LARGEST_SEGMENT: &str = "ranges.largest_segment";

/// The key that says how long the leader waits before it raises the rules.
pub(crate) const RAISE_AFTER: &str = "common.raise_after";

/// The key that says whether the cluster sends its usage reports.
pub(crate) const USAGE_REPORTS: &str = "common.usage_reports";

/// The key of every node's configuration that lets a registry's token endpoint be on any host.
pub(crate) const REGISTRY_TOKEN_HOSTS: &str = "common.registry_token_hosts";

/// The key of a worker's configuration that gives its host's endpoint in a fabric.
pub(crate) const OWN_EVPN: &str = "own.evpn";

/// The key of a control node's configuration that names what of a fabric no network may name.
pub(crate) const RESERVED: &str = "common.reserved";

/// The key a release's control node must know before a control node's own part is given `api_listen`.
pub(crate) const OWN_API_LISTEN: &str = "own.api_listen";

/// A key of the cluster file that a node of an older release refuses: how the
/// manifest's `knows` names it, what the cluster file sets, and the key as a
/// person leaves it out.
pub(crate) struct Strict {
    pub(crate) knows: &'static str,
    pub(crate) sets: &'static str,
    pub(crate) key: &'static str,
}

/// The keys of the cluster file that a node of an older release refuses, of
/// those this cluster file sets.
pub(crate) fn strict_keys(spec: &ClusterSpec) -> Vec<Strict> {
    let mut keys = Vec::new();
    if sets_answers(spec) {
        keys.push(Strict {
            knows: ANSWERS,
            sets: "cluster.ranges sets answers",
            key: "answers",
        });
    }
    if spec
        .cluster
        .ranges
        .iter()
        .any(|range| range.get("largest_segment").is_some())
    {
        keys.push(Strict {
            knows: LARGEST_SEGMENT,
            sets: "cluster.ranges sets largest_segment",
            key: "largest_segment",
        });
    }
    if spec.cluster.raise_after.is_some() {
        keys.push(Strict {
            knows: RAISE_AFTER,
            sets: "cluster sets raise_after",
            key: "raise_after",
        });
    }
    if spec.cluster.usage_reports.is_some() {
        keys.push(Strict {
            knows: USAGE_REPORTS,
            sets: "cluster sets usage_reports",
            key: "usage_reports",
        });
    }
    if spec.cluster.registry_token_hosts == Some(crate::spec::RegistryTokenHosts::Any) {
        keys.push(Strict {
            knows: REGISTRY_TOKEN_HOSTS,
            sets: "cluster sets registry_token_hosts = \"any\"",
            key: "registry_token_hosts",
        });
    }
    if spec.worker.iter().any(|node| node.evpn.is_some()) {
        keys.push(Strict {
            knows: OWN_EVPN,
            sets: "a worker sets evpn",
            key: "evpn",
        });
    }
    if spec
        .cluster
        .evpn
        .as_ref()
        .is_some_and(|evpn| evpn.reserved.is_some())
    {
        keys.push(Strict {
            knows: RESERVED,
            sets: "cluster.evpn sets reserved",
            key: "reserved",
        });
    }
    if spec.control.iter().any(|node| node.api_listen.is_some()) {
        keys.push(Strict {
            knows: OWN_API_LISTEN,
            sets: "a control node sets api_listen",
            key: "api_listen",
        });
    }
    keys
}

impl ReleaseManifest {
    pub(crate) fn knows(&self, key: &str) -> bool {
        self.knows.iter().any(|known| known == key)
    }
}

/// The worker host's check that it has the card the file names as its way to the outside: refused, before anything on
/// any host is changed, with the cards the host has (its own and virtax's left out) and the one its own traffic leaves
/// by. A card's other name (an altname) is refused with its own name, the one the worker's rules match it by. The
/// cards are read under `$sysnet` (the host's /sys/class/net unless a test gives another).
pub(crate) fn outside_check(name: &str, outside: &str) -> String {
    format!(
        r#"outside={outside}
worker={name}
net=${{sysnet:-/sys/class/net}}
if [ ! -e "$net/$outside" ]; then
    own=$(ip -o link show dev "$outside" 2>/dev/null | awk -F': ' 'NF > 2 {{ sub(/@.*/, "", $2); print $2; exit }}')
    if [ -n "$own" ]; then
        echo "worker '$worker' says outside = \"$outside\", another name of the card $own: write $own, the name the worker's rules match the card by" >&2
        exit 1
    fi
    cards=$(ls "$net" | grep -vxE 'lo|virtax-.*|vx-.*' | paste -sd, - | sed 's/,/, /g')
    leaves=$(ip -4 route show default 2>/dev/null | awk '{{for (i = 1; i < NF; i++) if ($i == "dev") {{ print $(i + 1); exit }}}}')
    echo "worker '$worker' says outside = \"$outside\", and the host has no such card: it has ${{cards:-none}}; its own traffic leaves by ${{leaves:-no card (it has no default route)}}" >&2
    exit 1
fi
"#,
        outside = shell_quote(outside),
        name = shell_quote(name),
    )
}

/// The worker's refusal of a file to put memory away in that is on a file system that keeps its files in memory
/// (tmpfs, ramfs), as the worker refuses it at its start: that of the nearest directory of the file's path that is
/// there, before anything of the host is changed. Its pages would never leave memory, and the module would wait for
/// room that never comes. The walk and the look are root's (sudo -n), as the worker's are, so that a directory only
/// root may enter hides nothing; a file system that cannot be told is refused too. `file` is absolute (the spec's
/// check).
pub(crate) fn put_away_check(name: &str, file: &str) -> String {
    format!(
        r#"file={file}
worker={name}
dir=$(sudo -n sh -c 'dir=$(dirname "$1"); while [ ! -d "$dir" ]; do dir=$(dirname "$dir"); done; printf "%s\n" "$dir"' sh "$file") || dir=
kind=
[ -z "$dir" ] || kind=$(sudo -n stat -f -c %T "$dir" 2>/dev/null) || kind=
case "$kind" in
"")
    echo "worker '$worker' puts memory away in $file, and the file system it would be on cannot be told (stat -f of ${{dir:-the nearest directory of its path}}, as root, said nothing): it must be on the worker's disk, which this check could not see" >&2
    exit 1
    ;;
tmpfs | ramfs)
    echo "worker '$worker' puts memory away in $file, which is on $kind ($dir), a file system that keeps its files in memory: nothing put away into it would ever leave memory, so a machine would stand still for room; it must be on the worker's disk" >&2
    exit 1
    ;;
esac
"#,
        file = shell_quote(file),
        name = shell_quote(name),
    )
}

/// The worker's check that its kernel has what a worker uses of it
/// (install-node.sh's own `worker_drivers`, with what an endpoint in a fabric
/// adds when `fabric` and what a single node's host adds when `single`) and that the host module can be built on it from the
/// release's package, the one way a worker gets its module (its own
/// `module_buildable`), both said at once; or, for a release that carries no
/// package, its refusal: this installer installs no module built ahead of time.
pub(crate) fn kernel_check(version: &str, package: bool, fabric: bool, single: bool) -> String {
    let version = shell_quote(version);
    if !package {
        return format!(
            r#"version={version}
echo "release $version carries no package of the host module's source, and this installer installs the module only from that package: install release $version with its own virtax-install" >&2
exit 1
"#
        );
    }
    let functions = [
        "apt_has",
        "archive_unanswered",
        "dnf_has",
        "dnf_headers",
        "kernel_new_enough",
        "module_buildable",
        "module_buildable_rpm",
        "no_side_upgrade",
        "packaging",
        "side_upgrades",
        "version_at_least",
        "drivers_lacked",
        "worker_drivers",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    let fabric = if fabric { "1" } else { "" };
    let single = if single { "1" } else { "" };
    format!(
        r#"running=$(uname -r)
version={version}
{functions}lacks=0
worker_drivers "$running" {fabric:?} {single:?} || lacks=1
module_buildable "$running" || lacks=1
[ "$lacks" -eq 0 ] || exit 1
"#
    )
}

/// An ingress node's check that its kernel has what the cluster's own network
/// needs on its host (install-node.sh's own `ingress_drivers`): the node joins
/// that network at its start, with or without an edge card.
pub(crate) fn ingress_kernel_check(edge: bool) -> String {
    let functions = ["drivers_lacked", "ingress_drivers"]
        .iter()
        .map(|name| install_node_function(name).unwrap_or_default())
        .collect::<String>();
    let edge = if edge { "1" } else { "" };
    format!("{functions}ingress_drivers \"$(uname -r)\" {edge:?} || exit 1\n")
}

/// A single node's worker's check that its kernel has what a single node's
/// host adds to a worker's drivers (install-node.sh's own `worker_drivers`,
/// with the single node's flag): preflight asks each worker before it knows
/// that every node is on one host, so it is asked again once it does.
pub(crate) fn single_node_drivers_check() -> String {
    let functions = ["drivers_lacked", "worker_drivers"]
        .iter()
        .map(|name| install_node_function(name).unwrap_or_default())
        .collect::<String>();
    format!("{functions}worker_drivers \"$(uname -r)\" \"\" \"1\" || exit 1\n")
}

/// Asks a single node's host for the drivers a single node's worker needs,
/// before anything is marked or written: one it lacks refuses the run in
/// preflight's words.
async fn single_node_drivers(spec: &ClusterSpec) -> Result<()> {
    let Some(worker) = spec.worker.first() else {
        return Ok(());
    };
    let script = format!("set -eu\n{}", single_node_drivers_check());
    let asked = ssh::run_stdin(&worker.ssh, "sh -s", script.as_bytes())
        .await
        .with_context(|| {
            format!(
                "preflight failed on node '{}' ({})",
                worker.name, worker.ssh
            )
        });
    match asked {
        Ok(_) => Ok(()),
        Err(error) => preflight_refusal(vec![format!("{error:#}")]),
    }
}

/// install-node.sh's own function `name`, as it stands in the script.
pub(crate) fn install_node_function(name: &str) -> Option<&'static str> {
    let start = INSTALL_NODE_SCRIPT.find(&format!("\n{name}() {{"))? + 1;
    let end = start + INSTALL_NODE_SCRIPT[start..].find("\n}\n")? + 3;
    Some(&INSTALL_NODE_SCRIPT[start..end])
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ProbeResult {
    /// Reasons requiring a restart/reload (and therefore a worker drain first).
    pub(crate) drain_reasons: Vec<String>,
    /// Reasons requiring only starting inactive services or mounting prerequisites.
    pub(crate) start_reasons: Vec<String>,
}

impl ProbeResult {
    pub(crate) fn is_up_to_date(&self) -> bool {
        self.drain_reasons.is_empty() && self.start_reasons.is_empty()
    }

    pub(crate) fn needs_drain(&self) -> bool {
        !self.drain_reasons.is_empty()
    }

    pub(crate) fn summary(&self) -> String {
        self.drain_reasons
            .iter()
            .chain(&self.start_reasons)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReconcilePlan {
    pub(crate) workers_to_add: Vec<String>,
    pub(crate) workers_existing: Vec<String>,
    pub(crate) workers_to_remove: Vec<String>,
    pub(crate) ingress_to_add: Vec<String>,
    pub(crate) ingress_existing: Vec<String>,
    pub(crate) ingress_to_remove: Vec<String>,
}

pub(crate) fn plan_reconcile(spec: &ClusterSpec, members: &[Member]) -> ReconcilePlan {
    let mut member_workers = BTreeSet::new();
    let mut member_ingress = BTreeSet::new();
    for member in members {
        match member_name_and_kind(member) {
            Some((name, MemberKind::Worker)) => {
                member_workers.insert(name);
            }
            Some((name, MemberKind::Ingress)) => {
                member_ingress.insert(name);
            }
            None => {}
        }
    }

    let mut plan = ReconcilePlan::default();

    let mut spec_workers = BTreeSet::new();
    for node in &spec.worker {
        spec_workers.insert(node.name.as_str());
        if member_workers.contains(node.name.as_str()) {
            plan.workers_existing.push(node.name.clone());
        } else {
            plan.workers_to_add.push(node.name.clone());
        }
    }
    for existing in &member_workers {
        if !spec_workers.contains(existing) {
            plan.workers_to_remove.push((*existing).to_owned());
        }
    }

    let mut spec_ingress = BTreeSet::new();
    for node in &spec.ingress {
        spec_ingress.insert(node.name.as_str());
        if member_ingress.contains(node.name.as_str()) {
            plan.ingress_existing.push(node.name.clone());
        } else {
            plan.ingress_to_add.push(node.name.clone());
        }
    }
    for existing in &member_ingress {
        if !spec_ingress.contains(existing) {
            plan.ingress_to_remove.push((*existing).to_owned());
        }
    }

    plan
}

pub async fn run(
    cluster_path: &Path,
    state_dir: Option<&Path>,
    dry_run: bool,
    drain_timeout: Duration,
    license: Option<&str>,
    let_go: &[String],
) -> Result<()> {
    let source = crate::spec::ClusterSource::of(cluster_path);
    let mut spec = ClusterSpec::load(&source)?;
    let state_path = match state_dir {
        Some(path) => path.to_path_buf(),
        None => default_state_dir(&source),
    };
    println!(
        "virtax-install: the cluster file is {source}, and its state is in {}",
        state_path.display()
    );
    for warning in spec.example_name_warnings() {
        println!("virtax-install: warning: {warning}");
    }

    let need_default_ca = spec.cluster.issuers.is_empty();
    let mut state = ClusterState::load_or_init(&state_path, need_default_ca)?;
    let mut rendered = render_all(&spec, &state)?;
    if let Some(text) = license {
        virtax_license::read_for_any_cluster(text)
            .map_err(|why| crate::failure::Failure::NotTaken { why })?;
    }

    if dry_run {
        preflight_refusal(ingress_beside_worker(&spec, &hosts_by_target(&spec)))?;
        preflight_refusal(ingress_outside_ranges(&spec))?;
        if let crate::issuer::Judged::Refused(why) = crate::issuer::judged(&spec, &[]) {
            println!(
                "virtax-install: {why} (a dry run does not look at the control nodes: the run refuses it, unless a control node runs with this issuer already, where it warns)"
            );
        }
        for (node, name) in crate::spec::named_nodes(&spec) {
            println!(
                "virtax-install: node '{node}' is at a name, {name}: a dry run does not resolve it, so whether the machines' block {} holds its address is the run's to find",
                crate::spec::machines_block(&spec).2
            );
        }
        for pool in shared_namespaces(&spec).keys() {
            println!(
                "virtax-install: {}; a run asks a running cluster for it",
                not_yet_known(pool)
            );
        }
        if hosts_by_target(&spec)
            .values()
            .collect::<BTreeSet<_>>()
            .len()
            > 1
        {
            preflight_refusal(single_node_stays(&spec, &[], state.was_single_node()))?;
        }
        one_target_address(&spec)?;
        print_dry_run(&spec, &state, &rendered);
        println!(
            "virtax-install: a dry run reaches no host: the hosts were not looked at, nor whether each service runs its file's program, and the cluster's rules were not asked, so whether the release can follow them is not known"
        );
        return Ok(());
    }

    let base_url = spec.release.url.trim_end_matches('/').to_owned();
    let base_url = base_url.as_str();
    let manifest = fetch_manifest(base_url, &spec.release.version).await?;
    println!(
        "virtax-install: target release {} (the host module built on each worker from {})",
        manifest.version,
        manifest
            .host_module_deb
            .as_deref()
            .unwrap_or("no package: this installer refuses its workers")
    );

    let mut resolved = Vec::new();
    for (node, name) in crate::spec::named_nodes(&spec) {
        let found: Vec<Ipv4Addr> =
            match tokio::time::timeout(NAME_LOOKUP, tokio::net::lookup_host((name.as_str(), 0)))
                .await
            {
                Ok(Ok(found)) => found
                    .filter_map(|address| match address.ip() {
                        std::net::IpAddr::V4(address) => Some(address),
                        std::net::IpAddr::V6(_) => None,
                    })
                    .collect(),
                _ => Vec::new(),
            };
        if found.is_empty() {
            println!(
                "virtax-install: node '{node}' is at {name}: not resolved here, so whether the machines' block holds it is not judged"
            );
        }
        resolved.extend(
            found
                .into_iter()
                .map(|address| (node.clone(), name.clone(), address)),
        );
    }
    crate::spec::check_machines_block(&spec, &resolved)?;
    let Preflown {
        changes: changes_a_running_cluster,
        hosts,
        ours,
        single,
    } = preflight(&spec, &manifest, &state, base_url).await?;
    preflight_refusal(
        pool_room_asked(&spec, async {
            let key = state.api_key.as_deref()?;
            let session = match tokio::time::timeout(
                LEADER_FOR_THE_CHECK,
                ControlSession::connect_leader(&spec.control, key),
            )
            .await
            {
                Ok(Ok(session)) => session,
                Ok(Err(error)) => return Some(Err(error)),
                Err(_) => {
                    return Some(Err(anyhow::anyhow!(
                        "no leader answered within {} s",
                        LEADER_FOR_THE_CHECK.as_secs()
                    )));
                }
            };
            let answer = session.pool().await;
            session.close().await;
            Some(answer)
        })
        .await,
    )?;
    let one = crate::one_host::look(&spec, &hosts).await?;
    if one.is_some() {
        single_node_drivers(&spec).await?;
    }
    if one.is_none() {
        let mut marked = state.was_single_node();
        if stale_single_node_mark(marked, &ours, &single) {
            state.unmark_single_node()?;
            marked = false;
            println!(
                "virtax-install: the state says a single node, but no host of this file runs its keys or holds a single node's network: the mark is stale (an install that never finished, or a single node taken off by hand), and is taken off"
            );
        }
        preflight_refusal(single_node_stays(&spec, &single, marked))?;
    }
    if let Some(one) = one {
        state.mark_single_node()?;
        crate::one_host::place(&mut spec, one)?;
        spec.validate()?;
        rendered = render_all(&spec, &state)?;
        println!(
            "virtax-install: every node is on one host, a single node: each takes an address of its own from {} (worker {}, ingress {}, control {}); the API is reached at {}",
            one.range,
            one.worker(),
            one.ingress(),
            one.control(),
            spec.control
                .first()
                .and_then(|node| node.api_listen)
                .map(|at| at.to_string())
                .unwrap_or_default()
        );
    } else {
        crate::firewall::look(&spec, &hosts).await;
    }
    let changes_a_running_cluster =
        first_run_or_lost_key(&spec, &mut state, changes_a_running_cluster, &ours).await?;
    let agreed = rules_followed(&spec, &manifest, &state, changes_a_running_cluster).await?;
    only_members_hold(&spec, &manifest, &state, agreed, let_go).await?;
    somewhere_to_move(&spec, &rendered, &manifest.version, &state).await?;

    single_node_files(&spec).await?;
    install_controls(&spec, &rendered, base_url, &manifest.version).await?;
    ensure_operator_key(&spec, &mut state).await?;

    let api_key = state
        .api_key
        .as_deref()
        .context("operator API key was not initialized")?;

    let session = ControlSession::connect_leader(&spec.control, api_key)
        .await?
        .applying(manifest.applies);
    println!(
        "virtax-install: connected to control plane leader {}",
        session.leader_name()
    );

    let mut ended = None;
    if let Some(text) = license {
        match session.install_license(text).await? {
            Ok(installed) => println!(
                "virtax-install: installed the license of {} ({})",
                installed.licensee, installed.state
            ),
            Err(failure) => ended = Some(failure),
        }
    }

    let initial_nodes = session.nodes().await?;
    let plan = plan_reconcile(&spec, &initial_nodes.members);

    reconcile_workers(
        &spec,
        &rendered,
        &plan,
        base_url,
        &manifest.version,
        &session,
        drain_timeout,
    )
    .await?;
    reconcile_ingress(
        &spec,
        &rendered,
        &plan,
        base_url,
        &manifest.version,
        &session,
    )
    .await?;

    let nodes = session.nodes().await?;
    session.close().await;

    print_summary(&spec, &state, &manifest, nodes.members.len());
    match ended {
        Some(failure) => Err(failure.into()),
        None => Ok(()),
    }
}

/// The state's directory when `--state` names none: beside the file, or, for a file from standard input, which is
/// beside nothing, in the directory the installer was run in.
pub(crate) fn default_state_dir(source: &crate::spec::ClusterSource) -> PathBuf {
    let beside = match source {
        crate::spec::ClusterSource::File(path) => path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new(".")),
        crate::spec::ClusterSource::Stdin => Path::new("."),
    };
    beside.join(".virtax-state")
}

async fn fetch_manifest(base_url: &str, requested_version: &str) -> Result<ReleaseManifest> {
    let client = reqwest::Client::new();
    let version = if requested_version == "latest" {
        let url = format!("{base_url}/releases/latest");
        let text = client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("failed to fetch {url}"))?
            .error_for_status()
            .with_context(|| format!("unexpected HTTP status fetching {url}"))?
            .text()
            .await
            .with_context(|| format!("failed to read {url}"))?;
        let trimmed = text.trim();
        if trimmed.is_empty() {
            bail!("{url} returned an empty version");
        }
        trimmed.to_owned()
    } else {
        requested_version.to_owned()
    };

    let manifest_url = format!("{base_url}/releases/{version}/manifest.json");
    let manifest: ReleaseManifest = client
        .get(&manifest_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("unexpected HTTP status fetching {manifest_url}"))?
        .json()
        .await
        .with_context(|| format!("failed to parse {manifest_url}"))?;

    if manifest.version != version {
        bail!(
            "manifest version mismatch at {manifest_url}: expected {version:?}, got {:?}",
            manifest.version
        );
    }
    Ok(manifest)
}

/// Whether the cluster file has a range say how the answers to its public
/// ports leave.
pub(crate) fn sets_answers(spec: &ClusterSpec) -> bool {
    spec.cluster
        .ranges
        .iter()
        .any(|range| range.get("answers").is_some())
}

/// Why a release that does not say it knows a key the cluster file sets is
/// refused.
pub(crate) fn unknown_to(strict: &Strict, version: &str) -> String {
    format!(
        "{sets}, and release {version} does not say it knows the key: a node reads its \
         configuration strictly and does not start with a key it does not know; install a release \
         that knows it, or leave {key} out",
        sets = strict.sets,
        key = strict.key,
    )
}

/// The manifests of the releases some node runs other than the one installed, as each was read: what each says it
/// knows (`knows`), or why it could not be read.
pub(crate) type Known = BTreeMap<String, std::result::Result<ReleaseManifest, String>>;

/// A node the preflight looked at: its name, how it is reached, and the release its install recorded, if any.
pub(crate) type Running = (String, String, Option<String>);

/// The refusal of each node that runs a release other than `version` whose own manifest does not list a strict key
/// the cluster file sets, in the words the preflight has always said it with. A release that lists every key it is
/// set, a dated build newer than a key's first release among them, is not refused for being older; one whose manifest
/// could not be read is refused as before.
pub(crate) fn strict_refusals(
    strict: &[Strict],
    running: &[Running],
    version: &str,
    known: &Known,
) -> Vec<String> {
    let mut refusals = Vec::new();
    for (name, target, release) in running {
        let Some(release) = release.as_deref().filter(|release| *release != version) else {
            continue;
        };
        for key in strict {
            if matches!(known.get(release), Some(Ok(manifest)) if manifest.knows(key.knows)) {
                continue;
            }
            refusals.push(format!(
                "preflight failed on node '{name}' ({target}): this node runs release {release}, and {sets}, which a \
                 node of an older release refuses: it reads its configuration strictly and does not start with a key \
                 it does not know. Install release {version} on every node without {key} first, then set {key}",
                sets = key.sets,
                key = key.key,
            ));
        }
    }
    refusals
}

/// The manifests of the releases `running` names other than `version`, each read once from `base_url`, as the
/// installed release's own is read; one that cannot be read is said so, and taken as knowing nothing.
async fn known_of(base_url: &str, running: &[Running], version: &str) -> Known {
    let mut known = Known::new();
    for release in running
        .iter()
        .filter_map(|(_, _, release)| release.as_deref())
    {
        if release == version || known.contains_key(release) {
            continue;
        }
        let manifest = fetch_manifest(base_url, release)
            .await
            .map_err(|error| format!("{error:#}"));
        if let Err(why) = &manifest {
            println!("virtax-install: what release {release} knows cannot be read: {why}");
        }
        known.insert(release.to_owned(), manifest);
    }
    known
}

/// Looks at every host before any is changed; whether a host already runs
/// the cluster with the keys of `state` and the run changes the release of
/// a host: then the cluster's rules are asked before anything is installed.
async fn preflight(
    spec: &ClusterSpec,
    manifest: &ReleaseManifest,
    state: &ClusterState,
    base_url: &str,
) -> Result<Preflown> {
    println!("virtax-install: running preflight checks over SSH...");
    let mut checks = tokio::task::JoinSet::new();
    let mut asked = asking(spec)?;
    let strict = strict_keys(spec);
    let mut failed = Vec::new();
    for key in &strict {
        if !manifest.knows(key.knows) {
            failed.push(unknown_to(key, &manifest.version));
        }
    }
    let mut ask = |name: &str| {
        asked
            .remove(name)
            .with_context(|| format!("node '{name}' is named twice in the cluster file"))
    };

    for node in &spec.control {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let check = host_check(&manifest.version, &manifest.carried()) + &packages_check("control");
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, None, &check).await?;
            looked_at(
                name,
                &target,
                asked.telling_release("control").telling_issuer(),
            )
            .await
            .map(|looked| (looked, host))
        });
    }
    let mut endpoints = BTreeMap::new();
    for node in &spec.worker {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let endpoint = node.endpoint(&spec.cluster)?;
        let mut check = kernel_check(
            &manifest.version,
            manifest.host_module_deb.is_some(),
            endpoint.is_some(),
            spec.single_node.is_some(),
        );
        if let Some(endpoint) = endpoint {
            check.push_str(&links_check(node.at, &endpoint));
            endpoints.insert(name.clone(), endpoint);
        }
        if let Some(outside) = &node.outside {
            check.push_str(&outside_check(&name, outside));
        }
        let file_pools: Vec<(&str, u64)> = node
            .storage
            .pools
            .values()
            .filter_map(|pool| match pool {
                crate::spec::StoragePoolSpec::File { file, size, .. } => {
                    Some((file.as_str(), size.0))
                }
                _ => None,
            })
            .collect();
        let away = node
            .put_away
            .as_ref()
            .and_then(|put_away| Some((put_away.file.to_str()?, put_away.size.0)));
        check.push_str(&crate::disk::disk_check(
            &node.storage.local,
            &file_pools,
            away,
        ));
        if let Some(put_away) = &node.put_away {
            let file = put_away
                .file
                .to_str()
                .with_context(|| format!("worker '{name}' put_away.file must be valid UTF-8"))?;
            check.push_str(&put_away_check(&name, file));
        }
        let strict = host_check(&manifest.version, &manifest.carried()) + &packages_check("worker");
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, Some(&check), &strict).await?;
            looked_at(name, &target, asked.telling_release("worker"))
                .await
                .map(|looked| (looked, host))
        });
    }
    for node in &spec.ingress {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let check = host_check(&manifest.version, &manifest.carried())
            + &packages_check("ingress")
            + &ingress_kernel_check(!node.edge.is_empty());
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, None, &check).await?;
            looked_at(name, &target, asked.telling_release("ingress"))
                .await
                .map(|looked| (looked, host))
        });
    }

    let mut others = Vec::new();
    let mut running = Vec::new();
    let mut installed = Vec::new();
    let targets: BTreeMap<String, String> = spec
        .control
        .iter()
        .map(|node| (node.name.clone(), node.ssh.clone()))
        .chain(
            spec.worker
                .iter()
                .map(|node| (node.name.clone(), node.ssh.clone())),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| (node.name.clone(), node.ssh.clone())),
        )
        .collect();
    let mut ours = Vec::new();
    let mut single = Vec::new();
    let mut hosts = BTreeMap::new();
    let mut memory = BTreeMap::new();
    let mut disks = BTreeMap::new();
    let mut issuers = Vec::new();
    while let Some(joined) = checks.join_next().await {
        match joined.context("preflight task panicked")? {
            Ok(((name, said, asked), host)) => {
                issuers.push(crate::issuer::installed(&said));
                installed.push((
                    name.clone(),
                    targets.get(&name).cloned().unwrap_or_default(),
                    installed_release(&said),
                ));
                match judge(&said, &asked.salt, state, asked.authority) {
                    Identity::Other => others.push(name.clone()),
                    Identity::Same => {
                        running.push(installed_release(&said));
                        ours.push(name.clone());
                        if said.lines().any(|line| line.trim() == "single-node here") {
                            single.push(name.clone());
                        }
                    }
                    Identity::Fresh => {}
                }
                if let Some(said) = host.memory {
                    memory.insert(name.clone(), said);
                }
                if let Some(look) = host.disk {
                    disks.insert(name.clone(), look);
                }
                hosts.insert(name, host.host);
            }
            Err(error) => failed.push(format!("{error:#}")),
        }
    }
    failed.extend(endpoints_by_host(&hosts, &endpoints));
    failed.extend(addresses_by_host(&hosts, &addresses(spec)));
    let listening = listens(spec)?;
    let judged = judged_hosts(spec, &hosts);
    failed.extend(listens_by_host(&judged, &listening));
    failed.extend(reached_by_host(&judged, &addresses(spec), &listening));
    failed.extend(ingress_outside_ranges(spec));
    failed.extend(ingress_beside_worker(spec, &hosts));
    let (short, mut below) = memory_by_host(spec, &hosts, &memory);
    failed.extend(short);
    failed.extend(keep_refused(spec, &memory));
    below.extend(keep_by_host(spec, &memory));
    match crate::issuer::judged(spec, &issuers) {
        crate::issuer::Judged::Fine => {}
        crate::issuer::Judged::Warned(said) => below.push(said),
        crate::issuer::Judged::Refused(why) => failed.push(why),
    }
    for node in &spec.worker {
        let Some(look) = disks.get(&node.name) else {
            continue;
        };
        let installs = installed
            .iter()
            .find(|(name, ..)| *name == node.name)
            .is_none_or(|(_, _, release)| release.is_none());
        let (refused, said) =
            crate::disk::disk_judged(&node.name, &node.storage.local, look, installs);
        failed.extend(refused);
        below.extend(said);
    }
    if !strict.is_empty() {
        let known = known_of(base_url, &installed, &manifest.version).await;
        failed.extend(strict_refusals(
            &strict,
            &installed,
            &manifest.version,
            &known,
        ));
    }
    preflight_refusal(failed)?;
    for said in below {
        println!("  warning: {said}");
    }
    if !others.is_empty() {
        let leftovers = leftovers_of(spec, &others).await;
        not_this_cluster(others, leftovers)?;
    }
    Ok(Preflown {
        changes: changes_release(&running, &manifest.version),
        hosts,
        ours,
        single,
    })
}

/// What a run says when the cluster the nodes `ours` run, with the keys of a state that held no API key, has no key
/// of whoever runs it and no member but its control nodes: a first run made them and stopped before the cluster was
/// whole.
pub(crate) fn first_run_left(mut ours: Vec<String>) -> String {
    ours.sort();
    ours.dedup();
    format!(
        "virtax-install: {} {} this state's keys, and the cluster has no key of whoever runs it and no worker or ingress node: a first run stopped before the cluster was whole, and this run carries it on",
        ours.join(", "),
        if ours.len() == 1 { "holds" } else { "hold" }
    )
}

/// How the run takes hosts `ours` that run with the keys of a state holding no API key, before it changes anything:
/// whether it changes a running cluster, as the preflight found (`changes`), or carries a first run on. A first
/// control node that was installed and never started made no cluster, and the run begins again on its host. One that
/// ran is asked, as it runs, whether the cluster has a key of whoever runs it and whether it has a member (a worker or
/// an ingress node). Neither, and a first run stopped before the cluster was whole (a run makes that key before any
/// other node joins), so no rules are asked. Either, and it is a whole cluster, its key lost, its nodes gone or its
/// keys all revoked: its rules are asked as any running cluster's. Both readings have a key made through it: the
/// members are asked with it. A first control node that ran and does not answer is refused: whether the cluster was
/// ever whole cannot be asked.
async fn first_run_or_lost_key(
    spec: &ClusterSpec,
    state: &mut ClusterState,
    changes: bool,
    ours: &[String],
) -> Result<bool> {
    if state.api_key.is_some() || ours.is_empty() {
        return Ok(changes);
    }
    let first = spec
        .control
        .first()
        .context("cluster has no control nodes")?;
    let looked = ssh::run(&first.ssh, CONTROL_STARTED)
        .await
        .with_context(|| format!("failed to look at control node '{}'", first.name))?;
    if looked.stdout.trim() != "started" {
        println!(
            "virtax-install: control node '{}' was installed and never started, so it made no cluster: this run begins again on its host",
            first.name
        );
        return Ok(false);
    }
    let Ok(keys) = ssh::run(&first.ssh, OPERATOR_KEYS).await else {
        bail!(
            "preflight refused the rollout before any node was changed:\n  {}: the state holds no API key, and the control node ran and does not answer now, so whether a first run stopped there or a whole cluster lost its key cannot be asked of it; look at the control node (systemctl status virtax-control on {}) and run up again",
            first.name,
            first.ssh
        );
    };
    let none = keys.stdout.trim() == "0";
    // Both readings need the key: the first run's own step makes it, and a whole cluster's has it made anew.
    let key = mint_key(first, 30).await?;
    state.save_api_key(&key)?;
    if none {
        let session = ControlSession::connect_leader(&spec.control, &key).await?;
        let nodes = session.nodes().await;
        session.close().await;
        let members: Vec<String> = nodes?
            .members
            .iter()
            .filter_map(|member| {
                crate::control_api::member_name_and_kind(member).map(|(name, _)| name.to_owned())
            })
            .collect();
        if members.is_empty() {
            println!("{}", first_run_left(ours.to_vec()));
            return Ok(false);
        }
        println!(
            "virtax-install: the cluster has no key of whoever runs it but has members ({}): a whole cluster whose keys were all revoked; one is made anew through control node '{}' and saved to {}, and the cluster's rules are asked as any running cluster's",
            members.join(", "),
            first.name,
            state.api_key_path().display()
        );
        return Ok(changes);
    }
    println!(
        "virtax-install: the cluster has a key of whoever runs it, lost from the state: one is made anew through control node '{}' and saved to {}, and the cluster's rules are asked as any running cluster's",
        first.name,
        state.api_key_path().display()
    );
    Ok(changes)
}

/// Says how many keys of whoever runs the cluster the control node on this host has ever made and still lists, read
/// as it runs and changing nothing; tried for up to 30 s, and fails when it does not answer.
const OPERATOR_KEYS: &str = r#"sudo bash -euo pipefail -c '
for _ in $(seq 1 30); do
    if keys=$(/usr/local/bin/virtax-control --config /etc/virtax/control.toml keys 2>/dev/null); then
        printf "%s\n" "$keys" | sed 1d | grep -c . || true
        exit 0
    fi
    sleep 1
done
exit 1
'"#;

/// Says "started" on a control node's host where control ever ran: its data is there.
const CONTROL_STARTED: &str = "sudo -n sh -c '[ -n \"$(ls -A /var/lib/virtax/control 2>/dev/null)\" ] && echo started || echo never'";

/// Whether a run that installs `version` changes the release of a host
/// that already runs the cluster, given the release each such host runs
/// (none when it records none). A fresh host is given `version`, the
/// release every running host runs when none changes, so it follows as
/// they do. A run that changes no running host's release cannot make a
/// node unable to follow the cluster's rules: it asks nothing and refuses
/// nothing, so a cluster whose control is down is brought back on its own
/// release.
pub(crate) fn changes_release(installed: &[Option<String>], version: &str) -> bool {
    installed
        .iter()
        .any(|release| release.as_deref() != Some(version))
}

/// Whether the host at `target` runs `version` as `role`, as its install
/// recorded it: read after the install, so that a join claims the
/// release's rules for a node only when its host runs that release. A host
/// that cannot be read is taken not to.
async fn runs_release(target: &str, role: &str, version: &str) -> bool {
    ssh::run(target, &release_look("/var/lib/virtax", role))
        .await
        .is_ok_and(|output| output.stdout.trim() == version)
}

/// The look at the server release a host runs as `role`, as its install recorded it in `keep`: that record is
/// root's alone, so it is read through sudo, as every other look at the keep is.
pub(crate) fn release_look(keep: &str, role: &str) -> String {
    format!("sudo -n head -n 1 {keep}/installed-server-version-{role} 2>/dev/null || true")
}

/// What a look that told the release said of it: the server release the
/// host runs, as its install recorded it; none when it records none.
pub(crate) fn installed_release(said: &str) -> Option<String> {
    said.lines()
        .find_map(|line| line.strip_prefix("installed-release "))
        .map(str::trim)
        .filter(|release| !release.is_empty() && *release != "none")
        .map(str::to_owned)
}

/// Refuses, before any host is changed, a release whose build cannot apply
/// the rules a cluster the hosts already run has agreed to, when the run
/// changes a host's release (see [`changes_release`]). The rules are
/// asked of every control node, and the highest answer is taken; when none
/// can be asked (control down, or no API key in the state), a release that
/// still applies the first rules goes on, and any other is refused: the
/// installer never takes a cluster's rules for granted.
async fn rules_followed(
    spec: &ClusterSpec,
    manifest: &ReleaseManifest,
    state: &ClusterState,
    changes_a_running_cluster: bool,
) -> Result<Option<u32>> {
    if !changes_a_running_cluster {
        return Ok(None);
    }
    let mut unasked = Vec::new();
    let mut agreed = None;
    match state.api_key.as_deref() {
        None => {
            for node in &spec.control {
                unasked.push((
                    node.name.clone(),
                    String::from("the installer's state holds no API key"),
                ));
            }
        }
        Some(key) => {
            for node in &spec.control {
                match crate::control_api::agreed_rules(node, key).await {
                    Ok(rules) => agreed = highest(agreed, rules),
                    Err(error) => unasked.push((node.name.clone(), format!("{error:#}"))),
                }
            }
        }
    }
    follows(manifest.applies, agreed, unasked)?;
    Ok(agreed)
}

/// Refuses, before any host is changed, a run that raises the cluster into
/// the rules from which only members and control nodes hold addresses while a
/// node that is neither holds one, unless the operator lets that node go
/// (see [`crate::holders`]). Asked of the leader, as the rest of the run asks
/// it; a word given to a run that raises nothing is refused.
async fn only_members_hold(
    spec: &ClusterSpec,
    manifest: &ReleaseManifest,
    state: &ClusterState,
    agreed: Option<u32>,
    let_go: &[String],
) -> Result<()> {
    use crate::holders::{LET_GO, ONLY_MEMBERS_HOLD, holders_no_member, judged, raises_into};
    if !raises_into(manifest.applies, agreed) {
        if !let_go.is_empty() {
            bail!(
                "preflight refused the rollout before any node was changed:\n  --{LET_GO} is for a run that raises the cluster into rules {ONLY_MEMBERS_HOLD}, and this one does not: nothing is let go"
            );
        }
        return Ok(());
    }
    let key = state
        .api_key
        .as_deref()
        .context("the cluster's rules were asked, so the state holds its API key")?;
    let asked = async {
        let session = ControlSession::connect_leader(&spec.control, key).await?;
        let nodes = session.nodes().await?;
        let ranges = session.ranges().await?;
        session.close().await;
        Ok::<_, anyhow::Error>(holders_no_member(&ranges, &nodes.members, &nodes.controls))
    };
    let holders = asked.await.with_context(|| {
        format!(
            "preflight refused the rollout before any node was changed: which nodes hold addresses and are not members cannot be asked of the cluster, and from rules {ONLY_MEMBERS_HOLD} they hold none; bring control up on its current release and run up again"
        )
    })?;
    for said in judged(&holders, let_go, &manifest.version)? {
        println!("  warning: {said}");
    }
    Ok(())
}

/// Refuses, before any host is changed, a run that would drain the cluster's only worker while it runs
/// machines: they would have nowhere to move, and today's drain would fail only after control was changed. Asked
/// only of a cluster that runs (the state holds its API key) with one worker in the file, which is a member of it;
/// a control plane that cannot be reached leaves the question to the drain, as before.
/// How long the check before any change waits for the control plane to name its leader: a control plane that does
/// not answer in that time leaves the question to the drain, as it did before, without holding the run up.
pub(crate) const LEADER_FOR_THE_CHECK: Duration = Duration::from_secs(5);

async fn somewhere_to_move(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    version: &str,
    state: &ClusterState,
) -> Result<()> {
    let ([node], [files], Some(key)) = (
        spec.worker.as_slice(),
        rendered.workers.as_slice(),
        state.api_key.as_deref(),
    ) else {
        return Ok(());
    };
    let Ok(Ok(session)) = tokio::time::timeout(
        LEADER_FOR_THE_CHECK,
        ControlSession::connect_leader(&spec.control, key),
    )
    .await
    else {
        return Ok(());
    };
    let refused = async {
        let members = session.nodes().await?.members;
        if !members.iter().any(|member| {
            member_name_and_kind(member) == Some((node.name.as_str(), MemberKind::Worker))
        }) {
            return Ok(None);
        }
        let changes = probe_worker(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe worker node '{}'", node.name))?
            .needs_drain();
        if !changes {
            return Ok(None);
        }
        let machines = session.machines_on(&node.name).await?;
        Ok::<_, anyhow::Error>(crate::control_api::nowhere_to_move(
            &node.name, changes, &members, &machines,
        ))
    }
    .await;
    session.close().await;
    match refused? {
        Some(failure) => Err(failure.into()),
        None => Ok(()),
    }
}

/// The first change of a run, after its last refusal: on a single node, what makes its network is written to its
/// host before control is installed there; on any other cluster it is taken off every node's host. This cluster's own
/// single node never gets here with more hosts ([`single_node_stays`] refuses it); a host that holds the network of
/// another single node, whose cluster was removed and whose unit stayed, is taken back from it here, its unit stopped
/// before its file goes ([`single_node_taken_off`]), and install-node.sh then takes the unit off.
async fn single_node_files(spec: &ClusterSpec) -> Result<()> {
    for (target, env) in crate::one_host::single_node_files(spec) {
        match env {
            Some(env) => {
                ssh::write_root_file(&target, crate::one_host::SINGLE_NODE_ENV, &env, "0644")
                    .await?;
            }
            None => {
                let removed = ssh::run(&target, &single_node_taken_off()).await?;
                if !removed.stdout.trim().is_empty() {
                    println!(
                        "virtax-install: {target} is no single node any more: its single node's network is taken off as its nodes are installed"
                    );
                }
            }
        }
    }
    Ok(())
}

/// What takes a former single node's network off a host: its unit stopped first, while the file its stop reads is
/// still there (the stop runs `virtax-ingress single-node down` with the arguments the file gives), then the file
/// removed; install-node.sh then takes the unit itself off.
pub(crate) fn single_node_taken_off() -> String {
    format!(
        "if [ -e {env} ]; then sudo systemctl disable --now virtax-single-node.service >/dev/null 2>&1 || true; fi; sudo rm -fv -- {env}",
        env = crate::one_host::SINGLE_NODE_ENV
    )
}

/// The higher of the rules answered so far and `rules`: every control node
/// is asked, and a node that lags (held on an old build) answers lower
/// rules than the cluster agreed, which are never lowered.
pub(crate) fn highest(agreed: Option<u32>, rules: u32) -> Option<u32> {
    Some(agreed.map_or(rules, |agreed| agreed.max(rules)))
}

/// What [`rules_followed`] comes to, given what the release applies, the
/// rules the cluster answered and why each control node could not be asked.
pub(crate) fn follows(
    applies: Option<crate::failure::Applies>,
    agreed: Option<u32>,
    unasked: Vec<(String, String)>,
) -> Result<()> {
    match (agreed, applies) {
        (Some(agreed), Some(applies)) if agreed < applies.from || agreed > applies.to => {
            Err(crate::failure::Failure::CannotFollow { applies, agreed }.into())
        }
        (Some(_), _) => Ok(()),
        (None, None) => Ok(()),
        (None, Some(applies)) if applies.from <= 1 => Ok(()),
        (None, Some(_)) => preflight_refusal(
            unasked
                .into_iter()
                .map(|(node, why)| {
                    format!(
                        "{node}: the cluster's rules cannot be asked of it ({why}); bring control up on its current release first"
                    )
                })
                .collect(),
        ),
    }
}

/// What each host of the cluster file is asked of the keys it runs with: a
/// salt of its own, fresh for this run, and the look at every node
/// configuration it may hold.
pub(crate) struct Asked {
    pub(crate) salt: String,
    pub(crate) authority: bool,
    pub(crate) script: String,
}

impl Asked {
    /// The same look, which also says the sign-in issuer the control node's
    /// installed configuration names ([`crate::issuer::INSTALLED_LOOK`]).
    fn telling_issuer(mut self) -> Self {
        self.script.push_str(crate::issuer::INSTALLED_LOOK);
        self
    }

    /// The same look, which also says the server release the host runs as
    /// `role`, in one line `installed-release VERSION` (empty when none).
    fn telling_release(mut self, role: &str) -> Self {
        self.script.push_str(&format!(
            "echo \"installed-release $(head -n 1 /var/lib/virtax/installed-server-version-{role} 2>/dev/null || true)\"\n"
        ));
        self
    }
}

pub(crate) fn asking(spec: &ClusterSpec) -> Result<BTreeMap<String, Asked>> {
    let authority = spec.cluster.issuers.is_empty();
    let names = spec
        .control
        .iter()
        .map(|node| &node.name)
        .chain(spec.worker.iter().map(|node| &node.name))
        .chain(spec.ingress.iter().map(|node| &node.name));
    let mut asked = BTreeMap::new();
    for name in names {
        let salt = fresh_salt()?;
        let mut script = identity_script(CONFIGURATIONS, &salt, authority);
        script.push_str(&format!(
            "[ ! -e {} ] || echo 'single-node here'\n",
            crate::one_host::SINGLE_NODE_ENV
        ));
        asked.insert(
            name.clone(),
            Asked {
                salt,
                authority,
                script,
            },
        );
    }
    Ok(asked)
}

/// What a host says of the keys it runs with, through `asked`.
async fn looked_at(name: String, target: &str, asked: Asked) -> Result<(String, String, Asked)> {
    let output = ssh::run_stdin(target, "sudo -n sh -s", asked.script.as_bytes())
        .await
        .with_context(|| {
            format!("failed to look at the keys node '{name}' ({target}) runs with")
        })?;
    Ok((name, output.stdout, asked))
}

/// The refusal that names every host running with other keys than the
/// state's, or none.
pub(crate) fn not_this_cluster(
    mut nodes: Vec<String>,
    leftovers: Vec<crate::failure::Leftovers>,
) -> Result<()> {
    if nodes.is_empty() {
        return Ok(());
    }
    nodes.sort();
    Err(crate::failure::Failure::NotThisCluster { nodes, leftovers }.into())
}

/// The look at a control node's host that holds another state's keys: what to take off it, one `takeoff` line each,
/// when all it holds is a first run's that stopped before its control node ever started (no data). A control node
/// that ran is never named: whether its cluster has a key or a member cannot be asked of it without that cluster's
/// key, and a cluster that has either is a whole one. It changes nothing.
pub(crate) const LEFTOVERS_LOOK: &str = r#"set -u
root=${leftovers_root:-}
[ -e "$root/etc/virtax/control.toml" ] || exit 0
[ -z "$(ls -A "$root/var/lib/virtax/control" 2>/dev/null)" ] || exit 0
for unit in virtax-console virtax-control virtax-ingress virtax-worker virtax-storage virtax-single-node; do
    [ ! -e "$root/etc/systemd/system/$unit.service" ] ||
        echo "takeoff the service $unit: sudo systemctl disable --now $unit.service"
done
if ls "$root"/etc/systemd/system/virtax-* >/dev/null 2>&1; then
    echo "takeoff its units: sudo rm -rf /etc/systemd/system/virtax-*.service /etc/systemd/system/virtax-*.service.d && sudo systemctl daemon-reload"
fi
programs=""
for program in virtax-control virtax-console virtax-worker virtax-vmm virtax-ingress; do
    [ ! -e "$root/usr/local/bin/$program" ] || programs="$programs /usr/local/bin/$program"
done
[ -z "$programs" ] || echo "takeoff its programs: sudo rm -f$programs"
echo "takeoff its configuration, with the other state's keys: sudo rm -rf /etc/virtax"
[ ! -e "$root/var/lib/virtax" ] || echo "takeoff what it recorded: sudo rm -rf /var/lib/virtax"
[ ! -d "$root/usr/share/virtax" ] || echo "takeoff its empty /usr/share/virtax: sudo rmdir /usr/share/virtax"
"#;

/// What [`LEFTOVERS_LOOK`] said, as the things to take off a host.
pub(crate) fn taken_off(said: &str) -> Vec<String> {
    said.lines()
        .filter_map(|line| line.strip_prefix("takeoff "))
        .map(str::to_owned)
        .collect()
}

/// The leftovers of the control nodes among `others`, the nodes that hold another state's keys, each as its host
/// says them: none for a host that cannot be read.
async fn leftovers_of(spec: &ClusterSpec, others: &[String]) -> Vec<crate::failure::Leftovers> {
    let mut leftovers = Vec::new();
    for node in spec
        .control
        .iter()
        .filter(|node| others.contains(&node.name))
    {
        let Ok(said) = ssh::run_stdin(&node.ssh, "sudo -n sh -s", LEFTOVERS_LOOK.as_bytes()).await
        else {
            continue;
        };
        let take_off = taken_off(&said.stdout);
        if !take_off.is_empty() {
            leftovers.push(crate::failure::Leftovers {
                node: node.name.clone(),
                take_off,
            });
        }
    }
    leftovers
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Identity {
    Fresh,
    Same,
    Other,
}

fn fresh_salt() -> Result<String> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|error| anyhow::anyhow!("randomness failed: {error}"))?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn salted(salt: &str, value: &str) -> String {
    sha256_hex(&format!("{salt}:{value}"))
}

/// The base64 body of a PEM certificate, without its lines' ends: what a
/// host's configuration holds of it whatever lines it is written on.
pub(crate) fn certificate_body(pem: &str) -> String {
    pem.lines()
        .skip_while(|line| !line.contains("-----BEGIN CERTIFICATE-----"))
        .skip(1)
        .take_while(|line| !line.contains("-----END CERTIFICATE-----"))
        .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
        .collect()
}

/// Where a host keeps the configuration of each node it may run.
pub(crate) const CONFIGURATIONS: &str = "/etc/virtax/";
const NODE_CONFIGURATIONS: [&str; 3] = ["control", "worker", "ingress"];

/// The host's look at the keys in every node configuration under `directory`,
/// whatever node this run makes of it: each digested on the host with `salt`,
/// so that no key, nor a bare digest of one, leaves it. A host with none runs
/// nothing of a cluster yet. A configuration with no certificate tells no
/// authority.
pub(crate) fn identity_script(directory: &str, salt: &str, authority: bool) -> String {
    let mut script = format!(
        r#"set -eu
salt={salt}
said() {{ printf '%s:%s' "$salt" "$3" | sha256sum | cut -d' ' -f1 | sed "s/^/$1 $2 /"; }}
value() {{ sed -n '/^\[common\]$/,/^\[/s/^'"$2"'[[:space:]]*=[[:space:]]*"\([^"]*\)"[[:space:]]*$/\1/p' "$1" | head -n 1; }}
looked=0
for name in {names}; do
f={directory}$name.toml
[ -e "$f" ] || continue
looked=1
said "$name" sealing-key "$(value "$f" kek)"
said "$name" node-key "$(value "$f" node_key)"
"#,
        salt = shell_quote(salt),
        names = NODE_CONFIGURATIONS.join(" "),
        directory = shell_quote(directory),
    );
    if authority {
        script.push_str(
            r#"body=$(awk '/-----BEGIN CERTIFICATE-----/{on=1;next} /-----END CERTIFICATE-----/{if(on)exit} on' "$f" | tr -d ' 
')
[ -z "$body" ] || said "$name" authority "$body"
"#,
        );
    }
    script.push_str("done\n[ \"$looked\" = 1 ] || echo fresh\n");
    script
}

/// Whether what a host said is this state's keys: every node configuration
/// it holds has the state's sealing key and node key, and, where the cluster
/// has an authority of its own and the configuration names one, the state's.
pub(crate) fn judge(said: &str, salt: &str, state: &ClusterState, authority: bool) -> Identity {
    if said.lines().any(|line| line.trim() == "fresh") {
        return Identity::Fresh;
    }
    let mut told: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
    for line in said.lines() {
        let mut words = line.split_whitespace();
        if let (Some(file), Some(what), Some(digest), None) =
            (words.next(), words.next(), words.next(), words.next())
        {
            told.entry(file).or_default().insert(what, digest);
        }
    }
    let kek = salted(salt, &state.kek);
    let node_key = salted(salt, &state.node_key);
    let body = state
        .ca_cert_pem
        .as_deref()
        .map(|pem| salted(salt, &certificate_body(pem)));
    let same = |of: &BTreeMap<&str, &str>| {
        of.get("sealing-key") == Some(&kek.as_str())
            && of.get("node-key") == Some(&node_key.as_str())
            && match (authority, of.get("authority")) {
                (true, Some(digest)) => body.as_deref() == Some(*digest),
                (true, None) | (false, _) => true,
            }
    };
    match !told.is_empty() && told.values().all(same) {
        true => Identity::Same,
        false => Identity::Other,
    }
}

/// One refusal naming every node the preflight found wrong, or none.
pub(crate) fn preflight_refusal(mut failed: Vec<String>) -> Result<()> {
    if failed.is_empty() {
        return Ok(());
    }
    failed.sort();
    bail!(
        "preflight refused the rollout before any node was changed:\n  {}",
        failed.join("\n  ")
    )
}

/// The preflight's look at a worker's links to a fabric, for a node reached at `at`: each is a card
/// the host has, and none is in use. A name no card can have is no card of the host's, said
/// without asking the host.
pub(crate) fn links_check(at: Ipv4Addr, endpoint: &Endpoint) -> String {
    if let Some(link) = endpoint
        .links
        .iter()
        .find(|link| !a_card_s_name(link.as_str()))
    {
        let words = shell_quote(&format!(
            "the host has no card named {link} (link-not-there)"
        ));
        return format!("echo {words} >&2\nexit 1\n");
    }
    let functions = [
        "endpoint_reached",
        "endpoint_routes",
        "endpoint_carried",
        "endpoint_networkd",
        "endpoint_refused",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    let links = endpoint
        .links
        .iter()
        .map(|link| shell_quote(link.as_str()))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "{functions}refused=$(endpoint_refused {} {} {links})\n[ -z \"$refused\" ] || {{ echo \"$refused\" >&2; exit 1; }}\n",
        shell_quote(&at.to_string()),
        shell_quote(&endpoint.address.to_string()),
    )
}

/// Whether Linux could name a card `name`: 1 to 15 bytes, not `.` or `..`, and no slash, colon
/// or white space.
pub(crate) fn a_card_s_name(name: &str) -> bool {
    (1..=15).contains(&name.len())
        && name != "."
        && name != ".."
        && !name
            .chars()
            .any(|ch| ch == '/' || ch == ':' || ch.is_whitespace())
}

/// Every node of the file and the address it is at, as the file says it.
pub(crate) fn addresses(spec: &ClusterSpec) -> Vec<(String, String)> {
    spec.control
        .iter()
        .map(|node| (node.name.clone(), node.at.clone()))
        .chain(
            spec.worker
                .iter()
                .map(|node| (node.name.clone(), node.at.to_string())),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| (node.name.clone(), node.at.clone())),
        )
        .collect()
}

/// Every node of the file and the address it listens at (its `listen`, else its `at`), in the file's order.
pub(crate) fn listens(spec: &ClusterSpec) -> Result<Vec<(String, IpAddr)>> {
    let mut listens = Vec::new();
    for node in &spec.control {
        listens.push((node.name.clone(), node.listen_ip()?));
    }
    for node in &spec.worker {
        listens.push((node.name.clone(), node.listen_ip()));
    }
    for node in &spec.ingress {
        listens.push((node.name.clone(), node.listen_ip()?));
    }
    Ok(listens)
}

/// Two nodes on one host, as the hosts themselves tell it, that the file has listen at one address, both named with
/// the address: every node takes the cluster's ports for the nodes and the replicas at its own address, so the second
/// could not listen. An address of every address (0.0.0.0, ::) meets every other. A single node is never refused: the
/// installer gives each of its nodes an address of its own.
pub(crate) fn listens_by_host(
    hosts: &BTreeMap<String, String>,
    listens: &[(String, IpAddr)],
) -> Vec<String> {
    let said: Vec<&str> = listens
        .iter()
        .filter_map(|(name, _)| hosts.get(name).map(String::as_str))
        .collect();
    if said.len() == listens.len() && crate::one_host::all_on_one(&said) {
        return Vec::new();
    }
    let mut refusals = Vec::new();
    for (index, (name, at)) in listens.iter().enumerate() {
        for (other, other_at) in &listens[index + 1..] {
            let (Some(host), Some(other_host)) = (hosts.get(name), hosts.get(other)) else {
                continue;
            };
            if host != other_host
                || !host.starts_with("machine ")
                || !(at == other_at || at.is_unspecified() || other_at.is_unspecified())
            {
                continue;
            }
            let both = if at == other_at {
                format!("{name} and {other} both listen on {at}")
            } else {
                format!("{name} listens on {at} and {other} on {other_at} of one host")
            };
            refusals.push(format!(
                "{both}, and every node takes ports {} and {} there: give one of them an address of its own (`at`, or `listen`)",
                virtax_cluster::ports::NODES,
                virtax_cluster::ports::REPLICA,
            ));
        }
    }
    refusals
}

/// Two nodes on one host, as the hosts themselves tell it, that the file has the other nodes reach at one address (one
/// `at`) while they listen at two, both named with the address: the others reach each node at the cluster's ports for
/// the nodes and the replicas of the address it is at, so they would reach one of the two for both. Two that also
/// listen at one address are [`listens_by_host`]'s to refuse, once; a single node is never refused.
/// Each ingress node and worker the hosts say are on one host, outside a single node, both named with the host: only a
/// single node sets its ingress node apart from its worker, and on a host of a cluster of several the two would set up
/// one network over each other, so the second would not start. A single node (every node on one host) is never
/// refused, and an ingress node beside a control node alone is taken.
pub(crate) fn ingress_beside_worker(
    spec: &ClusterSpec,
    hosts: &BTreeMap<String, String>,
) -> Vec<String> {
    let names: Vec<&str> = spec
        .control
        .iter()
        .map(|node| node.name.as_str())
        .chain(spec.worker.iter().map(|node| node.name.as_str()))
        .chain(spec.ingress.iter().map(|node| node.name.as_str()))
        .collect();
    let said: Vec<&str> = names
        .iter()
        .filter_map(|name| hosts.get(*name).map(String::as_str))
        .collect();
    if said.len() == names.len() && crate::one_host::all_on_one(&said) {
        return Vec::new();
    }
    let mut refusals = Vec::new();
    for ingress in &spec.ingress {
        for worker in &spec.worker {
            let (Some(host), Some(other)) = (hosts.get(&ingress.name), hosts.get(&worker.name))
            else {
                continue;
            };
            if host == other && host.starts_with("machine ") {
                refusals.push(format!(
                    "ingress node '{}' and worker '{}' are on one host, the host at {}: an ingress node shares a host with a worker only on a single node, where it is set apart; on a host of a cluster of several the two set up one network over each other and the second does not start. Put the ingress node on a host of its own, or beside the control node",
                    ingress.name, worker.name, ingress.ssh
                ));
            }
        }
    }
    refusals
}

/// What a preflight found of the hosts before any is changed.
pub(crate) struct Preflown {
    /// Whether the run changes the release of a host that runs the cluster.
    pub(crate) changes: bool,
    /// Each node's host, as the host says who it is.
    pub(crate) hosts: BTreeMap<String, String>,
    /// The nodes that run this state's cluster.
    pub(crate) ours: Vec<String>,
    /// Those of them whose host holds a single node's network.
    pub(crate) single: Vec<String>,
}

/// Whether the state's single-node mark is stale, as the run finds the hosts: no host of the file runs this state's
/// keys (`ours`) and none holds a single node's network (`single`), so nothing of a single node is left to keep.
pub(crate) fn stale_single_node_mark(marked: bool, ours: &[String], single: &[String]) -> bool {
    marked && ours.is_empty() && single.is_empty()
}

/// The refusal of a file that gives more hosts to a cluster installed as a single node, before any host is changed:
/// a single node stays one, and a cluster of several hosts is installed fresh once it is taken off its host. `single`
/// are this cluster's nodes whose host holds a single node's network, as the run found them; `marked` is whether the
/// state says the cluster was installed as a single node, all a dry run can know.
pub(crate) fn single_node_stays(
    spec: &ClusterSpec,
    single: &[String],
    marked: bool,
) -> Vec<String> {
    if single.is_empty() && !marked {
        return Vec::new();
    }
    let hosts: BTreeSet<&str> = spec
        .control
        .iter()
        .map(|node| node.ssh.as_str())
        .chain(spec.worker.iter().map(|node| node.ssh.as_str()))
        .chain(spec.ingress.iter().map(|node| node.ssh.as_str()))
        .collect();
    let found = match single.is_empty() {
        true => {
            "the state says it was installed as one; the run decides it from the hosts".to_owned()
        }
        false => format!("its nodes {} run as one", single.join(", ")),
    };
    vec![format!(
        "this cluster is a single node ({found}), and this file gives it more hosts ({}): a single node takes no more hosts, and nothing of it is stopped, moved or taken off by this run. A cluster of several hosts is installed fresh, with a state directory of its own, once the single node is taken off its host",
        hosts.into_iter().collect::<Vec<_>>().join(", ")
    )]
}

/// What a dry run can tell of a file whose nodes are all reached at one target, and so all on one host, as the run
/// finds them: they are a single node, which says the host's own address once; the run's refusal of any other, in its
/// words ([`crate::one_host::host_address`]). Nodes reached at several targets may still be on one host, which only
/// the run can tell.
pub(crate) fn one_target_address(spec: &ClusterSpec) -> Result<()> {
    let targets: BTreeSet<&str> = spec
        .control
        .iter()
        .map(|node| node.ssh.as_str())
        .chain(spec.worker.iter().map(|node| node.ssh.as_str()))
        .chain(spec.ingress.iter().map(|node| node.ssh.as_str()))
        .collect();
    let nodes = spec.control.len() + spec.worker.len() + spec.ingress.len();
    if nodes > 1 && targets.len() == 1 {
        crate::one_host::host_address(spec)?;
    }
    Ok(())
}

/// Each pool volume that is a namespace of the shared target, with the workers of the file that share it.
pub(crate) fn shared_namespaces(spec: &ClusterSpec) -> BTreeMap<String, Vec<String>> {
    let mut shared: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for node in &spec.worker {
        for (pool, kind) in &node.storage.pools {
            if matches!(kind, crate::spec::StoragePoolSpec::Namespace { .. }) {
                shared
                    .entry(pool.clone())
                    .or_default()
                    .push(node.name.clone());
            }
        }
    }
    shared
}

/// How long the run waits for a node's name to resolve, before it says the name is not judged.
const NAME_LOOKUP: Duration = Duration::from_secs(3);

/// What is said of a pool volume whose size cannot be known before its first worker opens it.
pub(crate) fn not_yet_known(pool: &str) -> String {
    format!(
        "pool volume '{pool}': its size is known once the first worker has opened it, so whether it has a piece of {} GiB for each worker that shares it is not judged before this run",
        virtax_cluster::apply::POOL_PIECE >> 30
    )
}

/// What is said of a pool volume when control of a running cluster could not be asked.
pub(crate) fn not_asked(pool: &str, error: &anyhow::Error) -> String {
    format!(
        "control could not be asked ({error:#}), so whether pool volume '{pool}' has a piece for each worker that shares it is not judged before this run"
    )
}

/// What the run says of the shared pool volumes, and what it refuses of them, given what control said: none where
/// the state holds no key (a first run, whose volumes no worker has opened yet), an error where control of a running
/// cluster could not be asked (no leader in time, no connection, or Cluster/Pool failed).
pub(crate) fn pool_room_judged(
    spec: &ClusterSpec,
    asked: Option<Result<virtax_control_api::cluster::PoolAnswer>>,
) -> (Vec<String>, Vec<String>) {
    let shared = shared_namespaces(spec);
    if shared.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let (sizes, said): (BTreeMap<String, u64>, Vec<String>) = match asked {
        Some(Ok(answer)) => {
            let sizes: BTreeMap<String, u64> = answer
                .volumes
                .into_iter()
                .map(|volume| (volume.volume, volume.size))
                .collect();
            let unseen = shared
                .keys()
                .filter(|pool| !sizes.contains_key(*pool))
                .map(|pool| not_yet_known(pool))
                .collect();
            (sizes, unseen)
        }
        Some(Err(error)) => (
            BTreeMap::new(),
            shared.keys().map(|pool| not_asked(pool, &error)).collect(),
        ),
        None => (
            BTreeMap::new(),
            shared.keys().map(|pool| not_yet_known(pool)).collect(),
        ),
    };
    let refused = pool_room(spec, &sizes);
    (said, refused)
}

/// [`pool_room_judged`] of what `ask` gives, its lines said.
pub(crate) async fn pool_room_asked(
    spec: &ClusterSpec,
    ask: impl std::future::Future<Output = Option<Result<virtax_control_api::cluster::PoolAnswer>>>,
) -> Vec<String> {
    if shared_namespaces(spec).is_empty() {
        return Vec::new();
    }
    let (said, refused) = pool_room_judged(spec, ask.await);
    for line in said {
        println!("virtax-install: {line}");
    }
    refused
}

/// Each pool volume of known size, by name, that has fewer pieces than the workers of the file that share it: the
/// cluster hands a pool out in pieces of [`POOL_PIECE`], one to a worker at a time, so the workers past its pieces
/// never have their disks made ready.
///
/// [`POOL_PIECE`]: virtax_cluster::apply::POOL_PIECE
pub(crate) fn pool_room(spec: &ClusterSpec, sizes: &BTreeMap<String, u64>) -> Vec<String> {
    let piece = virtax_cluster::apply::POOL_PIECE;
    let gib = |bytes: u64| bytes as f64 / f64::from(1u32 << 30);
    shared_namespaces(spec)
        .into_iter()
        .filter_map(|(pool, workers)| {
            let size = *sizes.get(&pool)?;
            let pieces = size.div_ceil(piece);
            (pieces < workers.len() as u64).then(|| {
                format!(
                    "pool volume '{pool}' is {:.1} GiB and {} workers share it ({}): the cluster hands a pool out in pieces of {} GiB, one to a worker at a time, so it serves {pieces} of them and the others' disks never become ready; give it more than {} GiB, or have fewer workers share it",
                    gib(size),
                    workers.len(),
                    workers.join(", "),
                    piece >> 30,
                    (workers.len() as u64 - 1) * (piece >> 30)
                )
            })
        })
        .collect()
}

/// Each node's host as a dry run knows it, by the target it is reached at: nodes reached at one target are on one
/// host.
/// The hosts the nodes are judged on for what they listen at and are reached at: one host for every node of a file
/// whose nodes are all reached at one target, a single node from its first run, whatever each host's look said or
/// whether it came back (each of its nodes takes an address of its own from the single node's network, also before
/// that network is there); else what the hosts' looks said.
pub(crate) fn judged_hosts(
    spec: &ClusterSpec,
    looked: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let by_target = hosts_by_target(spec);
    let said: Vec<&str> = by_target.values().map(String::as_str).collect();
    match crate::one_host::all_on_one(&said) {
        true => by_target,
        false => looked.clone(),
    }
}

/// Each address an ingress node holds that is in no block of the cluster's ranges, named with the node and the
/// address, as the ingress node refuses it at its start (and would start again and again): before any host is
/// changed, for a cluster and a single node alike.
pub(crate) fn ingress_outside_ranges(spec: &ClusterSpec) -> Vec<String> {
    let blocks: Vec<crate::one_host::Prefix> = spec
        .cluster
        .ranges
        .iter()
        .filter_map(|range| range.get("blocks").and_then(toml::Value::as_array))
        .flatten()
        .filter_map(toml::Value::as_str)
        .filter_map(crate::one_host::Prefix::parse)
        .collect();
    let mut refusals = Vec::new();
    for node in &spec.ingress {
        for address in &node.addresses {
            let Some(held) = crate::one_host::Prefix::parse(address) else {
                continue;
            };
            if !blocks.iter().any(|block| held.within(*block)) {
                refusals.push(format!(
                    "ingress '{}' holds {address}, which is in none of the cluster's ranges (the blocks of [[cluster.ranges]]), and an ingress node starts only with addresses of them: give it an address of a range, or a range that holds this one",
                    node.name
                ));
            }
        }
    }
    refusals
}

pub(crate) fn hosts_by_target(spec: &ClusterSpec) -> BTreeMap<String, String> {
    spec.control
        .iter()
        .map(|node| (node.name.clone(), format!("machine at {}", node.ssh)))
        .chain(
            spec.worker
                .iter()
                .map(|node| (node.name.clone(), format!("machine at {}", node.ssh))),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| (node.name.clone(), format!("machine at {}", node.ssh))),
        )
        .collect()
}

pub(crate) fn reached_by_host(
    hosts: &BTreeMap<String, String>,
    addresses: &[(String, String)],
    listens: &[(String, IpAddr)],
) -> Vec<String> {
    let said: Vec<&str> = addresses
        .iter()
        .filter_map(|(name, _)| hosts.get(name).map(String::as_str))
        .collect();
    if said.len() == addresses.len() && crate::one_host::all_on_one(&said) {
        return Vec::new();
    }
    let listen = |name: &str| {
        listens
            .iter()
            .find(|(node, _)| node == name)
            .map(|(_, at)| *at)
    };
    let mut refusals = Vec::new();
    for (index, (name, at)) in addresses.iter().enumerate() {
        for (other, other_at) in &addresses[index + 1..] {
            let (Some(host), Some(other_host)) = (hosts.get(name), hosts.get(other)) else {
                continue;
            };
            if host != other_host || !host.starts_with("machine ") || at != other_at {
                continue;
            }
            let (Some(one), Some(two)) = (listen(name), listen(other)) else {
                continue;
            };
            if one == two || one.is_unspecified() || two.is_unspecified() {
                continue;
            }
            refusals.push(format!(
                "{name} and {other} are both reached at {at}, and every node takes ports {} and {} there: give one of them an address of its own (`at`, or `listen`)",
                virtax_cluster::ports::NODES,
                virtax_cluster::ports::REPLICA,
            ));
        }
    }
    refusals
}

/// Two nodes at one address that are not on one host, as the hosts themselves tell it, both named. Nodes on one host
/// are not refused here; whether they listen at one address is [`listens_by_host`]'s to refuse.
pub(crate) fn addresses_by_host(
    hosts: &BTreeMap<String, String>,
    addresses: &[(String, String)],
) -> Vec<String> {
    let mut refusals = Vec::new();
    for (index, (name, at)) in addresses.iter().enumerate() {
        for (other, other_at) in &addresses[index + 1..] {
            if at == other_at
                && let (Some(host), Some(other_host)) = (hosts.get(name), hosts.get(other))
                && host != other_host
            {
                refusals.push(format!(
                    "nodes '{name}' and '{other}' are both at {at} but are not on one host: two hosts cannot be at one address"
                ));
            }
        }
    }
    refusals
}

/// What the hosts the preflight found say against the workers' endpoints, given each node's host
/// as the host itself tells it: two nodes on one host share its one endpoint, so they may not say
/// two.
pub(crate) fn endpoints_by_host(
    hosts: &BTreeMap<String, String>,
    endpoints: &BTreeMap<String, Endpoint>,
) -> Vec<String> {
    let mut refusals = Vec::new();
    let mut by_host: BTreeMap<&str, Vec<(&str, &Endpoint)>> = BTreeMap::new();
    for (name, endpoint) in endpoints {
        if let Some(host) = hosts.get(name) {
            by_host
                .entry(host.as_str())
                .or_default()
                .push((name.as_str(), endpoint));
        }
    }
    for said in by_host.values() {
        for pair in said.windows(2) {
            let ((first, one), (second, other)) = (pair[0], pair[1]);
            if one != other {
                refusals.push(format!(
                    "nodes '{first}' and '{second}' are on one host and say two endpoints in a fabric: a host has one endpoint, so they say the same, or one of them says it"
                ));
            }
        }
    }
    refusals
}

/// A host's check, before it is changed, that installing the packages a node of `role` needs from its distribution
/// would bring it no kernel and no newer C library (a run never upgrades a host by the way).
pub(crate) fn packages_check(role: &str) -> String {
    let functions = [
        "packaging",
        "base_packages",
        "not_installed",
        "side_upgrades",
        "no_side_upgrade",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    format!(
        "{functions}# shellcheck disable=SC2046\nno_side_upgrade $(not_installed $(base_packages {role})) || exit 1\n"
    )
}

/// A host's check that its GNU C library is as new as the release's programs need (`needed`, from the release's
/// manifest), refused in words before any host is changed; nothing for a release that does not say.
pub(crate) fn glibc_check(needed: Option<&str>) -> String {
    let Some(needed) = needed else {
        return String::new();
    };
    format!(
        r#"needed={needed}
have=$(getconf GNU_LIBC_VERSION 2>/dev/null | awk '{{print $2}}')
if [ -z "$have" ]; then
    echo "this host has no GNU C library that getconf can tell, and virtax's programs need glibc $needed or later" >&2
    exit 1
fi
if [ "$(printf '%s
' "$needed" "$have" | sort -V | head -n 1)" != "$needed" ]; then
    echo "this host has glibc $have, and virtax's programs need $needed or later" >&2
    exit 1
fi
"#,
        needed = shell_quote(needed)
    )
}

/// A host's check that the release carries virtax's programs for its architecture, and that its C library is as new
/// as they need there; refused in words before any host is changed.
pub(crate) fn host_check(version: &str, carried: &[(Architecture, Option<&str>)]) -> String {
    let mut script = format!(
        "release={}\ncase \"$(uname -m)\" in\n",
        shell_quote(version)
    );
    for (architecture, glibc) in carried {
        script.push_str(&format!(
            "{})\n{}    ;;\n",
            architecture.machine(),
            glibc_check(*glibc)
        ));
    }
    let words: Vec<&str> = carried
        .iter()
        .map(|(architecture, _)| architecture.word())
        .collect();
    let carries = match words.split_last() {
        None => String::from("for no architecture this installer knows"),
        Some((last, [])) => format!("for {last} alone"),
        Some((last, rest)) => format!("for {} and {last} alone", rest.join(", ")),
    };
    script.push_str(&format!(
        r#"*)
    echo "this host is $(uname -m), and release $release carries virtax's programs {carries}: install a release that carries this host's architecture" >&2
    exit 1
    ;;
esac
"#
    ));
    script
}

/// A host's check that it is of a kind the installer knows, as it says of itself (its id, or an id it says it is
/// like): a distribution of Debian's family (debian or ubuntu) that installs packages with apt and dpkg, or of
/// Fedora's and RHEL's (fedora or rhel) with dnf and rpm. Any other is refused as not known; the kernel decides the
/// rest. Read from `$osrelease` (the host's /etc/os-release, else /usr/lib/os-release,
/// unless a test gives another).
pub(crate) const DISTRIBUTION_CHECK: &str = r#"if [ -z "${osrelease:-}" ]; then
    osrelease=/etc/os-release
    [ -r "$osrelease" ] || [ ! -r /usr/lib/os-release ] || osrelease=/usr/lib/os-release
fi
if [ ! -r "$osrelease" ]; then
    echo "there is no /etc/os-release on this host (nor /usr/lib/os-release) to say which distribution it is: the installer knows Debian's family (Ubuntu, Debian and what is built on them) and Fedora's and RHEL's (Fedora, RHEL and what is built on them)" >&2
    exit 1
fi
os_id=$( [ -r "$osrelease" ] && . "$osrelease" && echo "${ID:-}" || true)
os_like=$( [ -r "$osrelease" ] && . "$osrelease" && echo "${ID_LIKE:-}" || true)
family=""
for word in $os_id $os_like; do
    case $word in
    debian | ubuntu) [ -n "$family" ] || family=debian ;;
    fedora | rhel) [ -n "$family" ] || family=fedora ;;
    esac
done
known="it knows Debian's family (Ubuntu, Debian and what is built on them) and Fedora's and RHEL's (Fedora, RHEL and what is built on them)"
case $family in
debian) tools="apt-get dpkg" ;;
fedora) tools="dnf rpm" ;;
*)
    if [ -z "$os_id" ]; then
        echo "this host does not say which distribution it is ($osrelease names none), which the installer needs: $known" >&2
    elif [ -z "$os_like" ]; then
        echo "this host is $os_id, which the installer does not know yet: $known" >&2
    else
        named=$(echo $os_like | awk '{ for (i = 1; i <= NF; i++) printf "%s%s", (i == 1 ? "" : (i == NF ? " and " : ", ")), $i }')
        echo "this host is $os_id, of the family of $named, which the installer does not know yet: $known" >&2
    fi
    exit 1
    ;;
esac
for tool in $tools; do
    command -v "$tool" >/dev/null 2>&1 || {
        case $family in
        debian) echo "this host is $os_id, of Debian's family, and has no $tool: the installer installs packages with apt and dpkg" >&2 ;;
        fedora) echo "this host is $os_id, of Fedora's and RHEL's family, and has no $tool: the installer installs packages with dnf and rpm" >&2 ;;
        esac
        exit 1
    }
done
"#;

/// Looks at one host before any is changed; what the host says it is, its machine id and the id
/// of the boot it runs, so that two nodes on one host are told from the host itself: hosts cloned
/// with one machine id still run boots of their own. A host that says neither is taken as a host
/// of its own.
async fn preflight_host(
    name: &str,
    target: &str,
    worker_kernel: Option<&str>,
    checks: &str,
) -> Result<HostLooked> {
    let mut script = String::from(
        r#"set -eu
sudo -n true >/dev/null 2>&1 || { echo "passwordless sudo is required" >&2; exit 1; }
"#,
    );
    script.push_str(DISTRIBUTION_CHECK);
    script.push_str(
        r#"command -v systemctl >/dev/null 2>&1 || { echo "systemd (systemctl) is required" >&2; exit 1; }
"#,
    );

    if let Some(kernel_check) = worker_kernel {
        script.push_str(
            r#"[ -e /dev/kvm ] || { echo "/dev/kvm is missing on worker host" >&2; exit 1; }
"#,
        );
        script.push_str(WAY_BACK_CHECK);
        script.push_str(kernel_check);
    }
    script.push_str(checks);
    script.push_str(
        "echo \"host $(cat /etc/machine-id 2>/dev/null) $(cat /proc/sys/kernel/random/boot_id 2>/dev/null)\"\n",
    );
    script
        .push_str("echo \"memory $(awk '/^MemTotal:/ { print $2 }' /proc/meminfo 2>/dev/null)\"\n");

    let output = ssh::run_stdin(target, "sh -s", script.as_bytes())
        .await
        .with_context(|| format!("preflight failed on node '{name}' ({target})"))?;
    let host = output
        .stdout
        .lines()
        .rev()
        .find_map(|line| line.strip_prefix("host "))
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map_or_else(|| format!("node {name}"), |host| format!("machine {host}"));
    let memory = output
        .stdout
        .lines()
        .rev()
        .find_map(|line| line.strip_prefix("memory "))
        .and_then(|kib| kib.trim().parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024));
    println!("  ok: {name} ({target})");
    for warning in warnings(&output.stdout) {
        println!("  warning: {name} ({target}): {warning}");
    }
    let disk = crate::disk::disk_look(&output.stdout);
    Ok(HostLooked { host, memory, disk })
}

/// What the preflight found of the host a node is on: the host, as the host
/// tells it, its memory as the kernel counts it (MemTotal), and for a worker
/// the room of its layers' file system, when it says them.
pub(crate) struct HostLooked {
    host: String,
    memory: Option<u64>,
    /// What a worker's host said of the file system its layers are on.
    disk: Option<crate::disk::DiskLook>,
}

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// The floors of a host's memory (installer:enoughMemory), the least its nodes
/// run in and what is recommended: 512 MiB and 1 GiB for a control or an
/// ingress node, 2 GiB and 4 GiB where a worker is among the host's nodes.
const FLOORS: [(bool, u64, u64); 2] = [(false, 512 * MIB, GIB), (true, 2 * GIB, 4 * GIB)];

/// Whether `memory`, as the kernel counts it, is a host's `size`: the kernel
/// does not count what it and the machine's firmware keep for themselves, so a
/// host of 2 GiB says some 1.9 GiB (a Raspberry Pi's less, for its graphics);
/// 7/8 of a size counts as having it.
fn has(memory: u64, size: u64) -> bool {
    memory >= size / 8 * 7
}

/// A size as a person says it: MiB under a GiB, GiB with a tenth above.
pub(crate) fn shown(bytes: u64) -> String {
    match bytes < GIB {
        true => format!("{} MiB", bytes / MIB),
        false => {
            let tenths = (u128::from(bytes) * 10 + u128::from(GIB / 2)) / u128::from(GIB);
            match tenths % 10 {
                0 => format!("{} GiB", tenths / 10),
                tenth => format!("{}.{tenth} GiB", tenths / 10),
            }
        }
    }
}

/// The nodes a host carries, named: "node 'a'", "nodes 'a' and 'b'", "nodes 'a', 'b' and 'c'".
fn named(nodes: &[&str]) -> String {
    let quoted: Vec<String> = nodes.iter().map(|node| format!("'{node}'")).collect();
    match quoted.as_slice() {
        [one] => format!("node {one}"),
        [rest @ .., last] => format!("nodes {} and {last}", rest.join(", ")),
        [] => String::new(),
    }
}

/// What the hosts' memory says against the nodes each carries
/// (installer:enoughMemory): a host below the least its nodes run in is
/// refused, one below what is recommended is said, with how little it leaves
/// for machines where a worker is, and the run goes on. A host that did not
/// say its memory is not judged.
pub(crate) fn memory_by_host(
    spec: &ClusterSpec,
    hosts: &BTreeMap<String, String>,
    memory: &BTreeMap<String, u64>,
) -> (Vec<String>, Vec<String>) {
    let workers: BTreeSet<&str> = spec.worker.iter().map(|node| node.name.as_str()).collect();
    let mut by_host: BTreeMap<&str, (Vec<&str>, Option<u64>)> = BTreeMap::new();
    let names = spec
        .control
        .iter()
        .map(|node| node.name.as_str())
        .chain(workers.iter().copied())
        .chain(spec.ingress.iter().map(|node| node.name.as_str()));
    for name in names {
        let Some(host) = hosts.get(name) else {
            continue;
        };
        let (nodes, said) = by_host.entry(host.as_str()).or_default();
        nodes.push(name);
        *said = said.or(memory.get(name).copied());
    }
    let (mut refused, mut below) = (Vec::new(), Vec::new());
    for (nodes, said) in by_host.values() {
        let Some(have) = *said else {
            continue;
        };
        let worker = nodes.iter().any(|node| workers.contains(node));
        let Some(&(_, least, recommended)) = FLOORS.iter().find(|(with, ..)| *with == worker)
        else {
            continue;
        };
        let (who, kind) = (
            named(nodes),
            match worker {
                true => "a host where a worker is",
                false => "a host of a control or an ingress node",
            },
        );
        let are = match nodes.len() {
            1 => "is",
            _ => "are",
        };
        if !has(have, least) {
            refused.push(format!(
                "{who} {are} on a host with {} of memory, and {kind} needs {} at the least: give the host more memory, or put {} on a host that has it",
                shown(have),
                shown(least),
                match nodes.len() {
                    1 => "it",
                    _ => "them",
                }
            ));
        } else if !has(have, recommended) {
            let left = match worker {
                true => format!(
                    ": about {} is left for machines once the system and the node's own programs have theirs",
                    shown(have.saturating_sub(GIB))
                ),
                false => String::new(),
            };
            below.push(format!(
                "{who} {are} on a host with {} of memory, below the {} recommended for {kind}{left}",
                shown(have),
                shown(recommended)
            ));
        }
    }
    (refused, below)
}

/// What a host needs for itself beside its worker's keep (worker:keep): 2 GiB, or a sixteenth of its memory where
/// that is more.
pub(crate) fn host_s_own(memory: u64) -> u64 {
    (2 * GIB).max(memory / 16)
}

/// What each worker's `put_away.keep` leaves its host, as the host's memory said (worker:keep): a keep above the host's
/// memory less what the host needs for itself is said, with the host, the keep and the most it may be, and the run
/// goes on. A worker without a keep, or whose host did not say its memory, is not judged.
pub(crate) fn keep_by_host(spec: &ClusterSpec, memory: &BTreeMap<String, u64>) -> Vec<String> {
    spec.worker
        .iter()
        .filter_map(|node| {
            let keep = node.put_away.as_ref()?.keep?.0;
            let have = *memory.get(&node.name)?;
            let own = host_s_own(have);
            let most = have.saturating_sub(own);
            (keep > most).then(|| {
                format!(
                    "worker '{}' ({}) has put_away.keep {} on a host with {} of memory, which leaves the host less than the {} it needs for itself (2 GiB, or a sixteenth of its memory where that is more): give it a keep of at most {}, or leave keep unset",
                    node.name,
                    node.ssh,
                    shown(keep),
                    shown(have),
                    shown(own),
                    shown_at_most(most)
                )
            })
        })
        .collect()
}

/// The least keep the host module takes (worker:keep): two of its pages of 4 KiB, which it alone works in, as one
/// touch of a machine's memory may take two.
pub(crate) const LEAST_KEEP: u64 = 2 * 4096;

/// Each worker whose machines' keep is under [`LEAST_KEEP`] (worker:keep): with less every touch of a machine waits
/// for room for ever. Refused before any host is changed, in the worker's own words: a keep set so, and a put_away
/// without a keep on a host whose memory leaves its machines under that, each naming the host, the keep and the
/// host's memory. A worker without put_away is not judged, nor one without a keep whose host did not say its memory.
pub(crate) fn keep_refused(spec: &ClusterSpec, memory: &BTreeMap<String, u64>) -> Vec<String> {
    spec.worker
        .iter()
        .filter_map(|node| {
            let put_away = node.put_away.as_ref()?;
            let have = memory.get(&node.name).copied();
            match put_away.keep {
                Some(keep) => (keep.0 < LEAST_KEEP).then(|| {
                    format!(
                        "worker '{}' ({}): put_away.keep is {} bytes on {}, under the {LEAST_KEEP} bytes the host module takes at the least (two pages: one touch of a machine's memory may take two, and with less every touch would wait for room for ever): give it a larger keep; the installer changes nothing",
                        node.name,
                        node.ssh,
                        keep.0,
                        match have {
                            Some(have) => format!("a host with {} of memory", shown(have)),
                            None => "a host that did not say its memory".to_owned(),
                        }
                    )
                }),
                None => {
                    let have = have?;
                    let own = host_s_own(have);
                    (have.saturating_sub(own) < LEAST_KEEP).then(|| {
                        format!(
                            "worker '{}' ({}): put_away is set with no keep on a host with {} of memory, which the host needs for itself ({}: 2 GiB, or a sixteenth of its memory where that is more), so this host is too small for put_away: give it more memory, or set put_away.keep; the installer changes nothing",
                            node.name,
                            node.ssh,
                            shown(have),
                            shown(own)
                        )
                    })
                }
            }
        })
        .collect()
}

/// A size as [`shown`] says it, its tenths of a GiB rounded down, for a most that must not be said larger than it is.
fn shown_at_most(bytes: u64) -> String {
    match bytes < GIB {
        true => shown(bytes),
        false => shown(bytes / (GIB / 10) * (GIB / 10)),
    }
}

/// What a worker host's preflight says of the host's check of a packet's
/// way back: the worker turns it off for its own taps and tunnel, which
/// does nothing while the check for every device is strict.
const WAY_BACK_CHECK: &str = r#"[ "$(cat /proc/sys/net/ipv4/conf/all/rp_filter 2>/dev/null)" != 1 ] || echo "warning: net.ipv4.conf.all.rp_filter is 1, so the kernel checks each packet's way back strictly on every device and machines on this worker will reach no host service, nothing of the host and nothing outside; set it to 0 or 2 (sysctl -w net.ipv4.conf.all.rp_filter=2, and the same in a file of /etc/sysctl.d to keep it after a reboot)"
"#;

/// The lines a host's preflight printed as warnings, without their mark.
fn warnings(stdout: &str) -> impl Iterator<Item = &str> {
    stdout
        .lines()
        .filter_map(|line| line.strip_prefix("warning: "))
}

async fn install_controls(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    base_url: &str,
    version: &str,
) -> Result<()> {
    for (node, files) in spec.control.iter().zip(&rendered.controls) {
        let probe = probe_control(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe control node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: control node '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }
        println!(
            "virtax-install: converging control node '{}' on {} ({})...",
            node.name,
            node.ssh,
            probe.summary()
        );
        let control_changed = ssh::write_root_file(
            &node.ssh,
            "/etc/virtax/control.toml",
            &files.control_toml,
            "0600",
        )
        .await?;
        let console_changed = ssh::write_root_file(
            &node.ssh,
            "/etc/virtax/console.env",
            &files.console_env,
            "0644",
        )
        .await?;
        let mut restarts = Vec::new();
        if control_changed {
            restarts.push("virtax-control.service");
        }
        if console_changed {
            restarts.push("virtax-console.service");
        }
        run_node_installer(&node.ssh, "control", base_url, version, &restarts, None).await?;
        wait_for_tcp(&node.ssh, &node.at, virtax_control_api::PORT, &node.name).await?;
    }
    Ok(())
}

async fn ensure_operator_key(spec: &ClusterSpec, state: &mut ClusterState) -> Result<()> {
    if state.api_key.is_some() {
        return Ok(());
    }
    let first = spec
        .control
        .first()
        .context("cluster has no control nodes")?;
    println!(
        "virtax-install: minting operator API key on '{}'...",
        first.name
    );

    let key = mint_key(first, 60).await?;
    state.save_api_key(&key)?;
    println!(
        "  saved operator API key to {}",
        state.api_key_path().display()
    );
    Ok(())
}

/// An operator's API key made through control node `first` as it runs, tried for up to `seconds`.
async fn mint_key(first: &crate::spec::ControlNode, seconds: u32) -> Result<String> {
    let cmd = format!(
        r#"sudo bash -euo pipefail -c '
for _ in $(seq 1 {seconds}); do
    if key=$(/usr/local/bin/virtax-control --config /etc/virtax/control.toml key --name virtax-install 2>/dev/null) && [ -n "$key" ]; then
        printf "%s\n" "$key"
        exit 0
    fi
    sleep 1
done
echo "failed to mint operator API key via virtax-control" >&2
exit 1
'"#
    );
    let output = ssh::run(&first.ssh, &cmd)
        .await
        .with_context(|| format!("failed to mint operator API key on '{}'", first.name))?;
    let key = output.stdout.trim();
    if key.is_empty() {
        bail!("virtax-control returned an empty operator API key");
    }
    Ok(key.to_owned())
}

async fn reconcile_workers(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    plan: &ReconcilePlan,
    base_url: &str,
    version: &str,
    session: &ControlSession,
    drain_timeout: Duration,
) -> Result<()> {
    let by_name: BTreeMap<&str, (&crate::spec::WorkerNode, &RenderedWorker)> = spec
        .worker
        .iter()
        .zip(&rendered.workers)
        .map(|(node, files)| (node.name.as_str(), (node, files)))
        .collect();

    // 1. Add and join new workers first so capacity is online before draining any existing or removed worker.
    for name in &plan.workers_to_add {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("worker '{name}' missing from cluster spec"))?;
        println!(
            "virtax-install: adding worker node '{}' on {}...",
            node.name, node.ssh
        );
        let restarts = write_worker_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "worker", base_url, version, &restarts, None).await?;
        wait_for_tcp(
            &node.ssh,
            &node.at.to_string(),
            virtax_cluster::ports::WORKERS,
            &node.name,
        )
        .await?;

        let joined = session
            .join_worker(
                &node.name,
                &node.at.to_string(),
                runs_release(&node.ssh, "worker", version).await,
            )
            .await?;
        if joined {
            println!("  joined worker '{}' to cluster", node.name);
        } else {
            println!("  worker '{}' is already a cluster member", node.name);
        }
        wait_for_worker_ready(session, node).await?;
        println!("  worker '{}' is healthy and ready", node.name);
    }

    // 2. Converge existing workers one by one, skipping unchanged ones and draining before any upgrade/restart.
    for name in &plan.workers_existing {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("worker '{name}' missing from cluster spec"))?;
        let probe = probe_worker(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe worker node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: worker '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }

        if probe.needs_drain() {
            println!(
                "virtax-install: upgrading worker '{}' on {} ({})...",
                node.name,
                node.ssh,
                probe.summary()
            );

            let current_nodes = session.nodes().await?;
            let was_serving = current_nodes
                .members
                .iter()
                .find(|member| {
                    member_name_and_kind(member) == Some((node.name.as_str(), MemberKind::Worker))
                })
                .is_some_and(|member| member.membership() == Membership::Serving);

            let drain_began = Instant::now();
            session
                .drain_and_wait(&node.name, DrainFor::Update, drain_timeout)
                .await?;
            wait_until_worker_holds_nothing(
                &node.ssh,
                &node.name,
                drain_began + drain_timeout,
                drain_timeout,
            )
            .await?;

            let restarts = write_worker_configs(&node.ssh, files).await?;
            let left = (drain_began + drain_timeout).saturating_duration_since(Instant::now());
            run_node_installer(
                &node.ssh,
                "worker",
                base_url,
                version,
                &restarts,
                Some(left),
            )
            .await?;
            wait_for_tcp(
                &node.ssh,
                &node.at.to_string(),
                virtax_cluster::ports::WORKERS,
                &node.name,
            )
            .await?;
            wait_for_worker_ready(session, node).await?;

            if was_serving {
                session.undrain_worker(&node.name).await?;
                println!("  undrained worker '{}'", node.name);
            } else {
                println!(
                    "  worker '{}' was already drained before rollout; leaving it drained (run 'vx node undrain {}' to return it to service)",
                    node.name, node.name
                );
            }
        } else {
            println!(
                "virtax-install: converging worker '{}' on {} ({})...",
                node.name,
                node.ssh,
                probe.summary()
            );
            run_node_installer(&node.ssh, "worker", base_url, version, &[], None).await?;
            wait_for_tcp(
                &node.ssh,
                &node.at.to_string(),
                virtax_cluster::ports::WORKERS,
                &node.name,
            )
            .await?;
            wait_for_worker_ready(session, node).await?;
        }
    }

    // 3. Drain and leave workers removed from cluster.toml.
    for name in &plan.workers_to_remove {
        println!("virtax-install: removing worker '{name}' (no longer in cluster.toml)...");
        let drain_began = Instant::now();
        session
            .drain_and_wait(name, DrainFor::Removal, drain_timeout)
            .await?;
        let control = spec
            .control
            .iter()
            .find(|control| control.name == session.leader_name())
            .or_else(|| spec.control.first())
            .context("the cluster file names no control node to ask what a worker holds")?;
        let left = leave_once_it_holds_nothing(
            name,
            drain_began + drain_timeout,
            drain_timeout,
            Holding {
                apart: HOLDS_APART,
                poll: HOLDS_POLL,
            },
            || async {
                Ok(StillHeld {
                    disks: disks_held_on(control, name).await?,
                    arriving: session.arriving_from(name).await?,
                })
            },
            || session.leave(name),
        )
        .await?;
        if left {
            println!("  worker '{name}' left cluster");
        } else {
            println!("  worker '{name}' was already removed from cluster");
        }
    }

    Ok(())
}

/// What a worker itself still holds of any machine, as install-node.sh's
/// `worker_holds` reads it on the host.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct WorkerHolds {
    pub machines: String,
    pub regions: String,
    pub taps: String,
}

impl WorkerHolds {
    pub(crate) fn parse(said: &str) -> Result<Self> {
        let mut holds = WorkerHolds::default();
        let mut seen = BTreeSet::new();
        for line in said.lines() {
            let Some((what, value)) = line.split_once('\t') else {
                continue;
            };
            let value = value.trim().to_owned();
            match what {
                "held" => holds.machines = value,
                "regions" => holds.regions = value,
                "taps" => holds.taps = value,
                _ => continue,
            }
            seen.insert(what.to_owned());
        }
        if seen.len() != 3 {
            bail!("the worker did not say what it holds: {}", said.trim());
        }
        Ok(holds)
    }

    /// Nothing of any machine: no machine in held.json, no region in the
    /// host module, no tap of a machine. A holding that could not be read
    /// ("?") is never nothing; regions "-" is a host module too old to say,
    /// where held.json and the taps decide alone.
    pub(crate) fn is_nothing(&self) -> bool {
        self.machines.is_empty()
            && matches!(self.regions.as_str(), "0" | "-")
            && self.taps.is_empty()
    }

    pub(crate) fn summary(&self) -> String {
        let mut parts = Vec::new();
        if !self.machines.is_empty() {
            parts.push(format!("machines in held.json: {}", self.machines));
        }
        if !matches!(self.regions.as_str(), "0" | "-") {
            parts.push(format!("regions in the host module: {}", self.regions));
        }
        if !self.taps.is_empty() {
            parts.push(format!("taps of machines: {}", self.taps));
        }
        parts.join("; ")
    }
}

/// The script that reads what a worker holds: install-node.sh's own
/// `worker_holds`, so that the installer and the node look at the same things.
pub(crate) fn worker_holds_script() -> Result<String> {
    let start = INSTALL_NODE_SCRIPT
        .find("worker_holds() {")
        .context("install-node.sh has no worker_holds")?;
    let end = start
        + INSTALL_NODE_SCRIPT[start..]
            .find("\n}\n")
            .context("install-node.sh's worker_holds has no end")?
        + 3;
    Ok(format!(
        "set -uo pipefail\n{}worker_holds\n",
        &INSTALL_NODE_SCRIPT[start..end]
    ))
}

/// Waits until worker `name` itself holds nothing of any machine, seen twice
/// [`HOLDS_APART`] apart, before anything of it is stopped or changed: the
/// cluster calls a worker drained from the moment its last machine's move is
/// agreed, while the worker may still hold that machine still and whole until
/// the worker it moved to runs it. Not reached by `deadline`, the run stops
/// and the worker stays draining and unchanged.
async fn wait_until_worker_holds_nothing(
    target: &str,
    name: &str,
    deadline: Instant,
    timeout: Duration,
) -> Result<()> {
    let script = worker_holds_script()?;
    let mut nothing_since: Option<Instant> = None;
    let mut said: Option<String> = None;
    loop {
        let output = ssh::run_stdin(target, "sudo bash -s", script.as_bytes())
            .await
            .with_context(|| format!("reading what worker '{name}' holds"))?;
        let holds = WorkerHolds::parse(&output.stdout)
            .with_context(|| format!("reading what worker '{name}' holds"))?;
        if holds.is_nothing() {
            match nothing_since {
                Some(since) if since.elapsed() >= HOLDS_APART => {
                    println!("  worker '{name}' holds nothing of any machine");
                    return Ok(());
                }
                Some(_) => {}
                None => nothing_since = Some(Instant::now()),
            }
        } else {
            nothing_since = None;
            let summary = holds.summary();
            if said.as_deref() != Some(summary.as_str()) {
                println!(
                    "  worker '{name}' is drained and still holds {summary}; waiting for it to give that up"
                );
                said = Some(summary);
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out after {}s waiting for worker '{name}' to drain: the cluster calls it drained, and it still holds {}; worker remains in draining state and unchanged (run 'vx node undrain {name}' to restore placement)",
                timeout.as_secs(),
                match holds.is_nothing() {
                    true => String::from("nothing only since a moment ago, not yet seen twice"),
                    false => holds.summary(),
                }
            );
        }
        tokio::time::sleep(HOLDS_POLL).await;
    }
}

/// How far apart two looks must both find a worker holding nothing, and how
/// often to look.
pub(crate) struct Holding {
    pub(crate) apart: Duration,
    pub(crate) poll: Duration,
}

/// The disks the cluster records worker `name` as having open or still
/// holding, as `virtax-control layers` on control node `control` says them:
/// what `leave` would clear without asking. Asking a control node that does
/// not lead is safe: its state may be a few entries behind the leader's, and
/// the two looks [`HOLDS_APART`] apart that the wait needs cover that.
async fn disks_held_on(control: &crate::spec::ControlNode, name: &str) -> Result<Vec<String>> {
    let output = ssh::run(
        &control.ssh,
        "sudo /usr/local/bin/virtax-control --config /etc/virtax/control.toml layers",
    )
    .await
    .with_context(|| {
        format!(
            "asking control node '{}' which disks worker '{name}' holds",
            control.name
        )
    })?;
    disks_held_by(&output.stdout, name)
}

/// The disks of `virtax-control layers`'s words that worker `name` has open
/// or still holds, each once, in the order said. The words are read as
/// operator.rs's `shown` prints them, and nothing else: for each disk a
/// `DISK`, an `OPEN` and a `HELD` line, the `LAYER\tIS\tWHOLE\tSEGMENTS`
/// header and its layers' lines, a blank line between two disks; no words
/// at all is no disk. Anything else is refused, so that an answer that
/// cannot be read is never read as holding nothing.
pub(crate) fn disks_held_by(said: &str, name: &str) -> Result<Vec<String>> {
    enum Next {
        Disk,
        Open,
        Held,
        Header,
        Layers,
    }
    let unread = |number: usize, line: &str, why: &str| {
        anyhow!(
            "cannot read what virtax-control layers said: line {number}, {line:?}, {why}; the answer was:\n{said}"
        )
    };
    let worker_of = |number: usize, line: &str, field: &str| -> Result<Option<String>> {
        match line
            .strip_prefix(field)
            .and_then(|rest| rest.strip_prefix('\t'))
        {
            Some("") => Err(unread(number, line, "it names no worker")),
            Some(worker) if worker.contains('\t') => {
                Err(unread(number, line, "it has more than two fields"))
            }
            Some("-") => Ok(None),
            Some(worker) => Ok(Some(worker.to_owned())),
            None => Err(unread(number, line, &format!("it is not the {field} line"))),
        }
    };
    let mut next = Next::Disk;
    let mut disk = String::new();
    let mut held: Vec<String> = Vec::new();
    for (at, line) in said.lines().enumerate() {
        let number = at + 1;
        next = match next {
            Next::Disk => match line.strip_prefix("DISK\t") {
                Some(named) if !named.is_empty() && !named.contains('\t') => {
                    disk = named.to_owned();
                    Next::Open
                }
                _ => {
                    return Err(unread(
                        number,
                        line,
                        "a disk's words begin with its DISK line",
                    ));
                }
            },
            Next::Open | Next::Held => {
                let field = match next {
                    Next::Open => "OPEN",
                    _ => "HELD",
                };
                if worker_of(number, line, field)?.as_deref() == Some(name) && !held.contains(&disk)
                {
                    held.push(disk.clone());
                }
                match next {
                    Next::Open => Next::Held,
                    _ => Next::Header,
                }
            }
            Next::Header => match line {
                "LAYER\tIS\tWHOLE\tSEGMENTS" => Next::Layers,
                _ => return Err(unread(number, line, "it is not the layers' header")),
            },
            Next::Layers if line.is_empty() => Next::Disk,
            Next::Layers => match line.split('\t').collect::<Vec<_>>().as_slice() {
                [layer, "live", "-", segments] | [layer, "frozen", "yes" | "no", segments]
                    if !layer.is_empty() && segments.parse::<u64>().is_ok() =>
                {
                    Next::Layers
                }
                _ => return Err(unread(number, line, "it is not a layer's line")),
            },
        };
    }
    match next {
        Next::Disk if said.is_empty() => Ok(held),
        Next::Layers => Ok(held),
        _ => Err(anyhow!(
            "cannot read what virtax-control layers said: it ends in the middle of a disk's words; the answer was:\n{said}"
        )),
    }
}

/// What the cluster records a worker taken out of the cluster file as still
/// holding: the disks it has open or holds, and the machines arriving from
/// it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StillHeld {
    pub(crate) disks: Vec<String>,
    pub(crate) arriving: Vec<String>,
}

impl StillHeld {
    fn is_nothing(&self) -> bool {
        self.disks.is_empty() && self.arriving.is_empty()
    }

    fn summary(&self) -> String {
        let mut parts = Vec::new();
        if !self.disks.is_empty() {
            parts.push(format!("the disks {}", self.disks.join(", ")));
        }
        if !self.arriving.is_empty() {
            parts.push(format!(
                "the machines {}, still arriving where they moved from it",
                self.arriving.join(", ")
            ));
        }
        parts.join(", and ")
    }
}

/// Makes worker `name`, drained and taken out of the cluster file, leave only
/// once the cluster records it holding nothing, seen twice `holding.apart`
/// apart, and `leave` would clear what it holds without asking. A machine
/// that stopped leaves its disks held until the worker says it let them go.
/// A machine that moved is the worker it went to's from the switch on, its
/// disks open and held there, while the worker it came from still holds it
/// still and whole until it runs where it went: so it is waited for as
/// arriving, not as a disk. Not reached by `deadline`, as when the worker is
/// dead, the run stops there, says what it still holds, and the worker is
/// not made to leave; nor is it when `look` cannot say. Whether it left, as
/// `leave` says.
pub(crate) async fn leave_once_it_holds_nothing<Look, Looked, Leave, Left>(
    name: &str,
    deadline: Instant,
    timeout: Duration,
    holding: Holding,
    mut look: Look,
    leave: Leave,
) -> Result<bool>
where
    Look: FnMut() -> Looked,
    Looked: Future<Output = Result<StillHeld>>,
    Leave: FnOnce() -> Left,
    Left: Future<Output = Result<bool>>,
{
    let mut nothing_since: Option<Instant> = None;
    let mut said: Option<StillHeld> = None;
    loop {
        let held = look().await?;
        if held.is_nothing() {
            match nothing_since {
                Some(since) if since.elapsed() >= holding.apart => {
                    println!("  worker '{name}' holds no disk, and no machine arrives from it");
                    return leave().await;
                }
                Some(_) => {}
                None => nothing_since = Some(Instant::now()),
            }
        } else {
            nothing_since = None;
            if said.as_ref() != Some(&held) {
                println!(
                    "  worker '{name}' is drained and still holds {}; waiting for it to let go",
                    held.summary()
                );
                said = Some(held.clone());
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out after {}s waiting for worker '{name}' to let go of what it holds before it leaves: the cluster calls it drained, and it still holds {}; it was not made to leave and remains drained (a worker that is dead never lets go: bring it back, or run 'vx node undrain {name}' to keep it)",
                timeout.as_secs(),
                match held.is_nothing() {
                    true => String::from("nothing only since a moment ago, not yet seen twice"),
                    false => held.summary(),
                }
            );
        }
        tokio::time::sleep(holding.poll).await;
    }
}

/// Where a worker's host keeps what its endpoint in a fabric is; there only on a host that has one.
pub(crate) const ENDPOINT_ENV: &str = "/etc/virtax/endpoint.env";

async fn write_worker_configs(target: &str, files: &RenderedWorker) -> Result<Vec<&'static str>> {
    let worker_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/worker.toml",
        &files.worker_toml,
        "0600",
    )
    .await?;
    let storage_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/storage.toml",
        &files.storage_toml,
        "0600",
    )
    .await?;
    if storage_toml_changed {
        ssh::run(
            target,
            &format!(
                "sudo install -d -m 0700 -- {}",
                ssh::shell_quote(&files.storage_local)
            ),
        )
        .await?;
    }
    let worker_env_changed =
        ssh::write_root_file(target, "/etc/virtax/worker.env", &files.worker_env, "0644").await?;
    let endpoint_changed = match &files.endpoint_env {
        Some(endpoint_env) => {
            ssh::write_root_file(target, ENDPOINT_ENV, endpoint_env, "0644").await?
        }
        None => {
            let output = ssh::run(target, &format!("sudo rm -fv -- {ENDPOINT_ENV}")).await?;
            !output.stdout.trim().is_empty()
        }
    };

    let mut restarts = Vec::new();
    if endpoint_changed {
        restarts.push("virtax-speaker.service");
    }
    if storage_toml_changed {
        restarts.push("virtax-storage.service");
    }
    if worker_toml_changed || worker_env_changed {
        restarts.push("virtax-worker.service");
    }
    Ok(restarts)
}

async fn reconcile_ingress(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    plan: &ReconcilePlan,
    base_url: &str,
    version: &str,
    session: &ControlSession,
) -> Result<()> {
    let by_name: BTreeMap<&str, (&crate::spec::IngressNode, &RenderedIngress)> = spec
        .ingress
        .iter()
        .zip(&rendered.ingress)
        .map(|(node, files)| (node.name.as_str(), (node, files)))
        .collect();

    for name in &plan.ingress_to_add {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("ingress '{name}' missing from cluster spec"))?;
        println!(
            "virtax-install: adding ingress node '{}' on {}...",
            node.name, node.ssh
        );
        let restarts = write_ingress_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "ingress", base_url, version, &restarts, None).await?;
        wait_for_ingress(node, spec.single_node.is_some()).await?;

        let claims = runs_release(&node.ssh, "ingress", version).await;
        let joined = session.join_ingress(&node.name, &node.at, claims).await?;
        if joined {
            println!("  joined ingress '{}' to cluster", node.name);
        } else {
            println!("  ingress '{}' is already a cluster member", node.name);
        }
        let holds = session
            .wait_for_ingress_holds(&node.name, &node.addresses, INGRESS_HOLDS_WITHIN)
            .await?;
        println!("  {}", ingress_ready_said(&node.name, &holds));
    }

    for name in &plan.ingress_existing {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("ingress '{name}' missing from cluster spec"))?;
        let probe = probe_ingress(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe ingress node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: ingress '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }
        println!(
            "virtax-install: converging ingress node '{}' on {} ({})...",
            node.name,
            node.ssh,
            probe.summary()
        );
        let restarts = write_ingress_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "ingress", base_url, version, &restarts, None).await?;
        wait_for_ingress(node, spec.single_node.is_some()).await?;
    }

    for name in &plan.ingress_to_remove {
        println!("virtax-install: removing ingress '{name}' (no longer in cluster.toml)...");
        if session.leave(name).await? {
            println!("  ingress '{name}' left cluster");
        } else {
            println!("  ingress '{name}' was already removed from cluster");
        }
    }

    Ok(())
}

/// Waits until an ingress node its install started listens where the cluster
/// reaches it, by the ingress's own program, so that a node whose program
/// does not run is never said to have joined: in the ingress's network
/// namespace on a single node's host (`single`), where it runs, and as long as
/// a worker's join is waited for, since the ingress first opens its keep and
/// replays its log.
async fn wait_for_ingress(node: &crate::spec::IngressNode, single: bool) -> Result<()> {
    let listens = node
        .listen
        .map_or_else(|| node.at.clone(), |listen| listen.to_string());
    let port = virtax_cluster::ports::REPLICA;
    let look = Look::Program {
        name: "virtax-ingress",
        namespace: single.then_some(crate::one_host::INGRESS_NAMESPACE),
    };
    let tries = u32::try_from(WORKER_READY_TIMEOUT.as_millis() / 500).unwrap_or(u32::MAX);
    ssh::run(&node.ssh, &listens_command(&listens, port, tries, look))
        .await
        .with_context(|| {
            format!(
                "ingress '{}' did not listen on {listens}:{port} within {} s: its program does not run, or is still starting (journalctl -u virtax-ingress on its host says which)",
                node.name,
                WORKER_READY_TIMEOUT.as_secs()
            )
        })?;
    Ok(())
}

async fn write_ingress_configs(target: &str, files: &RenderedIngress) -> Result<Vec<&'static str>> {
    let ingress_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/ingress.toml",
        &files.ingress_toml,
        "0600",
    )
    .await?;
    let ingress_env_changed = ssh::write_root_file(
        target,
        "/etc/virtax/ingress.env",
        &files.ingress_env,
        "0644",
    )
    .await?;
    let mut restarts = Vec::new();
    if ingress_toml_changed || ingress_env_changed {
        restarts.push("virtax-ingress.service");
    }
    Ok(restarts)
}

async fn run_node_installer(
    target: &str,
    role: &str,
    base_url: &str,
    version: &str,
    restarts: &[&str],
    drained: Option<Duration>,
) -> Result<()> {
    let mut cmd = format!(
        "sudo bash -s -- --role {} --base-url {} --version {}",
        shell_quote(role),
        shell_quote(base_url),
        shell_quote(version)
    );
    for service in restarts {
        cmd.push_str(" --restart ");
        cmd.push_str(&shell_quote(service));
    }
    if let Some(left) = drained {
        // Drained: what is left of the drain timeout is how long the node may
        // wait for its host module to hold nothing, when the module changes.
        cmd.push_str(&format!(" --drained --holds-wait {}", left.as_secs()));
    }
    let output = ssh::run_stdin(target, &cmd, INSTALL_NODE_SCRIPT.as_bytes())
        .await
        .with_context(|| format!("install-node.sh ({role}) failed on {target}"))?;
    for line in output.stdout.lines() {
        if !line.trim().is_empty() {
            println!("  {line}");
        }
    }
    Ok(())
}

pub(crate) fn sha256_hex(contents: &str) -> String {
    let digest = Sha256::digest(contents.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn file_check_snippet(path: &str, contents: &str, mode: &str, label: &str) -> String {
    let expected_sum = sha256_hex(contents);
    let expected_mode = mode.trim_start_matches('0');
    format!(
        "check_file {} {} {} {}\n",
        shell_quote(path),
        shell_quote(&expected_sum),
        shell_quote(expected_mode),
        shell_quote(label),
    )
}

const PROBE_HELPERS: &str = r#"set -eu
check_file() {
    path=$1
    want_sum=$2
    want_mode=$3
    label=$4
    if [ ! -f "$path" ]; then
        echo "drain:$label missing"
        return
    fi
    cur_sum=$(sha256sum "$path" | awk '{print $1}')
    cur_mode=$(stat -c '%a' "$path" 2>/dev/null || echo "")
    if [ "$cur_sum" != "$want_sum" ] || [ "$cur_mode" != "$want_mode" ]; then
        echo "drain:$label changed"
    fi
}
check_record() {
    record=$1
    want=$2
    label=$3
    if [ ! -s "$record" ]; then
        echo "drain:$label not installed"
        return
    fi
    cur=$(head -n 1 "$record" 2>/dev/null || echo "")
    if [ "$cur" != "$want" ]; then
        echo "drain:$label $cur -> $want"
        return
    fi
    if [ "$(sed -n '2,$p' "$record" | grep -c .)" = 0 ]; then
        echo "drain:an installed file that is not the release's own: none is recorded"
        return
    fi
    sed -n '2,$p' "$record" | while read -r sum file; do
        [ -z "$file" ] || [ "$(sha256sum 2>/dev/null <"$file" | cut -d' ' -f1)" = "$sum" ] ||
            echo "drain:an installed file that is not the release's own: $file"
    done
}
check_service() {
    unit=$1
    program=${2:-}
    if ! systemctl is-active --quiet "$unit" 2>/dev/null; then
        echo "start:$unit inactive"
    elif [ -n "$program" ] && runs_another "$unit" "$program"; then
        echo "drain:$unit runs another program than its file in place, $program"
    fi
}
"#;

/// The probe's helpers, with install-node.sh's own judgement of whether a service runs its program.
fn probe_start() -> String {
    format!(
        "{PROBE_HELPERS}{}",
        install_node_function("runs_another").unwrap_or_default()
    )
}

#[cfg(test)]
pub(crate) fn probe_helpers() -> String {
    probe_start()
}

pub(crate) fn control_probe_script(version: &str, files: &RenderedControl) -> String {
    let mut script = probe_start();
    script.push_str(&file_check_snippet(
        "/etc/virtax/control.toml",
        &files.control_toml,
        "0600",
        "control.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/console.env",
        &files.console_env,
        "0644",
        "console.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-control {} 'server release'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -x /usr/local/bin/virtax-control ] && [ -x /usr/local/bin/virtax-console ] || echo 'drain:control binaries missing'\n",
    );
    script.push_str("check_service virtax-control.service /usr/local/bin/virtax-control\n");
    script.push_str("check_service virtax-console.service /usr/local/bin/virtax-console\n");
    script
}

pub(crate) fn worker_probe_script(version: &str, files: &RenderedWorker) -> String {
    let mut script = probe_start();
    script.push_str(&file_check_snippet(
        "/etc/virtax/worker.toml",
        &files.worker_toml,
        "0600",
        "worker.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/storage.toml",
        &files.storage_toml,
        "0600",
        "storage.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/worker.env",
        &files.worker_env,
        "0644",
        "worker.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-worker {} 'server release'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -x /usr/local/bin/virtax-worker ] && [ -x /usr/local/bin/virtax-vmm ] && /sbin/modinfo -n virtax_host >/dev/null 2>&1 || echo 'drain:worker binaries or kmod missing'\n",
    );
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-guest-version {} 'guest bundle'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -f /usr/share/virtax/guest/manifest ] || echo 'drain:guest manifest missing'\n",
    );
    script.push_str(
        "grep -q '^virtax_host ' /proc/modules || echo 'drain:virtax_host module not loaded'\n",
    );
    script.push_str("mountpoint -q /sys/fs/bpf || echo 'start:/sys/fs/bpf not mounted'\n");
    script.push_str("check_service virtax-storage.service /usr/local/bin/virtax-worker\n");
    script.push_str("check_service virtax-worker.service /usr/local/bin/virtax-worker\n");
    // A worker that writes the table for the boot is of a release with the unit that loads it.
    script.push_str("[ ! -e /var/lib/virtax/worker/unanswered.nft ] || systemctl is-enabled --quiet virtax-unanswered.service 2>/dev/null || echo 'start:virtax-unanswered.service not enabled'\n");
    script.push_str(&endpoint_probe(files));
    script
}

/// What a worker's probe asks of its host's endpoint in a fabric: that the host is as the endpoint
/// needs, each thing it is not a reason to change the worker under a drain, and that the speaker
/// runs; for a worker without one, that its host keeps no endpoint file.
pub(crate) fn endpoint_probe(files: &RenderedWorker) -> String {
    let (Some(endpoint_env), Some((at, endpoint))) = (&files.endpoint_env, &files.endpoint) else {
        let functions = ["endpoint_links_marked", "endpoint_left"]
            .iter()
            .map(|name| install_node_function(name).unwrap_or_default())
            .collect::<String>();
        return format!(
            "[ ! -e {ENDPOINT_ENV} ] || echo 'drain:endpoint.env changed'\n{functions}endpoint_left '' | while read -r what; do echo \"drain:the host is not taken back from its endpoint: $what\"; done\n"
        );
    };
    let functions = [
        "endpoint_carried",
        "endpoint_routes",
        "endpoint_settings",
        "endpoint_links_marked",
        "endpoint_differs",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    let links = endpoint
        .links
        .iter()
        .map(|link| shell_quote(link.as_str()))
        .collect::<Vec<_>>()
        .join(" ");
    let mut script = file_check_snippet(ENDPOINT_ENV, endpoint_env, "0644", "endpoint.env");
    script.push_str(&functions);
    script.push_str(&format!(
        "endpoint_differs '' {} {} {links} | while read -r what; do echo \"drain:the host is not as its endpoint needs: $what\"; done\n",
        shell_quote(&at.to_string()),
        shell_quote(&endpoint.address.to_string()),
    ));
    script.push_str("check_service virtax-speaker.service /usr/local/bin/virtax-worker\n");
    script
}

pub(crate) fn ingress_probe_script(version: &str, files: &RenderedIngress) -> String {
    let mut script = probe_start();
    script.push_str(&file_check_snippet(
        "/etc/virtax/ingress.toml",
        &files.ingress_toml,
        "0600",
        "ingress.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/ingress.env",
        &files.ingress_env,
        "0644",
        "ingress.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-ingress {} 'server release'\n",
        shell_quote(version)
    ));
    script
        .push_str("[ -x /usr/local/bin/virtax-ingress ] || echo 'drain:ingress binary missing'\n");
    script.push_str("mountpoint -q /sys/fs/bpf || echo 'start:/sys/fs/bpf not mounted'\n");
    script.push_str("check_service virtax-ingress.service /usr/local/bin/virtax-ingress\n");
    // An ingress node that writes the table for the boot is of a release with the unit that loads it.
    script.push_str("[ ! -e /var/lib/virtax/ingress/unanswered.nft ] || systemctl is-enabled --quiet virtax-unanswered.service 2>/dev/null || echo 'start:virtax-unanswered.service not enabled'\n");
    script
}

pub(crate) fn parse_probe_output(stdout: &str) -> ProbeResult {
    let mut result = ProbeResult::default();
    for line in stdout.lines() {
        let trimmed = line.trim();
        let (reasons, reason) = match (
            trimmed.strip_prefix("drain:"),
            trimmed.strip_prefix("start:"),
        ) {
            (Some(reason), _) => (&mut result.drain_reasons, reason),
            (None, Some(reason)) => (&mut result.start_reasons, reason),
            (None, None) => continue,
        };
        if !reasons.iter().any(|known| known == reason) {
            reasons.push(reason.to_owned());
        }
    }
    result
}

async fn probe_control(
    target: &str,
    version: &str,
    files: &RenderedControl,
) -> Result<ProbeResult> {
    let script = control_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

async fn probe_worker(target: &str, version: &str, files: &RenderedWorker) -> Result<ProbeResult> {
    let script = worker_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

async fn probe_ingress(
    target: &str,
    version: &str,
    files: &RenderedIngress,
) -> Result<ProbeResult> {
    let script = ingress_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

/// How long a worker whose put-away file is being written may go on without its written figure moving before `up`
/// gives up on it (worker:keep's `into`): its writer says how far it is every 10 seconds, so a figure that stands
/// still this long is no writer's, whatever else holds the file's lock.
pub(crate) const WRITING_STILL: Duration = Duration::from_secs(60);

/// How often a worker's host is asked whether its put-away file is being written, and how often a write that goes
/// on is said.
const WRITING_LOOK: Duration = Duration::from_secs(10);
const WRITING_SAID: Duration = Duration::from_secs(30);

/// What a worker's host says of its put-away file at a look.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Writing {
    /// No program holds the file's lock: nothing writes it now.
    No,
    /// The worker holds the file's lock and writes it, with the figures of its last line of the kind, where it has
    /// said one.
    Yes {
        written: Option<u64>,
        size: Option<u64>,
    },
}

/// The host's look at the put-away file `file` of a worker (worker:keep's `into`): the worker holds an exclusive
/// lock on it (flock) for as long as it makes and writes it, which the kernel drops when the worker ends, so a
/// shared lock that cannot be had now means it writes. The figures are those of the last line the worker's program
/// running now said of it. `test -f` first, as flock(1) would make a file that is not there.
pub(crate) fn writing_look(file: &str) -> String {
    format!(
        r#"file={file}
if ! command -v flock >/dev/null 2>&1; then
    echo "unlooked: the host has no flock(1)"
elif ! sudo -n true 2>/dev/null; then
    echo "unlooked: sudo -n is refused there"
elif sudo -n test -f "$file" && ! sudo -n flock --nonblock --shared "$file" true 2>/dev/null; then
    pid=$(systemctl show -p MainPID --value virtax-worker.service 2>/dev/null)
    line=$(sudo -n journalctl _SYSTEMD_UNIT=virtax-worker.service "_PID=${{pid:-0}}" -o cat --no-pager 2>/dev/null | sed 's/\x1b\[[0-9;]*m//g' | grep 'is being written once' | tail -n 1)
    written=$(printf '%s\n' "$line" | sed -n 's/.*[[:space:]]written=\([0-9][0-9]*\).*/\1/p')
    size=$(printf '%s\n' "$line" | sed -n 's/.*[[:space:]]size=\([0-9][0-9]*\).*/\1/p')
    echo "writing ${{written:--}} ${{size:--}}"
else
    echo "not writing"
fi
"#,
        file = shell_quote(file)
    )
}

/// Why [`writing_look`] could not look at the file, where it says so: the wait is then the one of a worker that says
/// nothing.
pub(crate) fn unlooked(stdout: &str) -> Option<&str> {
    stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix("unlooked: "))
}

/// What [`writing_look`] printed.
pub(crate) fn writing_said(stdout: &str) -> Writing {
    let Some(rest) = stdout
        .lines()
        .rev()
        .find_map(|line| line.trim().strip_prefix("writing "))
    else {
        return Writing::No;
    };
    let mut figures = rest
        .split_whitespace()
        .map(|figure| figure.parse::<u64>().ok());
    Writing::Yes {
        written: figures.next().flatten(),
        size: figures.next().flatten(),
    }
}

/// The wait for a worker to be ready, as the looks at its put-away file go (worker:keep's `into`): a worker that says
/// nothing is given up on `quiet` after the wait began, or after it was last seen writing; one that writes is waited
/// for while its written figure moves, and given up on once it has stood still for `still`. While no figure has been
/// read at all (journald keeps none, or sudo is refused journalctl), a held lock is given up on no sooner than `quiet`
/// after the wait began, as before the wait looked at the file.
pub(crate) struct ReadyWait {
    name: String,
    file: Option<String>,
    quiet: Duration,
    still: Duration,
    began: Instant,
    since: Instant,
    written: Option<u64>,
    size: Option<u64>,
    moved: Option<Instant>,
    said: Option<Instant>,
}

/// What the wait does after a look.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Waits on, saying the line where there is one.
    Wait(Option<String>),
    /// Gives up, in these words.
    GiveUp(String),
}

impl ReadyWait {
    pub(crate) fn new(
        name: &str,
        file: Option<&str>,
        quiet: Duration,
        still: Duration,
        now: Instant,
    ) -> Self {
        Self {
            name: name.to_owned(),
            file: file.map(str::to_owned),
            quiet,
            still,
            began: now,
            since: now,
            written: None,
            size: None,
            moved: None,
            said: None,
        }
    }

    pub(crate) fn next(&mut self, now: Instant, writing: Writing) -> Next {
        let name = &self.name;
        match writing {
            Writing::No => {
                self.moved = None;
                match now.saturating_duration_since(self.since) >= self.quiet {
                    true => Next::GiveUp(format!(
                        "timed out waiting for worker '{name}' to report healthy capacity to cluster"
                    )),
                    false => Next::Wait(None),
                }
            }
            Writing::Yes { written, size } => {
                self.since = now;
                let moved = *self.moved.get_or_insert(now);
                self.size = size.or(self.size);
                let file = self.file.as_deref().unwrap_or("its put-away file");
                if written.is_some() && self.written != written {
                    self.written = written;
                    self.moved = Some(now);
                } else if self.written.is_none() {
                    if now.saturating_duration_since(self.began) >= self.quiet {
                        return Next::GiveUp(format!(
                            "worker '{name}' holds the lock on its put-away file {file}, and no figure of its writing could be read on its host for {} s: it is not waited for any longer (journalctl -u virtax-worker on its host says why)",
                            self.quiet.as_secs()
                        ));
                    }
                } else if now.saturating_duration_since(moved) >= self.still {
                    return Next::GiveUp(format!(
                        "worker '{name}' holds the lock on its put-away file {file} and has written no more of it for {} s{}: it is not waited for any longer (journalctl -u virtax-worker on its host says why)",
                        self.still.as_secs(),
                        figures(self.written, self.size)
                            .map_or_else(String::new, |at| format!(", at {at}"))
                    ));
                }
                let due = self
                    .said
                    .is_none_or(|said| now.saturating_duration_since(said) >= WRITING_SAID);
                match due {
                    true => {
                        self.said = Some(now);
                        Next::Wait(Some(format!(
                            "  worker '{name}' writes its put-away file once before it is ready{}",
                            figures(written, size).map_or_else(String::new, |at| format!(": {at}"))
                        )))
                    }
                    false => Next::Wait(None),
                }
            }
        }
    }
}

/// "12 of 25 GiB", where both figures are said.
fn figures(written: Option<u64>, size: Option<u64>) -> Option<String> {
    let (written, size) = (shown(written?), shown(size?));
    Some(
        match (written.strip_suffix(" GiB"), size.ends_with(" GiB")) {
            (Some(written), true) => format!("{written} of {size}"),
            _ => format!("{written} of {size}"),
        },
    )
}

/// Waits for the worker `node` to be ready (alive, with its capacity said), and, where it puts memory away, for as
/// long as its put-away file is being written ([`ReadyWait`]).
async fn wait_for_worker_ready(
    session: &ControlSession,
    node: &crate::spec::WorkerNode,
) -> Result<()> {
    let file = node
        .put_away
        .as_ref()
        .and_then(|put_away| put_away.file.to_str())
        .map(str::to_owned);
    let mut wait = ReadyWait::new(
        &node.name,
        file.as_deref(),
        WORKER_READY_TIMEOUT,
        WRITING_STILL,
        Instant::now(),
    );
    let mut looked: Option<Instant> = None;
    let mut writing = Writing::No;
    let mut unlooked_said = false;
    loop {
        if session.worker_ready_now(&node.name).await? {
            return Ok(());
        }
        let now = Instant::now();
        if let Some(file) = &file
            && looked.is_none_or(|looked| now.saturating_duration_since(looked) >= WRITING_LOOK)
        {
            looked = Some(now);
            writing = match ssh::run(&node.ssh, &writing_look(file)).await {
                Ok(output) => {
                    if let Some(why) = unlooked(&output.stdout)
                        && !std::mem::replace(&mut unlooked_said, true)
                    {
                        println!(
                            "  worker '{}': whether it writes its put-away file cannot be looked at ({why}): it is waited for as one that says nothing",
                            node.name
                        );
                    }
                    writing_said(&output.stdout)
                }
                Err(_) => Writing::No,
            };
        }
        match wait.next(now, writing) {
            Next::Wait(Some(line)) => println!("{line}"),
            Next::Wait(None) => {}
            Next::GiveUp(why) => bail!(why),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn wait_for_tcp(target: &str, host: &str, port: u16, node_name: &str) -> Result<()> {
    let cmd = listens_command(host, port, 120, Look::Any);
    ssh::run(target, &cmd)
        .await
        .with_context(|| format!("node '{node_name}' did not listen on {host}:{port}"))?;
    Ok(())
}

/// Whose listener the host's look waits for.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Look<'a> {
    /// Any program's.
    Any,
    /// The program `name`'s own, in the network namespace `namespace` when it
    /// runs in one (a single node's ingress), else in the host's.
    Program {
        name: &'a str,
        namespace: Option<&'a str>,
    },
}

/// The host's own look, every half second `tries` times, for a listener on
/// `host` and `port` (or on every address), whose `look` says: it ends 0 once
/// there is one.
pub(crate) fn listens_command(host: &str, port: u16, tries: u32, look: Look<'_>) -> String {
    const LOOK: &str = r#"host=$1; port=$2; tries=$3; program=$4; namespace=$5
host=$(printf '%s\n' "$host" | sed 's/[.]/\\./g')
at="(^|[[:space:]])(\[?$host\]?|\*|0\.0\.0\.0|\[::\]):$port([[:space:]]|$)"
for _ in $(seq 1 "$tries"); do
    if [ -z "$program" ]; then
        if ss -ltn | grep -qE "$at"; then exit 0; fi
    elif [ -z "$namespace" ]; then
        if sudo -n ss -ltnp | grep -E "$at" | grep -qF "((\"$program\","; then exit 0; fi
    elif sudo -n ss -N "$namespace" -ltnp | grep -E "$at" | grep -qF "((\"$program\","; then
        exit 0
    fi
    sleep 0.5
done
echo "timed out waiting for $1:$port" >&2
exit 1
"#;
    let (program, namespace) = match look {
        Look::Any => ("", ""),
        Look::Program { name, namespace } => (name, namespace.unwrap_or("")),
    };
    format!(
        "sh -eu -c {} _ {} {port} {tries} {} {}",
        shell_quote(LOOK),
        shell_quote(host),
        shell_quote(program),
        shell_quote(namespace),
    )
}

/// What the dry run says of each pool volume that is a bucket: its name and prefix, never its key.
pub(crate) fn dry_run_buckets(spec: &ClusterSpec) -> Vec<String> {
    let mut said = BTreeMap::new();
    for node in &spec.worker {
        for (name, pool) in &node.storage.pools {
            if let (
                Some(bucket),
                crate::spec::StoragePoolSpec::Bucket { prefix, .. }
                | crate::spec::StoragePoolSpec::GcsBucket { prefix, .. },
            ) = (pool.bucket_said(), pool)
            {
                said.entry(name.clone()).or_insert_with(|| {
                    format!(
                        "  pool {name}: store = \"{}\", bucket {}, prefix {prefix}",
                        bucket.store, bucket.bucket
                    )
                });
            }
        }
    }
    said.into_values().collect()
}

fn print_dry_run(spec: &ClusterSpec, state: &ClusterState, rendered: &RenderedCluster) {
    println!("virtax-install dry run succeeded!");
    println!("  release: {} ({})", spec.release.url, spec.release.version);
    println!("  state:   {}", state.dir().display());
    println!("  control: {} node(s)", rendered.controls.len());
    println!("  worker:  {} node(s)", rendered.workers.len());
    println!("  ingress: {} node(s)", rendered.ingress.len());
    for line in dry_run_buckets(spec) {
        println!("{line}");
    }
    for line in crate::firewall::dry_run(spec) {
        println!("{line}");
    }
    if let Some(line) = crate::firewall::dry_run_forward_path(spec) {
        println!("{line}");
    }
    if !(rendered.workers.is_empty() && rendered.ingress.is_empty()) {
        println!(
            "  forwarding: turned on where it is off on each worker's and ingress node's host (net.ipv4.ip_forward = 1, kept by /etc/sysctl.d/60-virtax-forward.conf); a host that forwards already is left as it is"
        );
    }
}

fn print_summary(
    spec: &ClusterSpec,
    state: &ClusterState,
    manifest: &ReleaseManifest,
    member_count: usize,
) {
    println!();
    println!("Virtax {} is up!", manifest.version);
    println!("  control nodes: {}", spec.control.len());
    println!("  joined learners: {member_count}");
    println!("  state directory: {}", state.dir().display());
    println!("  operator API key: {}", state.api_key_path().display());
    if let Some(first) = spec.control.first() {
        match first.api_listen_addr() {
            Ok(api) => println!("  control API for callers: {api}"),
            Err(_) => println!("  control API: {}:{}", first.at, virtax_control_api::PORT),
        }
        if let Ok(console_addr) = first.console_listen_addr() {
            println!("  web console: http://{console_addr}");
        }
    }
}

#[cfg(test)]
mod way_back_tests {
    use super::{WAY_BACK_CHECK, warnings};

    fn said_for(all: &str) -> Vec<String> {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("rp_filter");
        std::fs::write(&file, format!("{all}\n")).unwrap();
        let script = WAY_BACK_CHECK.replace(
            "/proc/sys/net/ipv4/conf/all/rp_filter",
            file.to_str().unwrap(),
        );
        let output = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(output.status.success(), "a warning refuses nothing");
        warnings(&String::from_utf8(output.stdout).unwrap())
            .map(str::to_owned)
            .collect()
    }

    #[cfg_attr(
        windows,
        ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
    )]
    #[test]
    fn a_worker_host_whose_check_for_every_device_is_strict_is_warned_of_by_name() {
        let said = said_for("1");
        assert_eq!(said.len(), 1);
        assert!(said[0].starts_with("net.ipv4.conf.all.rp_filter is 1"));
        assert!(said_for("0").is_empty());
        assert!(said_for("2").is_empty());
    }
}

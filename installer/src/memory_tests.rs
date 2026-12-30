//! A host is refused before anything is changed when it has less memory than
//! its nodes run in, 2 GiB where a worker is among them and 512 MiB for a
//! control or an ingress node, and said to be below what is recommended under
//! 4 GiB and 1 GiB (installer:enoughMemory). The kernel's count of a host's
//! memory is 7/8 of its size or more.

use std::collections::BTreeMap;

use crate::spec::ClusterSpec;
use crate::up::memory_by_host;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

fn spec() -> ClusterSpec {
    ClusterSpec::parse(
        r#"
[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.0/24"]

[[control]]
name = "ctl-0"
ssh = "c"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "w"
at = "10.0.0.2"
outside = "eth0"

[worker.storage.pools.local]
file = "/var/lib/virtax/pool.img"
size = "64GiB"

[[ingress]]
name = "ingress-0"
ssh = "i"
at = "10.0.0.3"
addresses = ["203.0.113.10"]
"#,
    )
    .expect("a cluster file")
}

/// The judgement of hosts as `placed` puts the nodes on them, each host with
/// the memory given: what is refused and what is said.
fn judged(placed: &[(&str, &[&str], Option<u64>)]) -> (Vec<String>, Vec<String>) {
    let (mut hosts, mut memory) = (BTreeMap::new(), BTreeMap::new());
    for (host, nodes, said) in placed {
        for node in *nodes {
            hosts.insert((*node).to_owned(), format!("machine {host}"));
            if let Some(said) = said {
                memory.insert((*node).to_owned(), *said);
            }
        }
    }
    memory_by_host(&spec(), &hosts, &memory)
}

const ALL: &[&str] = &["ctl-0", "worker-0", "ingress-0"];

#[test]
fn the_single_node_of_the_report_is_refused_with_what_it_has_and_needs() {
    let (refused, below) = judged(&[("one", ALL, Some(954 * MIB))]);
    assert_eq!(
        refused,
        [
            "nodes 'ctl-0', 'worker-0' and 'ingress-0' are on a host with 954 MiB of memory, and a host where a worker is needs 2 GiB at the least: give the host more memory, or put them on a host that has it"
        ]
    );
    assert!(below.is_empty());
}

#[test]
fn a_host_of_two_gib_as_the_kernel_counts_it_is_taken_and_said_to_leave_little_for_machines() {
    let (refused, below) = judged(&[("one", ALL, Some(1946 * MIB))]);
    assert!(refused.is_empty(), "{refused:?}");
    assert_eq!(
        below,
        [
            "nodes 'ctl-0', 'worker-0' and 'ingress-0' are on a host with 1.9 GiB of memory, below the 4 GiB recommended for a host where a worker is: about 922 MiB is left for machines once the system and the node's own programs have theirs"
        ]
    );
}

#[test]
fn a_control_or_an_ingress_host_has_floors_of_its_own_and_is_never_told_of_machines() {
    let (refused, below) = judged(&[
        ("c", &["ctl-0"], Some(400 * MIB)),
        ("w", &["worker-0"], Some(16 * GIB)),
        ("i", &["ingress-0"], Some(800 * MIB)),
    ]);
    assert_eq!(
        refused,
        [
            "node 'ctl-0' is on a host with 400 MiB of memory, and a host of a control or an ingress node needs 512 MiB at the least: give the host more memory, or put it on a host that has it"
        ]
    );
    assert_eq!(
        below,
        [
            "node 'ingress-0' is on a host with 800 MiB of memory, below the 1 GiB recommended for a host of a control or an ingress node"
        ]
    );
}

#[test]
fn hosts_with_room_are_taken_without_a_word_and_one_that_says_nothing_is_not_judged() {
    let (refused, below) = judged(&[
        ("c", &["ctl-0", "ingress-0"], Some(GIB)),
        ("w", &["worker-0"], Some(4 * GIB)),
    ]);
    assert!(
        refused.is_empty() && below.is_empty(),
        "{refused:?} {below:?}"
    );
    let (refused, below) = judged(&[("one", ALL, None)]);
    assert!(refused.is_empty() && below.is_empty());
}

#[test]
fn seven_eighths_of_a_size_as_the_kernel_counts_it_is_that_size() {
    let worker = |said| judged(&[("w", &["worker-0"], Some(said))]);
    assert!(worker(1792 * MIB).0.is_empty(), "7/8 of 2 GiB is 2 GiB");
    assert_eq!(worker(1791 * MIB).0.len(), 1, "less is not");
    assert!(worker(3584 * MIB).1.is_empty(), "7/8 of 4 GiB is 4 GiB");
    assert_eq!(worker(3583 * MIB).1.len(), 1);
}

/// The cluster's worker with `put_away.keep` set to `keep`, judged on a host
/// with `memory` of it: what preflight says of the keep.
fn keep_judged(keep: Option<&str>, memory: Option<u64>) -> Vec<String> {
    let put_away = match keep {
        Some(keep) => format!(
            "put_away = {{ file = \"/var/lib/virtax/put-away\", size = \"64GiB\", keep = \"{keep}\" }}\n"
        ),
        None => "put_away = { file = \"/var/lib/virtax/put-away\", size = \"64GiB\" }\n".to_owned(),
    };
    let file = format!(
        r#"
[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.0/24"]

[[control]]
name = "ctl-0"
ssh = "c"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "root@w"
at = "10.0.0.2"
outside = "eth0"
{put_away}
[worker.storage.pools.local]
file = "/var/lib/virtax/pool.img"
size = "64GiB"

[[ingress]]
name = "ingress-0"
ssh = "i"
at = "10.0.0.3"
addresses = ["203.0.113.10"]
"#
    );
    let spec = ClusterSpec::parse(&file).expect("a cluster file");
    let memory: BTreeMap<String, u64> = memory
        .map(|said| ("worker-0".to_owned(), said))
        .into_iter()
        .collect();
    crate::up::keep_by_host(&spec, &memory)
}

#[test]
fn a_keep_that_leaves_a_large_host_less_than_a_sixteenth_is_said_with_both_figures() {
    assert_eq!(
        keep_judged(Some("96GiB"), Some(100 * GIB)),
        [
            "worker 'worker-0' (root@w) has put_away.keep 96 GiB on a host with 100 GiB of memory, which leaves the host less than the 6.3 GiB it needs for itself (2 GiB, or a sixteenth of its memory where that is more): give it a keep of at most 93.7 GiB, or leave keep unset"
        ]
    );
    assert!(keep_judged(Some("93GiB"), Some(100 * GIB)).is_empty());
}

#[test]
fn a_keep_that_leaves_a_small_host_less_than_two_gib_is_said() {
    let said = keep_judged(Some("15GiB"), Some(16 * GIB));
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("less than the 2 GiB it needs for itself")
            && said[0].contains("at most 14 GiB"),
        "{said:?}"
    );
    assert!(keep_judged(Some("14GiB"), Some(16 * GIB)).is_empty());
}

#[test]
fn no_keep_or_no_memory_said_is_not_judged() {
    assert!(keep_judged(None, Some(4 * GIB)).is_empty());
    assert!(keep_judged(Some("96GiB"), None).is_empty());
}

/// What preflight refuses of the cluster's worker with `put_away.keep` set to
/// `keep` (none when None) on a host with `memory`.
fn keep_refused(keep: Option<&str>, memory: Option<u64>) -> Vec<String> {
    let put_away = match keep {
        Some(keep) => format!(
            "put_away = {{ file = \"/var/lib/virtax/put-away\", size = \"64GiB\", keep = \"{keep}\" }}\n"
        ),
        None => "put_away = { file = \"/var/lib/virtax/put-away\", size = \"64GiB\" }\n".to_owned(),
    };
    let file = format!(
        r#"
[[cluster.ranges]]
name = "hosts"
use = "hosts"
blocks = ["203.0.113.0/24"]

[[control]]
name = "ctl-0"
ssh = "c"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "root@w"
at = "10.0.0.2"
outside = "eth0"
{put_away}
[worker.storage.pools.local]
file = "/var/lib/virtax/pool.img"
size = "64GiB"

[[ingress]]
name = "ingress-0"
ssh = "i"
at = "10.0.0.3"
addresses = ["203.0.113.10"]
"#
    );
    let spec = ClusterSpec::parse(&file).expect("a cluster file");
    let memory: BTreeMap<String, u64> = memory
        .map(|said| ("worker-0".to_owned(), said))
        .into_iter()
        .collect();
    crate::up::keep_refused(&spec, &memory)
}

#[test]
fn a_host_of_two_gib_with_put_away_and_no_keep_is_refused_with_its_memory_and_what_it_needs() {
    assert_eq!(
        keep_refused(None, Some(2 * GIB)),
        [
            "worker 'worker-0' (root@w): put_away is set with no keep on a host with 2 GiB of memory, which the host needs for itself (2 GiB: 2 GiB, or a sixteenth of its memory where that is more), so this host is too small for put_away: give it more memory, or set put_away.keep; the installer changes nothing"
        ]
    );
    assert_eq!(
        keep_refused(None, Some(1946 * MIB)).len(),
        1,
        "as the kernel counts 2 GiB"
    );
    assert!(
        keep_refused(None, Some(4 * GIB)).is_empty(),
        "2 GiB left to its machines"
    );
    assert!(
        keep_refused(None, None).is_empty(),
        "a host that says no memory is not judged"
    );
}

#[test]
fn a_keep_under_two_pages_is_refused_and_one_of_two_pages_or_more_goes_on() {
    assert_eq!(
        keep_refused(None, Some(2 * GIB + 4096)).len(),
        1,
        "a host that leaves its machines one page"
    );
    assert!(
        keep_refused(None, Some(2 * GIB + 8192)).is_empty(),
        "a host that leaves its machines two pages"
    );
    assert_eq!(
        keep_refused(Some("4KiB"), Some(16 * GIB)),
        [
            "worker 'worker-0' (root@w): put_away.keep is 4096 bytes on a host with 16 GiB of memory, under the 8192 bytes the host module takes at the least (two pages: one touch of a machine's memory may take two, and with less every touch would wait for room for ever): give it a larger keep; the installer changes nothing"
        ]
    );
    assert_eq!(
        keep_refused(Some("4KiB"), None).len(),
        1,
        "a keep set so is refused whatever the host says"
    );
    assert!(keep_refused(Some("8KiB"), Some(16 * GIB)).is_empty());
    assert!(keep_refused(Some("8GiB"), Some(16 * GIB)).is_empty());
}

/// The refusal is among the preflight's, before its refusals stop the run:
/// `run` takes the preflight before any host is changed.
#[test]
fn a_keep_under_two_pages_is_among_the_refusals_that_stop_the_run_before_any_host_is_changed() {
    let up = include_str!("up.rs");
    let preflight = &up[up.find("async fn preflight(").expect("preflight")..];
    let refused = preflight
        .find("failed.extend(keep_refused(")
        .expect("the preflight refuses such a keep");
    let stops = preflight
        .find("preflight_refusal(failed)")
        .expect("the preflight's refusals stop the run");
    assert!(refused < stops);
}

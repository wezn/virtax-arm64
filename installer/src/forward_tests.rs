//! A worker's host and an ingress node's host are made to forward packets, now and after a restart, by a file of
//! virtax's own; a host that forwards already is left as it is, and a control node's host is not touched.

use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");

fn function(name: &str) -> &'static str {
    crate::up::install_node_function(name).unwrap_or_else(|| panic!("install-node.sh has {name}"))
}

/// Runs `ensure_forwarding` under `root`, whose ip_forward reads `forwards`: what it said.
fn ensure(root: &Path) -> String {
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\nsay() {{ printf '%s\\n' \"$*\"; }}\nforward_root={}\n{}\n{}\n{}\nensure_forwarding",
            root.display(),
            function("put_whole"),
            function("put_text"),
            function("ensure_forwarding"),
        ))
        .output()
        .expect("bash runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn host(forwards: &str) -> TempDir {
    let root = TempDir::new().expect("a root");
    std::fs::create_dir_all(root.path().join("proc/sys/net/ipv4")).expect("proc");
    std::fs::write(root.path().join("proc/sys/net/ipv4/ip_forward"), forwards).expect("ip_forward");
    root
}

const FILE: &str = "etc/sysctl.d/60-virtax-forward.conf";

#[test]
fn a_host_that_does_not_forward_is_made_to_now_and_after_a_restart_and_a_second_run_changes_nothing()
 {
    let root = host("0\n");
    assert_eq!(
        ensure(root.path()),
        "this host did not forward packets: forwarding turned on (net.ipv4.ip_forward = 1), and kept across a restart by /etc/sysctl.d/60-virtax-forward.conf"
    );
    let file = root.path().join(FILE);
    assert_eq!(
        std::fs::read_to_string(&file).expect("the file"),
        "net.ipv4.ip_forward = 1\n"
    );
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&file)
            .expect("the file")
            .permissions()
            .mode()
            & 0o777,
        0o644
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("proc/sys/net/ipv4/ip_forward"))
            .expect("ip_forward"),
        "1\n"
    );
    let written = std::fs::metadata(&file)
        .expect("the file")
        .modified()
        .expect("a time");
    assert_eq!(
        ensure(root.path()),
        "this host forwards packets already: left as it is"
    );
    assert_eq!(
        std::fs::metadata(&file)
            .expect("the file")
            .modified()
            .expect("a time"),
        written,
        "a second run changes nothing"
    );
}

#[test]
fn a_host_that_forwards_already_is_left_as_it_is_with_no_file_written() {
    let root = host("1\n");
    assert_eq!(
        ensure(root.path()),
        "this host forwards packets already: left as it is"
    );
    assert!(!root.path().join(FILE).exists());
    assert!(!root.path().join("etc").exists(), "nothing is made");
}

/// The worker's part and the ingress node's part make the host forward before any service starts; a control node's
/// part does not.
#[test]
fn only_a_worker_and_an_ingress_node_make_their_host_forward_and_before_they_start() {
    let calls: Vec<usize> = INSTALL_NODE
        .match_indices("\n    ensure_forwarding\n")
        .map(|(at, _)| at)
        .collect();
    assert_eq!(
        calls.len(),
        2,
        "one call in the worker's part, one in the ingress node's"
    );
    let worker = INSTALL_NODE
        .find("if [ \"$role\" = \"worker\" ]; then\n    put_text /etc/modules-load.d")
        .expect("the worker's part");
    let ingress = INSTALL_NODE
        .find("if [ \"$role\" = \"ingress\" ]; then\n    ensure_bpffs")
        .expect("the ingress node's part");
    let starts = INSTALL_NODE
        .find("\nensure_service() {")
        .expect("services start after");
    assert!(worker < calls[0] && calls[0] < ingress && ingress < calls[1] && calls[1] < starts);
    let control = INSTALL_NODE
        .find("case \"$role\" in\ncontrol)\n    if restarts_for_its_program")
        .expect("control's part");
    assert!(
        !INSTALL_NODE[..control]
            .contains("[ \"$role\" = \"control\" ]; then\n    ensure_forwarding")
    );
}

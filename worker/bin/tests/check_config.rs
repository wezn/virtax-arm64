#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

const WORKER: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\nnode_key = \"node\"\n\n[own]\nname = \"w\"\nat = \"10.0.0.2\"\n";

fn checked(text: &str, read_as: &[&str]) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("node.toml");
    std::fs::write(&file, text).unwrap();
    Command::new(env!("CARGO_BIN_EXE_virtax-worker"))
        .args(["check-config", "--config", file.to_str().unwrap()])
        .args(read_as)
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("the worker runs")
}

#[test]
fn check_config_says_ok_for_a_configuration_a_worker_and_a_storage_server_start_with() {
    let output = checked(WORKER, &[]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");
    let output = checked(
        "node = \"w\"\nlocal = \"/var/lib/w\"\n",
        &["--as", "storage"],
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");
}

#[test]
fn check_config_names_the_key_a_worker_cannot_use_and_none_of_the_values() {
    let output = checked(
        &WORKER.replace("[own]\n", "[own]\nput_away_soon = \"hunter2\"\n"),
        &[],
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.starts_with("error: "), "{said}");
    assert!(
        said.contains("put_away_soon") && said.contains("line"),
        "{said}"
    );
    assert!(!said.contains("hunter2"), "{said}");

    let output = checked(&WORKER.replace("name = \"w\"", "name = 7"), &[]);
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("invalid type, expected") && said.contains("line 6"),
        "{said}"
    );

    let output = checked(
        "node = \"w\"\nlocal = \"/var/lib/w\"\nchunk = \"hunter2\"\n",
        &["--as", "storage"],
    );
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("invalid type, expected"), "{said}");
    assert!(!said.contains("hunter2"), "{said}");
}

#[test]
fn check_config_reads_a_worker_s_endpoint_in_a_fabric_and_says_why_one_cannot_be() {
    let good =
        "\n[own.evpn]\nas = 4200001021\nendpoint = \"192.0.2.21\"\nlinks = [\"ens6f0np0\"]\n";
    let output = checked(&format!("{WORKER}{good}"), &[]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");
    let output = checked(
        &format!("{WORKER}{}", good.replace("192.0.2.21", "10.0.0.2")),
        &[],
    );
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("does not describe an endpoint in a fabric"),
        "{said}"
    );
}

/// The check an upgrade runs before it stops a worker refuses a node key no
/// call can carry, in the words a start would say, so that nothing of the
/// worker is stopped for a start that would be refused.
#[test]
fn check_config_refuses_a_node_key_no_call_can_carry_before_anything_stops() {
    let output = checked(
        &WORKER.replace("node_key = \"node\"", "node_key = \"no\\nde\""),
        &["--as", "worker"],
    );
    assert!(!output.status.success(), "{output:?}");
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.starts_with("error: cannot use ")
            && said.contains(
                "the node key (node_key in [common]) holds a character no call can carry"
            )
            && said.contains("the installer writes 64 hex characters"),
        "{said}"
    );
    assert!(
        !said.contains("no\nde") && !said.contains("no\\nde"),
        "{said}"
    );
}

//! Each host service runs as a system user of its own: a configuration in
//! which two host services' names would give one user does not read, for a
//! control node and for a worker alike, in words that name both.

use super::{Configuration, host_service_user};

fn file(names: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("node.toml");
    let mut text = String::from(
        "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\nnode_key = \"node\"\n",
    );
    for name in names {
        text.push_str(&format!(
            "\n[[common.host_services]]\nname = {}\nat = \"169.254.169.254\"\nimage = \"meta:1\"\n",
            toml::Value::String((*name).to_owned())
        ));
    }
    text.push_str("\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\n");
    std::fs::write(&path, text).expect("written");
    (directory, path)
}

/// The words as a start or `check-config` says them, every cause in turn.
fn said(error: &dyn std::error::Error) -> String {
    let mut said = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        said.push_str(": ");
        said.push_str(&next.to_string());
        cause = next.source();
    }
    said
}

#[test]
fn two_host_services_that_would_run_as_one_user_do_not_read_naming_both() {
    for (first, second, user) in [
        (
            "tenant-metrics-collector-east",
            "tenant-metrics-collector-west",
            "virtax-tenant-metrics-collector-",
        ),
        ("Mesh", "mesh", "virtax-mesh"),
        ("mesh.a", "mesh-a", "virtax-mesh-a"),
    ] {
        let (_directory, path) = file(&[first, second]);
        for refused in [
            Configuration::load(&path).expect_err("a control node's"),
            Configuration::load_worker(&path).expect_err("a worker's"),
        ] {
            assert_eq!(
                said(&refused),
                format!(
                    "cannot use {}: the host services {first:?} and {second:?} would run as one system user, {user}, and each host service runs as a user of its own: rename one of them (a service's user is virtax- and its name, lowercased, each character other than a-z, 0-9, - and _ made -, cut at 32 bytes)",
                    path.display()
                )
            );
        }
    }
}

#[test]
fn host_services_of_users_of_their_own_read() {
    let (_directory, path) = file(&[
        "mesh-a",
        "mesh_a",
        "tenant-metrics-east",
        "tenant-metrics-west",
    ]);
    assert!(Configuration::load(&path).is_ok());
    assert!(Configuration::load_worker(&path).is_ok());
    assert_eq!(host_service_user("Mesh.A"), "virtax-mesh-a");
    assert_eq!(host_service_user("mesh_a"), "virtax-mesh_a");
}

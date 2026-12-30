//! A configuration whose node key no call can carry does not read, for a
//! control node and for a worker alike, in words that name the key's place
//! and its fault and never the key; one that names no node key does not read
//! either.

use super::Configuration;

const OWN: &str = "\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\n";

fn file(node_key: Option<&str>) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("node.toml");
    let mut text = String::from("[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n");
    if let Some(node_key) = node_key {
        text.push_str(&format!(
            "node_key = {}\n",
            toml::Value::String(node_key.to_owned())
        ));
    }
    text.push_str(OWN);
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
fn a_node_key_no_call_can_carry_does_not_read_for_a_control_node_or_a_worker() {
    let (_directory, path) = file(Some("no\nde"));
    for refused in [
        Configuration::load(&path).expect_err("a control node's"),
        Configuration::load_worker(&path).expect_err("a worker's"),
    ] {
        assert_eq!(
            said(&refused),
            format!(
                "cannot use {}: the node key (node_key in [common]) holds a character no call can carry (a line's end, a carriage return or another control character other than a tab): set the same key of printable characters on every node; the installer writes 64 hex characters",
                path.display()
            )
        );
    }
    for taken in [
        "nöde",
        "no\tde",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    ] {
        let (_directory, path) = file(Some(taken));
        assert!(Configuration::load(&path).is_ok(), "{taken:?}");
        assert!(Configuration::load_worker(&path).is_ok(), "{taken:?}");
    }
}

#[test]
fn a_configuration_that_names_no_node_key_does_not_read() {
    let (_directory, path) = file(None);
    let refused = said(&Configuration::load_worker(&path).expect_err("refused"));
    assert!(
        refused.starts_with(&format!("cannot parse {}", path.display()))
            && refused.contains("missing field `node_key`"),
        "{refused}"
    );
}

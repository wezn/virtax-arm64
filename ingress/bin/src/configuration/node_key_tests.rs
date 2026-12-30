//! An ingress node's configuration whose node key no call can carry does
//! not read, in the words a control node's and a worker's say.

use super::*;

#[test]
fn an_ingress_configuration_whose_node_key_no_call_can_carry_does_not_read() {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("ingress.toml");
    let text = |node_key: &str| {
        format!(
            "[common]\ncontrols = [{{ name = \"ctl-0\", at = \"10.0.0.1\" }}]\nnode_key = {}\n\n[own]\nname = \"ingress-0\"\nat = \"10.0.0.3\"\n",
            toml::Value::String(node_key.to_owned())
        )
    };
    std::fs::write(&path, text("no\nde")).expect("written");
    let refused = match Configuration::load(&path) {
        Err(refused) => refused,
        Ok(_) => panic!("a node key no call can carry reads"),
    };
    assert_eq!(
        refused.to_string(),
        "the node key (node_key in [common]) holds a character no call can carry (a line's end, a carriage return or another control character other than a tab): set the same key of printable characters on every node; the installer writes 64 hex characters"
    );
    std::fs::write(&path, text("nöde")).expect("written");
    assert!(Configuration::load(&path).is_ok());
}

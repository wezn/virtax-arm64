//! A node whose configuration names a node key no call can carry as its
//! proof does not start, and says so; a key that was set is never dropped in
//! silence.

use super::*;

fn common(node_key: &str) -> Common {
    let mut text =
        String::from("controls = [{ name = \"ctl-0\", at = \"127.0.0.1\" }]\nkek = \"kek\"\n");
    text.push_str(&format!(
        "node_key = {}\n",
        toml::Value::String(node_key.to_owned())
    ));
    toml::from_str(&text).expect("the configuration reads")
}

fn worker() -> Node {
    Node::Learner(Learner::Worker(Worker {
        name: NodeName::from(String::from("worker-0")),
        at: NodeAddress::from(String::from("127.0.0.2")),
    }))
}

#[tokio::test]
async fn a_node_whose_node_key_no_call_can_carry_does_not_start() {
    let refused = match Cluster::new(worker(), common("node\n")) {
        Err(refused) => refused,
        Ok(_) => panic!("a node with a key no call can carry starts"),
    };
    assert!(matches!(refused, Unstarted::Proof(_)), "{refused:?}");
    let said = refused.to_string();
    assert!(
        said.contains("the configuration's node key cannot be carried as a call's proof"),
        "{said}"
    );
    for taken in [
        "nöde",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    ] {
        assert!(
            Cluster::new(worker(), common(taken)).is_ok(),
            "{taken:?} is a key a call carries"
        );
    }
}

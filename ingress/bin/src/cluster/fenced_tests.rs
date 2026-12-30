use super::*;

const VIEW: &str = r#"
    at = 3

    [[hosts]]
    id = "web"
    hostname = "app.example.com"
    mode = "pass"
    to = { machine = "m1", port = 8443 }
    from = ["10.64.0.9/32", "198.51.100.0/24"]

    [[ports]]
    address = "203.0.113.10"
    port = 2424
    protocol = "tcp"
    to = { machine = "m1", net = "eth0", port = 80 }
    from = ["10.64.0.0/16"]

    [[ports]]
    address = "203.0.113.10"
    port = 2425
    protocol = "tcp"
    to = { machine = "m1", net = "eth0", port = 81 }
"#;

fn machines(single_node: bool) -> Option<Machines> {
    Some(Machines {
        block: "10.64.0.0/10".parse().unwrap(),
        single_node,
    })
}

fn blocks(said: &[&str]) -> Option<Vec<AddressBlock>> {
    Some(said.iter().map(|block| block.parse().unwrap()).collect())
}

/// On a cluster of several nodes a machine's call arrives under its worker's
/// address: an entry of from inside the machines' block is taken out, and a
/// list it empties lets no one in; one open to everyone stays so.
#[test]
fn of_several_nodes_an_entry_inside_the_machines_block_lets_nothing_in() {
    let view: View = toml::from_str(VIEW).unwrap();
    let fenced = fenced(view, machines(false));
    assert_eq!(fenced.hosts[0].from, blocks(&["198.51.100.0/24"]));
    assert_eq!(fenced.ports[0].from, blocks(&[]), "emptied: no one");
    assert_eq!(fenced.ports[1].from, None, "everyone, as before");
    assert!(!crate::addresses::allowed(
        fenced.ports[0].from.as_deref(),
        "10.64.0.9".parse().unwrap()
    ));
}

/// On a single node a machine's call arrives with its own address: the
/// entries stay, for the edge's programs to judge by the frame.
#[test]
fn on_a_single_node_the_entries_stay() {
    let view: View = toml::from_str(VIEW).unwrap();
    assert_eq!(fenced(view.clone(), machines(true)), view);
    assert_eq!(fenced(view.clone(), None), view);
}

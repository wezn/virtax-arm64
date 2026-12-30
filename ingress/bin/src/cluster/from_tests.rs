use super::*;

fn host_from(from: &[&str]) -> proto::Host {
    proto::Host {
        id: "app".to_owned(),
        hostname: "app.example.com".to_owned(),
        mode: proto::Mode::Pass.into(),
        to: Some(proto::HostTarget {
            machine: "m1".to_owned(),
            port: 8443,
        }),
        from: from.iter().map(|block| (*block).to_owned()).collect(),
        ..Default::default()
    }
}

fn port_from(from: &[&str]) -> proto::PublicPort {
    proto::PublicPort {
        id: "prt_1".to_owned(),
        address: "203.0.113.10".to_owned(),
        port: 2424,
        from: from.iter().map(|block| (*block).to_owned()).collect(),
        ..Default::default()
    }
}

fn blocks(said: &[&str]) -> Option<Vec<AddressBlock>> {
    Some(said.iter().map(|block| block.parse().unwrap()).collect())
}

/// A block a cluster agreed before such blocks were refused, its address not
/// the block's first, is read as its network: the record stays, its callers
/// are judged by it, and no wider name takes them.
#[test]
fn a_block_whose_address_is_not_its_first_is_read_as_its_network() {
    let served = host(&host_from(&["10.50.0.6/24"])).expect("the host is served");
    assert_eq!(served.from, blocks(&["10.50.0.0/24"]));
    let served = port(&port_from(&["10.50.0.6/24", "192.0.2.0/24"])).expect("the port is carried");
    assert_eq!(served.from, blocks(&["10.50.0.0/24", "192.0.2.0/24"]));
}

/// A from that cannot be read lets no one in on the record's own name: the
/// record is not left out for it.
#[test]
fn a_from_that_cannot_be_read_lets_no_one_in_on_its_own_name() {
    let served = host(&host_from(&["192.0.2.0/24", "not a block"])).expect("the host is served");
    assert_eq!(served.from, blocks(&[]));
    assert!(!crate::addresses::allowed(
        served.from.as_deref(),
        "192.0.2.7".parse().unwrap()
    ));
    let served = port(&port_from(&["10.0.0.0/33"])).expect("the port is carried");
    assert_eq!(served.from, blocks(&[]));
}

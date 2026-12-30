//! What an ingress node serves of hosts, zones and certificates comes from
//! the state it learns, those kinds held as tables: every one of them, in
//! the order they were made (not the order of their ids), and a certificate
//! made from secrets opened from the store that keeps them.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{self, Change, change};
use virtax_cluster::{Cluster, Common, Learner, Node, NodeAddress, NodeName, Position, ports};
use virtax_machine::proto as model;

const PATIENCE: Duration = Duration::from_secs(20);

struct Up {
    cluster: Arc<Cluster>,
    stop: CancellationToken,
}

fn serve(cluster: &Arc<Cluster>, address: IpAddr, control: bool) -> CancellationToken {
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(address, ports::REPLICA),
        stop.clone(),
    ));
    if control {
        tokio::spawn(virtax_program::serve_tcp(
            Server::builder().add_service(cluster.nodes()),
            SocketAddr::new(address, ports::NODES),
            stop.clone(),
        ));
    }
    stop
}

async fn control(common: &Common, keep: &Path) -> Up {
    let control = common.controls[0].clone();
    let address: IpAddr = control.at.as_str().parse().expect("an IP address");
    let cluster = Arc::new(
        Cluster::start(Node::Control(control), common.clone(), &keep.join("ctl-0"))
            .await
            .expect("the control node starts"),
    );
    let stop = serve(&cluster, address, true);
    Up { cluster, stop }
}

fn ingress_node(at: Ipv4Addr) -> Learner {
    Learner::Ingress(virtax_cluster::Ingress {
        name: NodeName::from("virtax-ingress-0".to_owned()),
        at: NodeAddress::from(at.to_string()),
    })
}

async fn ingress(common: &Common, at: Ipv4Addr, keep: &Path) -> Up {
    let cluster = Arc::new(
        Cluster::start(
            Node::Learner(ingress_node(at)),
            common.clone(),
            &keep.join("ingress"),
        )
        .await
        .expect("the ingress node starts"),
    );
    let stop = serve(&cluster, at.into(), false);
    Up { cluster, stop }
}

async fn propose(cluster: &Cluster, change: change::Change) -> Position {
    let change = Change {
        change: Some(change),
    };
    tokio::time::timeout(PATIENCE, async {
        loop {
            match cluster.proposer().propose(change.clone()).await {
                Ok((at, _)) => return at,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("a change is agreed in time")
}

fn secret(name: &str) -> model::SecretRef {
    model::SecretRef {
        store: String::from("sto-1"),
        name: String::from(name),
    }
}

/// A certificate and its key for `www.a.example.test`, then for
/// `www.b.example.test`: a pair the ingress shows only when it is whole and
/// covers its host.
static PAIRS: std::sync::LazyLock<[(String, String); 2]> = std::sync::LazyLock::new(|| {
    ["www.a.example.test", "www.b.example.test"].map(|name| {
        let made = rcgen::generate_simple_self_signed(vec![String::from(name)]).expect("a pair");
        (made.cert.pem(), made.signing_key.serialize_pem())
    })
});

/// The changes that make a store, two zones, two certificates made from the
/// store's secrets and two hosts, each made after one whose id sorts after
/// its own.
fn names(kek: &virtax_cluster::configuration::SecretKey) -> Vec<change::Change> {
    let sealed = |plain: &str| virtax_cluster::kek::seal(kek, plain.as_bytes()).expect("sealed");
    let mut changes = vec![change::Change::CreateStore(proto::CreateStore {
        id: String::from("sto-1"),
        sealed: HashMap::from([
            (String::from("chain-b"), sealed(&PAIRS[1].0)),
            (String::from("key-b"), sealed(&PAIRS[1].1)),
            (String::from("chain-a"), sealed(&PAIRS[0].0)),
            (String::from("key-a"), sealed(&PAIRS[0].1)),
        ]),
        ..Default::default()
    })];
    for (zone, domain) in [("zon-b", "b.example.test"), ("zon-a", "a.example.test")] {
        changes.push(change::Change::CreateZone(proto::CreateZone {
            id: String::from(zone),
            domain: String::from(domain),
            ..Default::default()
        }));
    }
    for (certificate, hostname, chain, key) in [
        ("crt-b", "www.b.example.test", "chain-b", "key-b"),
        ("crt-a", "www.a.example.test", "chain-a", "key-a"),
    ] {
        changes.push(change::Change::GivenCertificate(proto::GivenCertificate {
            id: String::from(certificate),
            hostnames: vec![String::from(hostname)],
            certificate: Some(secret(chain)),
            key: Some(secret(key)),
            ..Default::default()
        }));
    }
    for (host, hostname, certificate) in [
        ("hst-b", "www.b.example.test", "crt-b"),
        ("hst-a", "www.a.example.test", "crt-a"),
    ] {
        changes.push(change::Change::CreateHost(proto::CreateHost {
            id: String::from(host),
            hostname: String::from(hostname),
            mode: proto::Mode::Http as i32,
            certificate: Some(proto::HostCertificate {
                choice: Some(proto::host_certificate::Choice::Certificate(String::from(
                    certificate,
                ))),
            }),
            ..Default::default()
        }));
    }
    changes
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ingress_node_serves_every_host_zone_and_certificate_in_the_order_of_their_ids() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let (control_at, ingress_at) = (Ipv4Addr::new(127, b, c, 51), Ipv4Addr::new(127, b, c, 52));
        let common: Common = toml::from_str(&format!(
            "controls = [{{ name = \"ctl-0\", at = \"{control_at}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
        ))
        .expect("the configuration reads");
        let kek = common.kek.clone().expect("a kek");
        let keep = tempfile::tempdir().expect("a directory");
        let control = control(&common, keep.path()).await;
        let node = ingress(&common, ingress_at, keep.path()).await;
        propose(
            &control.cluster,
            change::Change::RaiseRules(proto::RaiseRules { controls: Vec::new(), to: 4, judged: Vec::new() }),
        )
        .await;
        control
            .cluster
            .learns(&ingress_node(ingress_at))
            .await
            .expect("the leader takes the ingress node");
        let mut last = Position(0);
        for change in names(&kek) {
            last = propose(&control.cluster, change).await;
        }
        tokio::time::timeout(PATIENCE, node.cluster.repository().reached(last))
            .await
            .expect("the ingress node has it all")
            .expect("the ingress node is not held up");

        let stop = CancellationToken::new();
        let mut learned = virtax_ingress::cluster::learn(
            Arc::clone(node.cluster.repository()),
            Some(kek),
            Vec::new(),
            None,
            stop.clone(),
        );
        tokio::time::timeout(PATIENCE, async {
            while learned.borrow_and_update().at < last.0 {
                learned.changed().await.expect("the ingress node goes on learning");
            }
        })
        .await
        .expect("the ingress node serves what it learned");
        let view = learned.borrow().clone();
        let hosts: Vec<&str> = view.hosts.iter().map(|host| host.id.as_str()).collect();
        assert_eq!(hosts, ["hst-a", "hst-b"], "every host, in the order of their ids, as rules 5 holds them");
        let zones: Vec<&str> = view.zones.iter().map(|zone| zone.id.as_str()).collect();
        assert_eq!(zones, ["zon-a", "zon-b"], "every zone, in the order of their ids");
        let certificates: Vec<&str> = view
            .certificates
            .iter()
            .map(|certificate| certificate.id.as_str())
            .collect();
        assert_eq!(
            certificates,
            ["crt-a", "crt-b"],
            "every certificate, in the order of their ids"
        );
        assert!(
            view.certificates
                .iter()
                .map(|certificate| (certificate.chain.clone(), certificate.key.clone()))
                .eq(PAIRS.iter().cloned()),
            "each certificate's chain and key opened from the store's secrets"
        );
        stop.cancel();
        node.stop.cancel();
        control.stop.cancel();
    })
    .await
    .expect("the test finishes within two minutes");
}

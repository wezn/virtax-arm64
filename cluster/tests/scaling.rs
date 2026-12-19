use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use virtax_cluster::proto::{self, Change, change, reported};
use virtax_cluster::{Cluster, Common, Node, ports};
use virtax_machine::proto as model;

fn common(address: std::net::Ipv4Addr) -> Common {
    toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{address}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads")
}

fn change(change: change::Change) -> Change {
    Change {
        change: Some(change),
    }
}

fn report(what: reported::Reported) -> Change {
    change(change::Change::Reported(proto::Reported {
        reported: Some(what),
        ..Default::default()
    }))
}

async fn agreed(cluster: &Cluster, change: Change) {
    let (at, _) = cluster.proposer().propose(change).await.expect("agreed");
    cluster.repository().reached(at).await.expect("reached");
}

/// The changes that make machine `n`: its disk, ready, the machine on w1,
/// running, and four places held for the disk's live layer.
fn machine(n: usize) -> Vec<Change> {
    let disk = format!("dsk_{n:05}");
    let id = format!("mch_{n:05}");
    let mut changes = vec![
        change(change::Change::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        })),
        report(reported::Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        })),
        change(change::Change::CreateMachine(proto::CreateMachine {
            id: id.clone(),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: disk.clone(),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        })),
        report(reported::Reported::Transition(proto::Transition {
            machine: id,
            to: model::Phase::Running as i32,
            on: String::from("w1"),
        })),
    ];
    for s in 0..4u64 {
        changes.push(report(reported::Reported::Granted(reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-0"),
                at: ((n as u64) * 4 + s) << 26,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::Disk(format!("{disk}-live"))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        })));
    }
    changes
}

/// The middle of a change's round trip through the proposer, one at a time.
async fn round_trip(cluster: &Cluster, machine: &str) -> Duration {
    let mut took = Vec::new();
    for i in 0..100 {
        let started = Instant::now();
        agreed(
            cluster,
            report(reported::Reported::Transition(proto::Transition {
                machine: machine.to_owned(),
                to: if i % 2 == 0 {
                    model::Phase::Paused
                } else {
                    model::Phase::Running
                } as i32,
                on: String::from("w1"),
            })),
        )
        .await;
        took.push(started.elapsed());
    }
    took.sort();
    took[took.len() / 2]
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a probe: prints a change's round trip against the number of machines"]
async fn probe_a_change_s_round_trip_against_the_number_of_machines() {
    let keep = tempfile::tempdir().expect("a directory");
    let address = virtax_program::testing::loopback();
    let common = common(address);
    let cluster = Arc::new(
        Cluster::start(
            Node::Control(common.controls[0].clone()),
            common.clone(),
            keep.path(),
        )
        .await
        .expect("the node starts"),
    );
    let stop = CancellationToken::new();
    tokio::spawn(virtax_program::serve_tcp(
        Server::builder().add_service(cluster.replica()),
        SocketAddr::new(IpAddr::V4(address), ports::REPLICA),
        stop.clone(),
    ));
    while !cluster.is_leader() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    agreed(
        &cluster,
        change(change::Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    )
    .await;
    agreed(
        &cluster,
        change(change::Change::Capacity(proto::Capacity {
            node: String::from("w1"),
            cpus: 1_000_000,
            memory_total: 1 << 50,
            ..Default::default()
        })),
    )
    .await;
    let mut made = 0;
    for count in [50usize, 500, 2000, 5000] {
        let mut making = tokio::task::JoinSet::new();
        for n in made..count {
            let cluster = Arc::clone(&cluster);
            making.spawn(async move {
                for each in machine(n) {
                    let _ = cluster.proposer().propose(each).await;
                }
            });
            if making.len() >= 64 {
                making.join_next().await;
            }
        }
        making.join_all().await;
        made = count;
        let took = round_trip(&cluster, "mch_00000").await;
        let state = cluster.repository().agreed().1;
        let bytes = state.encoded_len();
        let copy = (*state).clone();
        let started = Instant::now();
        let equal = *state == copy;
        let compare = started.elapsed();
        assert!(equal);
        let started = Instant::now();
        let mut busy = tokio::task::JoinSet::new();
        for worker in 0..64usize {
            let cluster = Arc::clone(&cluster);
            busy.spawn(async move {
                for i in 0..10usize {
                    let machine = format!("mch_{:05}", (worker * 10 + i) % count);
                    let _ = cluster
                        .proposer()
                        .propose(report(reported::Reported::Transition(proto::Transition {
                            machine,
                            to: if i % 2 == 0 {
                                model::Phase::Paused
                            } else {
                                model::Phase::Running
                            } as i32,
                            on: String::from("w1"),
                        })))
                        .await;
                }
            });
        }
        busy.join_all().await;
        let saturated = started.elapsed();
        eprintln!(
            "CURVE machines={count} state_bytes={bytes} round_trip={took:?} compare={compare:?} saturated_640_changes={saturated:?} per_change={:?}",
            saturated / 640
        );
    }
    stop.cancel();
    cluster.stop().await;
}

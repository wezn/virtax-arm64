//! A machine made from a point through control's API, its blocks given
//! without a place, has each at the place the point's block of that name had,
//! in the machine the cluster records: what its worker is told, and from it
//! what the machine's init is told to keep mounted.

mod common;

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use tonic::transport::Channel;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, Learner, Placed, ProposeRequest, ReadyDisk, Reported, Segment, StoredLayerName, Taken,
    TakenDisk, TakenHere, Transition, UsageRequest, VolumesRequest, Worker, change, learner,
    reported, stored_layer_name, volumes_request,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::point::point_client::PointClient;
use virtax_control_api::{PORT, cluster, disk, machine, point};
use virtax_machine::proto::{
    BlockDevice, Device, FromOci, FromPoint, Inside, Phase, Run, Size, Start, device, start,
};
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);

type Up = NodesClient<
    tonic::service::interceptor::InterceptedService<Channel, virtax_cluster::proof::Carry>,
>;

fn configure(directory: &Path, address: Ipv4Addr) -> std::path::PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.join("keep").display()
        ),
    )
    .expect("the configuration is written");
    config
}

async fn led(api: &Channel, proof: &virtax_control_api::proof::Proof) {
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Ok(nodes) = cluster.nodes(cluster::NodesRequest {}).await
                && nodes.into_inner().leader.is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader is elected in time");
}

async fn report(up: &mut Up, what: reported::Reported) {
    up.propose(ProposeRequest {
        from: "worker-0".to_owned(),
        change: Some(Change {
            change: Some(change::Change::Reported(Reported {
                reported: Some(what),
                ..Default::default()
            })),
        }),
        trace: None,
    })
    .await
    .expect("the control node takes the report");
}

async fn ready(up: &mut Up, disk: &str) {
    report(
        up,
        reported::Reported::Ready(ReadyDisk {
            layer: String::new(),
            disk: disk.to_owned(),
            size: 0,
            says: None,
        }),
    )
    .await;
}

fn block(name: &str, disk: &str, at: Option<&str>) -> Device {
    Device {
        kind: Some(device::Kind::Block(BlockDevice {
            name: name.to_owned(),
            disk: disk.to_owned(),
            mount_at: at.map(str::to_owned),
        })),
    }
}

/// Each block of the machine as the cluster records it, with its place.
fn places(placed: &Placed) -> Vec<(String, Option<String>)> {
    placed
        .shape
        .iter()
        .flat_map(|shape| &shape.devices)
        .filter_map(|device| match &device.kind {
            Some(device::Kind::Block(block)) => Some((block.name.clone(), block.mount_at.clone())),
            _ => None,
        })
        .collect()
}

fn at(name: &str, place: Option<&str>) -> (String, Option<String>) {
    (name.to_owned(), place.map(str::to_owned))
}

#[tokio::test]
async fn a_machine_from_a_point_has_its_blocks_given_without_a_place_where_the_point_had_them() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().expect("the path is UTF-8")],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(
            nodes_at,
            NodeProof::new(Some(&key))
                .expect("a key a call can carry")
                .carry(),
        );
        ClusterClient::with_interceptor(api.clone(), proof.clone())
            .join(cluster::JoinRequest {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(Worker {
                        name: "worker-0".to_owned(),
                        at: "127.0.0.1".to_owned(),
                    })),
                }),
                applies: Some(virtax_cluster::APPLIES),
            })
            .await
            .unwrap();
        up.usage(UsageRequest {
            from: "worker-0".to_owned(),
            build: virtax_cluster::BUILD.to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();

        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let mut made = Vec::new();
        for _ in 0..4 {
            let disk = disks
                .create(disk::CreateRequest {
                    size: 1 << 30,
                    described: None,
                })
                .await
                .unwrap()
                .into_inner();
            ready(&mut up, &disk.id).await;
            made.push(disk.id);
        }
        let [root, data, logs, other] = <[String; 4]>::try_from(made).unwrap();

        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let template = machines
            .create(machine::CreateRequest {
                start: Some(Start {
                    from: Some(start::From::Oci(Box::new(FromOci {
                        interrupt_controller: None,
                        disk: root.clone(),
                        size: Some(Size {
                            cpus: 1,
                            memory: 1 << 30,
                            most: None,
                        }),
                        inside: Some(Inside {
                            run: Some(Run {
                                command: vec!["sleep".to_owned(), "infinity".to_owned()],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    }))),
                }),
                described: None,
                devices: vec![
                    block("data", &data, Some("/data")),
                    block("logs", &logs, None),
                    block("other", &other, Some("/srv")),
                ],
                on: Some("worker-0".to_owned()),
            })
            .await
            .unwrap()
            .into_inner();
        report(
            &mut up,
            reported::Reported::Transition(Transition {
                machine: template.id.clone(),
                to: Phase::Running as i32,
                on: "worker-0".to_owned(),
            }),
        )
        .await;
        let point = machines
            .capture(machine::CaptureRequest {
                machine: template.id.clone(),
                described: None,
            })
            .await
            .unwrap()
            .into_inner();
        let mut taken = Vec::new();
        for block in point
            .shape
            .iter()
            .flat_map(|shape| &shape.devices)
            .filter_map(|device| match &device.kind {
                Some(device::Kind::Block(block)) => Some(block),
                _ => None,
            })
        {
            let looked = up
                .volumes(VolumesRequest {
                    of: Some(volumes_request::Of::Disk(block.disk.clone())),
                })
                .await
                .unwrap()
                .into_inner();
            let top = looked
                .volumes
                .iter()
                .flat_map(|volume| &volume.chain)
                .rfind(|layer| !layer.live)
                .map(|layer| layer.layer.clone())
                .unwrap_or_default();
            taken.push(TakenDisk {
                name: block.name.clone(),
                volume: block.disk.clone(),
                top,
            });
        }
        report(
            &mut up,
            reported::Reported::Taken(TakenHere {
                point: point.id.clone(),
                of: Some(Taken {
                    memory: Vec::new(),
                    disks: taken,
                }),
                machine: String::new(),
            }),
        )
        .await;
        report(
            &mut up,
            reported::Reported::Granted(reported::Granted {
                runs: Vec::new(),
                granted: Some(Segment {
                    on: "pool-a".to_owned(),
                    at: 0,
                    r#use: None,
                }),
                to: Some(StoredLayerName {
                    name: Some(stored_layer_name::Name::State(point.id.clone())),
                }),
                by: "worker-0".to_owned(),
                also: Vec::new(),
            }),
        )
        .await;
        let mut granted = 0;
        for disk in &point.disks {
            let looked = up
                .volumes(VolumesRequest {
                    of: Some(volumes_request::Of::Disk(disk.disk.clone())),
                })
                .await
                .unwrap()
                .into_inner();
            for layer in looked
                .volumes
                .iter()
                .flat_map(|volume| &volume.chain)
                .filter(|layer| !layer.live && !layer.whole)
            {
                granted += 1;
                report(
                    &mut up,
                    reported::Reported::Granted(reported::Granted {
                        runs: Vec::new(),
                        granted: Some(Segment {
                            on: "pool-a".to_owned(),
                            at: granted << 26,
                            r#use: None,
                        }),
                        to: Some(StoredLayerName {
                            name: Some(stored_layer_name::Name::Disk(layer.layer.clone())),
                        }),
                        by: "worker-0".to_owned(),
                        also: Vec::new(),
                    }),
                )
                .await;
                report(
                    &mut up,
                    reported::Reported::Whole(StoredLayerName {
                        name: Some(stored_layer_name::Name::Disk(layer.layer.clone())),
                    }),
                )
                .await;
            }
        }
        report(&mut up, reported::Reported::Kept(point.id.clone())).await;

        let mut points = PointClient::with_interceptor(api.clone(), proof.clone());
        let got = points
            .get(point::GetRequest {
                point: point.id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(got.ready, "the point is ready: {got:?}");
        let copies = |data_at: Option<&'static str>| {
            let (mut disks, point) = (disks.clone(), point.clone());
            async move {
                let mut copied = std::collections::HashMap::new();
                for name in ["boot", "data", "logs", "other"] {
                    let own = point
                        .disks
                        .iter()
                        .find(|disk| disk.name == name)
                        .unwrap_or_else(|| panic!("the point has a disk {name}: {point:?}"));
                    let copy = disks
                        .copy(disk::CopyRequest {
                            disk: own.disk.clone(),
                            described: None,
                        })
                        .await
                        .unwrap_or_else(|refused| panic!("{name} is copied: {refused:?}"))
                        .into_inner();
                    copied.insert(name, copy.id);
                }
                machine::CreateRequest {
                    start: Some(Start {
                        from: Some(start::From::Point(FromPoint {
                            point: point.id.clone(),
                            disk: copied["boot"].clone(),
                        })),
                    }),
                    described: None,
                    devices: vec![
                        block("data", &copied["data"], data_at),
                        block("logs", &copied["logs"], None),
                        block("other", &copied["other"], None),
                    ],
                    on: Some("worker-0".to_owned()),
                }
            }
        };

        for (given, data) in [(None, "/data"), (Some("/other"), "/other")] {
            let copy = machines
                .create(copies(given).await)
                .await
                .unwrap()
                .into_inner();
            let recorded = machines
                .get(machine::GetRequest {
                    machine: copy.id.clone(),
                })
                .await
                .unwrap()
                .into_inner();
            let told = [
                at("boot", None),
                at("data", Some(data)),
                at("logs", None),
                at("other", Some("/srv")),
            ];
            assert_eq!(places(&copy), told, "data given at {given:?}");
            assert_eq!(places(&recorded), told, "data given at {given:?}");
        }
    })
    .await
    .expect("the test ends in time");
}

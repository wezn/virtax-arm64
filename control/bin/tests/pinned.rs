mod common;
mod worker_says;

use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, Learner, ProposeRequest, ReadyDisk, Reported, Worker, change, learner, reported,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::{PORT, cluster, disk};
use virtax_machine::proto::Pinned;
use virtax_program::testing::{Running, loopback, tcp};

const PATIENCE: Duration = Duration::from_secs(20);

fn configure(directory: &Path, address: Ipv4Addr) -> PathBuf {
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

#[tokio::test]
async fn a_disk_is_pinned_and_unpinned_through_the_api_and_refused_as_the_spec_says() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let directory = tempfile::tempdir().expect("a directory");
        let address = loopback();
        let config = configure(directory.path(), address);
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().expect("a path in UTF-8")],
        );
        let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        led(&api, &proof).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .expect("a node key");
        let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(
            nodes_at,
            NodeProof::new(Some(&key))
                .expect("a key a call can carry")
                .carry(),
        );
        up.usage(worker_says::first_report("worker-0"))
            .await
            .expect("the worker's first report is taken");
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
            .expect("the worker joins");
        let mut disks = DiskClient::with_interceptor(api.clone(), proof.clone());
        let made = disks
            .create(disk::CreateRequest {
                size: 1 << 30,
                described: None,
            })
            .await
            .expect("a disk")
            .into_inner();
        up.propose(ProposeRequest {
            from: "worker-0".to_owned(),
            change: Some(Change {
                change: Some(change::Change::Reported(Reported {
                    reported: Some(reported::Reported::Ready(ReadyDisk {
                        layer: String::new(),
                        disk: made.id.clone(),
                        size: 0,
                        says: None,
                    })),
                    ..Default::default()
                })),
            }),
            trace: None,
        })
        .await
        .expect("the disk is ready");
        disks
            .ready(disk::ReadyRequest {
                disk: made.id.clone(),
            })
            .await
            .expect("the disk is ready");

        let pinned = disks
            .pin(disk::PinRequest {
                disk: made.id.clone(),
                on: Vec::new(),
            })
            .await
            .expect("the disk is pinned")
            .into_inner();
        assert_eq!(
            pinned.pinned,
            Some(Pinned {
                on: Vec::new(),
                workers: 1,
                waiting: Some(String::from("worker-0 has not said its room")),
                to: Vec::new(),
            })
        );
        let got = disks
            .get(disk::GetRequest {
                disk: made.id.clone(),
            })
            .await
            .expect("the disk")
            .into_inner();
        assert_eq!(got.pinned, pinned.pinned, "get answers as the pin did");

        for (disk, on, code) in [
            (
                made.id.clone(),
                vec![String::from("nobody")],
                Code::NotFound,
            ),
            (made.id.clone(), vec![String::new()], Code::InvalidArgument),
            (String::from("dsk_none"), Vec::new(), Code::NotFound),
        ] {
            let refused = disks
                .pin(disk::PinRequest { disk, on })
                .await
                .expect_err("refused");
            assert_eq!(refused.code(), code, "{refused:?}");
        }

        let unpinned = disks
            .unpin(disk::UnpinRequest {
                disk: made.id.clone(),
            })
            .await
            .expect("the disk is unpinned")
            .into_inner();
        assert_eq!(unpinned.pinned, None);
    })
    .await
    .expect("in time");
}

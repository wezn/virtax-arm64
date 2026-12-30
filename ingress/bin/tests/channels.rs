use std::net::SocketAddr;

use virtax_cluster::ports;
use virtax_cluster::proto::VoteRequest;
use virtax_cluster::proto::replica_client::ReplicaClient;
use virtax_program::testing::{Running, loopback, tcp};

#[tokio::test]
async fn starts_refuses_a_call_without_the_node_key_and_stops() {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let config = directory.path().join("ingress.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
            kek = "kek"
            node_key = "node key"

            [own]
            name = "ingress-0"
            at = "{address}"
            listen = "{address}"
            addresses = []
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-ingress"),
        &["--config", config.to_str().unwrap(), "--without-network"],
    );

    let mut replica = ReplicaClient::new(
        tcp(
            &mut running,
            SocketAddr::new(address.into(), ports::REPLICA),
        )
        .await,
    );
    let refused = replica.vote(VoteRequest::default()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);

    drop(replica);
    assert!(running.stop().await.success());
}

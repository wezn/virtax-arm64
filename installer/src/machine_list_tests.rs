use std::collections::BTreeMap;

use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};
use virtax_cluster::proto::Placed;
use virtax_control_api::machine::machine_server::{Machine, MachineServer};
use virtax_control_api::machine::{ListAnswer, ListRequest};

use crate::control_api::machine_client_on_port;

/// A control node's Machine service that answers List with `machines`
/// machines, each carrying a label of 2 KiB, and nothing else.
struct Many {
    machines: usize,
}

#[tonic::async_trait]
impl Machine for Many {
    async fn list(&self, _: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let label = "x".repeat(2048);
        Ok(Response::new(ListAnswer {
            machines: (0..self.machines)
                .map(|at| Placed {
                    id: format!("mch_{at:020}"),
                    labels: BTreeMap::from([(String::from("note"), label.clone())])
                        .into_iter()
                        .collect(),
                    ..Default::default()
                })
                .collect(),
        }))
    }
}

#[tokio::test]
async fn a_list_of_machines_past_four_mib_is_read_whole() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let port = listener.local_addr().expect("its address").port();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MachineServer::new(Many { machines: 3000 }))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let mut client = machine_client_on_port(port).await.expect("connected");
    let answer = client
        .list(ListRequest::default())
        .await
        .expect("an answer past 4 MiB is read")
        .into_inner();
    assert_eq!(answer.machines.len(), 3000);
    let size = prost::Message::encoded_len(&answer);
    assert!(
        size > 4 << 20,
        "the answer is past tonic's default 4 MiB: {size}"
    );
}

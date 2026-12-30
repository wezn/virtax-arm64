use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, async_trait};
use virtax_cluster_proto::{Placed, Wanted};
use virtax_control_api::cluster as c;
use virtax_control_api::machine as m;
use virtax_machine::proto as model;

/// How many reads of the machine a node answers from before the change its
/// events already told of: as one that does not lead tells of a change a
/// moment before the leader, which the reads go to, has applied it.
const BEHIND: usize = 2;

static READS: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone)]
struct Fake;

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn get(&self, request: Request<m::GetRequest>) -> Result<Response<Placed>, Status> {
        let phase = match READS.fetch_add(1, Ordering::SeqCst) < BEHIND {
            true => model::Phase::Stopped,
            false => model::Phase::Running,
        };
        Ok(Response::new(Placed {
            id: request.into_inner().machine,
            name: "web".to_owned(),
            phase: phase.into(),
            wanted: model::Phase::Running.into(),
            shape: Some(model::Shape {
                cpus: 1,
                memory: 1 << 30,
                kind: model::Kind::Oci.into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn start(&self, request: Request<m::StartRequest>) -> Result<Response<Wanted>, Status> {
        Ok(Response::new(Wanted {
            machine: request.into_inner().machine,
            wanted: model::Phase::Running.into(),
            gently: None,
        }))
    }
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn events(
        &self,
        _: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        let told = c::Event {
            at: 7,
            time: Some(prost_types::Timestamp {
                seconds: 1_798_761_600,
                nanos: 0,
            }),
            what: Some(c::event::What::MachinePhase(c::MachinePhase {
                machine: "m-1".to_owned(),
                from: model::Phase::Stopped.into(),
                to: model::Phase::Running.into(),
            })),
        };
        let stream = tokio_stream::StreamExt::chain(
            tokio_stream::iter(vec![Ok(told)]),
            tokio_stream::pending(),
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

async fn serve(last: u8) -> Ipv4Addr {
    let address = Ipv4Addr::new(127, 84, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((address, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(m::machine_server::MachineServer::new(Fake))
            .add_service(c::cluster_server::ClusterServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    address
}

/// A wait reads the machine again beside the events, so a read that was
/// behind the last event about it holds the wait up only until the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_reads_the_machine_again_beside_the_events() {
    let api = serve(1).await;
    let home = std::env::temp_dir().join("vx-read-beside-events");
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"));
    command
        .args(["machine", "start", "m-1", "--wait", "--json"])
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(15), command.output())
        .await
        .expect("the wait ends once a read shows the machine running")
        .expect("vx ends");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["phase"], "running", "{answer}");
    assert!(READS.load(Ordering::SeqCst) > BEHIND);
}

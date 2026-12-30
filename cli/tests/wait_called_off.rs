//! A wait for a phase ends on a call-off of what it waits for, and on no
//! other: a call-off of another operation of the same machine only has the
//! machine read again.

use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, async_trait};
use virtax_cluster_proto::{Placed, Wanted};
use virtax_control_api::cluster as c;
use virtax_control_api::machine as m;
use virtax_machine::proto as model;

/// A machine asked to go to `to` from `from`, of which a call-off of `off`
/// is told before it gets there; it gets there only when `arrives`.
#[derive(Clone)]
struct Fake {
    from: model::Phase,
    to: model::Phase,
    off: c::machine_called_off::Doing,
    arrives: bool,
    /// What the machine is wanted, once the call-off is told.
    then_wanted: Option<model::Phase>,
    there: Arc<AtomicBool>,
    told: Arc<AtomicBool>,
}

impl Fake {
    fn wanted(&self, machine: String) -> Response<Wanted> {
        Response::new(Wanted {
            machine,
            wanted: self.to.into(),
            ..Default::default()
        })
    }
}

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn stop(&self, request: Request<m::StopRequest>) -> Result<Response<Wanted>, Status> {
        Ok(self.wanted(request.into_inner().machine))
    }

    async fn start(&self, request: Request<m::StartRequest>) -> Result<Response<Wanted>, Status> {
        Ok(self.wanted(request.into_inner().machine))
    }

    async fn get(&self, request: Request<m::GetRequest>) -> Result<Response<Placed>, Status> {
        let phase = match self.there.load(Ordering::SeqCst) {
            true => self.to,
            false => self.from,
        };
        let wanted = match (self.told.load(Ordering::SeqCst), self.then_wanted) {
            (true, Some(then)) => then,
            _ => self.to,
        };
        Ok(Response::new(Placed {
            id: request.into_inner().machine,
            name: "web".to_owned(),
            phase: phase.into(),
            wanted: wanted.into(),
            shape: Some(model::Shape {
                cpus: 1,
                memory: 1 << 30,
                kind: model::Kind::Oci.into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn events(
        &self,
        _: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        let fake = self.clone();
        let (send, events) = mpsc::channel(8);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            fake.told.store(true, Ordering::SeqCst);
            let _ = send
                .send(Ok(c::Event {
                    at: 1,
                    time: None,
                    what: Some(c::event::What::MachineCalledOff(c::MachineCalledOff {
                        machine: "m-1".to_owned(),
                        doing: fake.off.into(),
                        why: "called off on purpose".to_owned(),
                    })),
                }))
                .await;
            if fake.arrives {
                tokio::time::sleep(Duration::from_millis(150)).await;
                fake.there.store(true, Ordering::SeqCst);
                let _ = send
                    .send(Ok(c::Event {
                        at: 2,
                        time: None,
                        what: Some(c::event::What::MachinePhase(c::MachinePhase {
                            machine: "m-1".to_owned(),
                            from: fake.from.into(),
                            to: fake.to.into(),
                        })),
                    }))
                    .await;
            }
            std::future::pending::<()>().await;
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(events))))
    }
}

async fn waited(last: u8, fake: Fake, words: &[&str]) -> std::process::Output {
    let address = Ipv4Addr::new(127, 87, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((address, 7400)))
        .await
        .expect("a loopback address to listen on");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(m::machine_server::MachineServer::new(fake.clone()))
            .add_service(c::cluster_server::ClusterServer::new(fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let home = std::env::temp_dir().join("vx-wait-called-off");
    tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
            .args(words)
            .env("VIRTAX_API", address.to_string())
            .env("VIRTAX_API_KEY", "secret")
            .env("HOME", &home)
            .env("LOCALAPPDATA", &home)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("vx ends in time")
    .expect("vx runs")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_waited_for_is_not_ended_by_a_move_called_off() {
    let fake = Fake {
        from: model::Phase::Running,
        to: model::Phase::Stopped,
        off: c::machine_called_off::Doing::Move,
        arrives: true,
        then_wanted: None,
        there: Arc::default(),
        told: Arc::default(),
    };
    let out = waited(1, fake, &["machine", "stop", "m-1", "--wait"]).await;
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_waited_for_is_ended_by_its_own_call_off() {
    let fake = Fake {
        from: model::Phase::Stopped,
        to: model::Phase::Running,
        off: c::machine_called_off::Doing::Start,
        arrives: false,
        then_wanted: None,
        there: Arc::default(),
        told: Arc::default(),
    };
    let out = waited(2, fake, &["machine", "start", "m-1", "--wait"]).await;
    assert_eq!(out.status.code(), Some(4));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        said.contains("error: the operation was called off"),
        "{said}"
    );
    assert!(said.contains("called off on purpose"), "{said}");
}

/// A start waited for ends when the machine's vmm ended by a fault before
/// the wait saw it running: the run is called off, the machine wanted
/// stopped, and the wait says so rather than waiting for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_waited_for_is_ended_by_a_run_called_off() {
    let fake = Fake {
        from: model::Phase::Stopped,
        to: model::Phase::Running,
        off: c::machine_called_off::Doing::Run,
        arrives: false,
        then_wanted: Some(model::Phase::Stopped),
        there: Arc::default(),
        told: Arc::default(),
    };
    let out = waited(3, fake, &["machine", "start", "m-1", "--wait"]).await;
    assert_eq!(
        out.status.code(),
        Some(4),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        said.contains("error: the operation was called off"),
        "{said}"
    );
    assert!(said.contains("called off on purpose"), "{said}");
}

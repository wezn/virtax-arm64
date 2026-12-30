use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, async_trait};
use virtax_cluster_proto::{Placed, Wanted};
use virtax_control_api::cluster as c;
use virtax_control_api::machine as m;
use virtax_machine::proto as model;

/// How many times each machine's events were asked for, and its reads.
static CALLS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);
/// The `after` of each following again of `m-shared`.
static AFTERS: Mutex<Vec<Option<u64>>> = Mutex::new(Vec::new());

fn counted(what: &str) -> usize {
    let mut calls = CALLS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let count = calls
        .get_or_insert_with(HashMap::new)
        .entry(what.to_owned())
        .or_default();
    *count += 1;
    *count
}

const WHY: &str = "the point it was to carry on from has failed";

fn event(what: c::event::What) -> c::Event {
    c::Event {
        at: 7,
        time: Some(prost_types::Timestamp {
            seconds: 1_798_761_600,
            nanos: 0,
        }),
        what: Some(what),
    }
}

fn changed(machine: &str) -> c::Event {
    event(c::event::What::Changed(c::Changed {
        of: c::changed::Of::Machine.into(),
        id: machine.to_owned(),
        gone: false,
    }))
}

/// The events one change made, both at one position: the machine changed,
/// and its start was called off.
fn of_the_change(machine: &str) -> Vec<c::Event> {
    vec![
        changed(machine),
        event(c::event::What::MachineCalledOff(c::MachineCalledOff {
            machine: machine.to_owned(),
            doing: c::machine_called_off::Doing::Start.into(),
            why: WHY.to_owned(),
        })),
    ]
}

fn broken_after(told: Vec<c::Event>) -> BoxStream<c::Event> {
    Box::pin(tokio_stream::iter(
        told.into_iter()
            .map(Ok)
            .chain([Err(Status::unavailable("the connection broke"))]),
    ))
}

fn then_open(told: Vec<c::Event>) -> BoxStream<c::Event> {
    Box::pin(tokio_stream::StreamExt::chain(
        tokio_stream::iter(told.into_iter().map(Ok)),
        tokio_stream::pending(),
    ))
}

#[derive(Clone)]
struct Fake;

#[async_trait]
impl m::machine_server::Machine for Fake {
    async fn get(&self, request: Request<m::GetRequest>) -> Result<Response<Placed>, Status> {
        let machine = request.into_inner().machine;
        let reads = counted(&format!("{machine} reads"));
        // m-broken runs from its fourth read on; m-shared never does.
        let phase = match machine.as_str() {
            "m-broken" if reads >= 4 => model::Phase::Running,
            _ => model::Phase::Stopped,
        };
        Ok(Response::new(Placed {
            id: machine,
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
        request: Request<c::EventsRequest>,
    ) -> Result<Response<BoxStream<c::Event>>, Status> {
        let request = request.into_inner();
        let machine = request.machine.unwrap_or_default();
        let call = counted(&format!("{machine} events"));
        let stream = match (machine.as_str(), call) {
            // Cut between the two events of one change.
            ("m-shared", 1) => broken_after(of_the_change(&machine)[..1].to_vec()),
            ("m-shared", _) => {
                AFTERS
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(request.after);
                let after = request.after.unwrap_or(0);
                then_open(
                    of_the_change(&machine)
                        .into_iter()
                        .filter(|told| told.at > after)
                        .collect(),
                )
            }
            ("m-broken", 1) => broken_after(vec![changed(&machine)]),
            ("m-broken", 2 | 3) => return Err(Status::unavailable("no control node")),
            _ => then_open(Vec::new()),
        };
        Ok(Response::new(stream))
    }
}

async fn serve(last: u8) -> Ipv4Addr {
    let address = Ipv4Addr::new(127, 86, 0, last);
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

async fn started(api: Ipv4Addr, machine: &str) -> std::process::Output {
    let home = std::env::temp_dir().join("vx-waits-follow-again");
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"));
    command
        .args(["machine", "start", machine, "--wait", "--json"])
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", &home)
        .env("LOCALAPPDATA", &home)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    tokio::time::timeout(Duration::from_secs(20), command.output())
        .await
        .expect("the wait ends")
        .expect("vx ends")
}

/// A wait cut between the events of one change follows them again from the
/// position before the last it saw, and so is told the call-off it would
/// otherwise miss.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_follows_again_from_the_position_before_the_last_it_saw() {
    let api = serve(1).await;
    let output = started(api, "m-shared").await;
    let errors = String::from_utf8_lossy(&output.stderr);
    assert_ne!(output.status.code(), Some(0), "{errors}");
    assert!(errors.contains("called off"), "{errors}");
    assert_eq!(AFTERS.lock().unwrap().first(), Some(&Some(6)));
}

/// A wait whose events cannot be followed again goes on by reading the
/// machine, and follows them again once it can, as the SDKs' waits do.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_goes_on_by_reads_when_its_events_cannot_be_followed_again() {
    let api = serve(2).await;
    let output = started(api, "m-broken").await;
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["phase"], "running", "{answer}");
}

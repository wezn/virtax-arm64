mod common;
mod worker_says;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status, Streaming};
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Change, Learner, ProposeRequest, ReadyDisk, Reported, Transition, Worker, change, learner,
    reported,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::PORT;
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::disk::disk_client::DiskClient;
use virtax_control_api::inside::inside_client::InsideClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::{cluster, disk, inside, machine};
use virtax_init_proto::init;
use virtax_machine::proto::{FromOci, Inside, Phase, Run, Size, Start, start};
use virtax_program::testing::{Running, tcp};

#[expect(
    dead_code,
    reason = "the whole worker protocol is generated, and this test serves a part of it"
)]
mod worker {
    tonic::include_proto!("virtax.worker");
}

use worker::reach_server::{Reach, ReachServer};
use worker::{CallRequest, Chunk, ConsoleRequest, call_request, console_request};

type Pieces = Pin<Box<dyn Stream<Item = Result<Chunk, Status>> + Send>>;

const ENDS_WITHIN: Duration = Duration::from_secs(5);

struct FarEnd;

fn written(written: init::written::Written) -> Result<Chunk, Status> {
    Ok(Chunk {
        bytes: init::Written {
            written: Some(written),
        }
        .encode_to_vec(),
    })
}

fn exited(code: i32) -> init::written::Written {
    init::written::Written::Exited(init::Exited {
        exited: Some(init::exited::Exited::Code(code)),
    })
}

fn said(bytes: &[u8]) -> Result<Chunk, Status> {
    Ok(Chunk {
        bytes: bytes.to_vec(),
    })
}

#[tonic::async_trait]
impl Reach for FarEnd {
    type ConsoleStream = Pieces;
    type CallStream = Pieces;
    type ProgressStream = Pin<Box<dyn Stream<Item = Result<worker::MoveProgress, Status>> + Send>>;

    async fn runs(
        &self,
        _request: Request<worker::RunsRequest>,
    ) -> Result<Response<worker::RunsAnswer>, Status> {
        Ok(Response::new(worker::RunsAnswer {
            runs: Some(false),
            view: None,
        }))
    }

    async fn progress(
        &self,
        _request: Request<worker::ProgressRequest>,
    ) -> Result<Response<Self::ProgressStream>, Status> {
        Err(Status::failed_precondition("the machine is not moving"))
    }

    async fn console(
        &self,
        request: Request<Streaming<ConsoleRequest>>,
    ) -> Result<Response<Pieces>, Status> {
        let mut typed = request.into_inner();
        let Some(console_request::Request::Start(_)) =
            typed.message().await?.and_then(|first| first.request)
        else {
            return Err(Status::invalid_argument("no start"));
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([said(
            b"login: ",
        )]))))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<Pieces>, Status> {
        let mut asked = request.into_inner();
        let Some(call_request::Request::Start(start)) =
            asked.message().await?.and_then(|first| first.request)
        else {
            return Err(Status::invalid_argument("no start"));
        };
        let Some(call_request::Request::Chunk(first)) =
            asked.message().await?.and_then(|next| next.request)
        else {
            return Err(Status::invalid_argument("no first message"));
        };
        let answers: Pieces = match start.method.as_str() {
            "/virtax.init.Init/Exec" => {
                let exec = init::ExecRequest::decode(first.bytes.as_slice())
                    .map_err(|error| Status::internal(error.to_string()))?;
                if exec.command.first().map(String::as_str) == Some("flowing") {
                    Box::pin(
                        tokio_stream::iter(0..40)
                            .then(|_| async {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                written(init::written::Written::Output(b".".to_vec()))
                            })
                            .chain(tokio_stream::iter([written(exited(0))])),
                    )
                } else {
                    Box::pin(tokio_stream::iter([
                        written(init::written::Written::Output(b"hi\n".to_vec())),
                        written(init::written::Written::Errors(b"err\n".to_vec())),
                        written(exited(0)),
                    ]))
                }
            }
            "/virtax.init.Init/Join" => Box::pin(tokio_stream::iter([
                written(init::written::Written::Output(b"joined\n".to_vec())),
                written(init::written::Written::Taken(init::Taken {})),
            ])),
            // To port 7 a tunnel answers what came in its next piece: whether
            // control passed on the caller's cut.
            "/virtax.init.Init/Tunnel"
                if init::TunnelRequest::decode(first.bytes.as_slice()).is_ok_and(|opened| {
                    matches!(
                        opened.to.and_then(|to| to.at),
                        Some(init::place::At::Port(init::Port { port: 7, .. }))
                    )
                }) =>
            {
                let Some(call_request::Request::Chunk(next)) =
                    asked.message().await?.and_then(|next| next.request)
                else {
                    return Err(Status::invalid_argument("no piece after the opening"));
                };
                let sent = init::TunnelRequest::decode(next.bytes.as_slice())
                    .map_err(|error| Status::internal(error.to_string()))?
                    .sent
                    .unwrap_or_default();
                Box::pin(tokio_stream::iter([said(
                    &init::Chunk {
                        bytes: format!("cut {}", sent.cut).into_bytes(),
                        ended: false,
                        cut: false,
                    }
                    .encode_to_vec(),
                )]))
            }
            "/virtax.init.Init/Tunnel" | "/virtax.init.Init/Call" => {
                Box::pin(tokio_stream::iter([said(
                    &init::Chunk {
                        bytes: b"SSH-2.0-far\r\n".to_vec(),
                        ended: false,
                        cut: false,
                    }
                    .encode_to_vec(),
                )]))
            }
            other => return Err(Status::unimplemented(other.to_owned())),
        };
        Ok(Response::new(answers))
    }
}

struct Reached {
    running: Running,
    api: Channel,
    proof: virtax_control_api::proof::Proof,
    machine: String,
    _directory: tempfile::TempDir,
}

async fn reached(last: u8) -> Reached {
    let directory = tempfile::tempdir().expect("a directory for the control node");
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let control = Ipv4Addr::new(127, b, c, last);
    let worker = Ipv4Addr::new(127, b, c, last + 1);
    tokio::spawn(
        Server::builder()
            .add_service(ReachServer::new(FarEnd))
            .serve(SocketAddr::new(IpAddr::V4(worker), ports::WORKERS)),
    );
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{control}" }}]
            kek = "kek"
            node_key = "node-key"

            [own]
            name = "ctl-0"
            at = "{control}"
            listen = "{control}"
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .expect("the control node's config is written");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("a path in UTF-8")],
    );
    let api = tcp(&mut running, SocketAddr::new(control.into(), PORT)).await;
    let proof = common::operator(&config).await;
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .expect("a node key");
    let nodes_at = tcp(&mut running, SocketAddr::new(control.into(), ports::NODES)).await;
    let mut up = NodesClient::with_interceptor(
        nodes_at,
        NodeProof::new(Some(&key))
            .expect("a key a call can carry")
            .carry(),
    );
    up.usage(worker_says::first_report("worker-0"))
        .await
        .expect("the worker's first report is taken");
    let mut report = async |what: reported::Reported| {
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
        .expect("the worker's report is taken");
    };
    let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    while cluster
        .join(cluster::JoinRequest {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: "worker-0".to_owned(),
                    at: worker.to_string(),
                })),
            }),
            applies: Some(virtax_cluster::APPLIES),
        })
        .await
        .is_err()
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let made = DiskClient::with_interceptor(api.clone(), proof.clone())
        .create(disk::CreateRequest {
            size: 1 << 30,
            described: None,
        })
        .await
        .expect("a disk")
        .into_inner();
    report(reported::Reported::Ready(ReadyDisk {
        layer: String::new(),
        disk: made.id.clone(),
        size: 0,
        says: None,
    }))
    .await;
    let placed = MachineClient::with_interceptor(api.clone(), proof.clone())
        .create(machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    interrupt_controller: None,
                    disk: made.id.clone(),
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                    inside: Some(Inside {
                        run: Some(Run {
                            command: vec!["sleep".to_owned()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))),
            }),
            ..Default::default()
        })
        .await
        .expect("a machine")
        .into_inner();
    report(reported::Reported::Transition(Transition {
        machine: placed.id.clone(),
        to: Phase::Running as i32,
        on: String::new(),
    }))
    .await;
    Reached {
        running,
        api,
        proof,
        machine: placed.id,
        _directory: directory,
    }
}

/// A caller's side of a call that it never closes: the sender is kept until
/// the test ends.
fn held_open<T: Send + 'static>(first: Vec<T>) -> (mpsc::Sender<T>, ReceiverStream<T>) {
    let (send, receive) = mpsc::channel(first.len() + 4);
    for message in first {
        send.try_send(message).expect("room for the first messages");
    }
    (send, ReceiverStream::new(receive))
}

async fn to_the_end<T: std::fmt::Debug>(mut answers: Streaming<T>) -> Vec<Result<T, Status>> {
    tokio::time::timeout(ENDS_WITHIN, async {
        let mut all = Vec::new();
        while let Some(answer) = answers.next().await {
            all.push(answer);
        }
        all
    })
    .await
    .expect("the answers end once the machine's end has said its last, though the caller's side stays open")
}

fn exec_start(machine: &str, command: &str) -> inside::ExecRequest {
    inside::ExecRequest {
        request: Some(inside::exec_request::Request::Start(inside::ExecStart {
            machine: machine.to_owned(),
            exec: Some(inside::Exec {
                command: vec![command.to_owned()],
                ..Default::default()
            }),
        })),
    }
}

fn typed(typed: Option<inside::typed::Typed>) -> inside::ExecRequest {
    inside::ExecRequest {
        request: Some(inside::exec_request::Request::Typed(inside::Typed {
            typed,
        })),
    }
}

fn kinds(answers: &[Result<inside::Written, Status>]) -> Vec<String> {
    answers
        .iter()
        .map(|answer| match answer {
            Ok(inside::Written {
                written: Some(inside::written::Written::Output(bytes)),
            }) => format!("output {}", String::from_utf8_lossy(bytes)),
            Ok(inside::Written {
                written: Some(inside::written::Written::Errors(bytes)),
            }) => format!("errors {}", String::from_utf8_lossy(bytes)),
            Ok(inside::Written {
                written: Some(inside::written::Written::Exited(_)),
            }) => "exited".to_owned(),
            Ok(inside::Written {
                written: Some(inside::written::Written::Taken(_)),
            }) => "taken".to_owned(),
            Ok(inside::Written {
                written: Some(inside::written::Written::Joined(joined)),
            }) => format!("joined {}", joined.read),
            Ok(inside::Written {
                written: Some(inside::written::Written::Missed(gone)),
            }) => format!("missed {gone}"),
            Ok(inside::Written { written: None }) => "nothing".to_owned(),
            Err(status) => format!("refused {:?}: {}", status.code(), status.message()),
        })
        .collect()
}

#[tokio::test]
async fn an_exec_ends_after_exited_though_its_caller_never_closes_its_side() {
    let reached = reached(30).await;
    let mut inside = InsideClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (_open, said) = held_open(vec![
        exec_start(&reached.machine, "echo"),
        typed(Some(inside::typed::Typed::End(true))),
    ]);
    let answers = inside.exec(said).await.unwrap().into_inner();
    assert_eq!(
        kinds(&to_the_end(answers).await),
        ["output hi\n", "errors err\n", "exited"]
    );
    drop(inside);
    assert!(reached.running.stop().await.success());
}

#[tokio::test]
async fn a_join_ends_after_taken_though_its_caller_never_closes_its_side() {
    let reached = reached(32).await;
    let mut inside = InsideClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (_open, said) = held_open(vec![inside::JoinRequest {
        request: Some(inside::join_request::Request::Start(inside::JoinStart {
            machine: reached.machine.clone(),
            exec: "shell".to_owned(),
            had: None,
        })),
    }]);
    let answers = inside.join(said).await.unwrap().into_inner();
    assert_eq!(
        kinds(&to_the_end(answers).await),
        ["output joined\n", "taken"]
    );
    drop(inside);
    assert!(reached.running.stop().await.success());
}

#[tokio::test]
async fn a_tunnel_a_call_and_the_console_end_when_the_far_end_closes_first() {
    let reached = reached(34).await;
    let mut inside = InsideClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (_tunnel_open, said) = held_open(vec![inside::TunnelRequest {
        request: Some(inside::tunnel_request::Request::Start(
            inside::TunnelStart {
                machine: reached.machine.clone(),
                to: Some(inside::tunnel_start::To::Port(inside::Port {
                    port: 22,
                    address: None,
                })),
                halves: None,
            },
        )),
    }]);
    let answers = to_the_end(inside.tunnel(said).await.unwrap().into_inner()).await;
    let bytes: Vec<Vec<u8>> = answers
        .into_iter()
        .map(|answer| answer.expect("a chunk").bytes)
        .collect();
    assert_eq!(bytes, [b"SSH-2.0-far\r\n".to_vec()]);

    let (_call_open, said) = held_open(vec![inside::CallRequest {
        request: Some(inside::call_request::Request::Start(inside::CallStart {
            machine: reached.machine.clone(),
            service: "metrics".to_owned(),
            method: "read".to_owned(),
        })),
    }]);
    let answers = to_the_end(inside.call(said).await.unwrap().into_inner()).await;
    assert_eq!(answers.len(), 1, "{answers:?}");

    let mut machines = MachineClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (_console_open, said) = held_open(vec![machine::ConsoleRequest {
        request: Some(machine::console_request::Request::Machine(
            reached.machine.clone(),
        )),
    }]);
    let answers = to_the_end(machines.console(said).await.unwrap().into_inner()).await;
    let bytes: Vec<Vec<u8>> = answers
        .into_iter()
        .map(|answer| answer.expect("a chunk").bytes)
        .collect();
    assert_eq!(bytes, [b"login: ".to_vec()]);
    drop((inside, machines));
    assert!(reached.running.stop().await.success());
}

/// A caller's cut reaches init as a cut, never as an empty piece.
#[tokio::test]
async fn a_tunnel_s_cut_is_passed_on_to_init() {
    let reached = reached(35).await;
    let mut inside = InsideClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (_tunnel_open, said) = held_open(vec![
        inside::TunnelRequest {
            request: Some(inside::tunnel_request::Request::Start(
                inside::TunnelStart {
                    machine: reached.machine.clone(),
                    to: Some(inside::tunnel_start::To::Port(inside::Port {
                        port: 7,
                        address: None,
                    })),
                    halves: Some(true),
                },
            )),
        },
        inside::TunnelRequest {
            request: Some(inside::tunnel_request::Request::Chunk(inside::Chunk {
                bytes: Vec::new(),
                ended: false,
                cut: true,
            })),
        },
    ]);
    let answers = to_the_end(inside.tunnel(said).await.unwrap().into_inner()).await;
    let bytes: Vec<Vec<u8>> = answers
        .into_iter()
        .map(|answer| answer.expect("a chunk").bytes)
        .collect();
    assert_eq!(bytes, [b"cut true".to_vec()]);
    drop(inside);
    assert!(reached.running.stop().await.success());
}

#[tokio::test]
async fn a_refusal_while_answers_flow_reaches_the_caller_and_ends_the_call() {
    let reached = reached(36).await;
    let mut inside = InsideClient::with_interceptor(reached.api.clone(), reached.proof.clone());
    let (open, said) = held_open(vec![exec_start(&reached.machine, "flowing")]);
    let mut answers = inside.exec(said).await.unwrap().into_inner();
    let first = answers.next().await.expect("an answer").expect("output");
    assert!(matches!(
        first.written,
        Some(inside::written::Written::Output(_))
    ));
    open.send(typed(None)).await.expect("the call is open");
    let rest = to_the_end(answers).await;
    let refused = rest
        .iter()
        .find_map(|answer| answer.as_ref().err())
        .unwrap_or_else(|| panic!("the refusal reaches the caller: {:?}", kinds(&rest)));
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "the request leaves out typed.typed");
    assert!(
        !kinds(&rest).contains(&"exited".to_owned()),
        "the call ends at the refusal: {:?}",
        kinds(&rest)
    );
    drop((inside, open));
    assert!(reached.running.stop().await.success());
}

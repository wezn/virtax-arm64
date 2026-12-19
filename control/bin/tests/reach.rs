mod common;
mod worker_says;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use prost::Message;
use tokio_stream::{Stream, StreamExt};
use tonic::transport::Server;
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
use virtax_control_api::fs::fs_client::FsClient;
use virtax_control_api::inside::inside_client::InsideClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::{cluster, disk, fs, inside, machine};
use virtax_init_proto::{files, init};
use virtax_machine::proto::{FromOci, Inside, Phase, Run, Size, Start, start};
use virtax_program::testing::{Running, tcp};

mod worker {
    tonic::include_proto!("virtax.worker");
}

use worker::reach_server::{Reach, ReachServer};
use worker::{CallRequest, Chunk, ConsoleRequest, call_request, console_request};

type Pieces = Pin<Box<dyn Stream<Item = Result<Chunk, Status>> + Send>>;

struct Fake;

fn not_found(path: &[u8]) -> Status {
    detailed(
        Code::NotFound,
        "nothing is at the path",
        "virtax.files.NotFound",
        &files::NotFound {
            path: path.to_vec(),
        },
    )
}

fn detailed(code: Code, message: &str, name: &str, detail: &impl Message) -> Status {
    #[derive(Clone, PartialEq, prost::Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let details = RpcStatus {
        code: code as i32,
        message: message.to_owned(),
        details: vec![Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, details.encode_to_vec().into())
}

#[tonic::async_trait]
impl Reach for Fake {
    type ConsoleStream = Pieces;
    type CallStream = Pieces;
    type ProgressStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<worker::MoveProgress, Status>> + Send>,
    >;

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
        request: Request<worker::ProgressRequest>,
    ) -> Result<Response<Self::ProgressStream>, Status> {
        Err(detailed(
            Code::FailedPrecondition,
            "the machine is not moving",
            "virtax.worker.NotMoving",
            &worker::NotMoving {
                machine: request.into_inner().machine,
            },
        ))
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
        Ok(Response::new(Box::pin(typed.filter_map(
            |piece| match piece {
                Ok(ConsoleRequest {
                    request: Some(console_request::Request::Chunk(chunk)),
                }) => Some(Ok(chunk)),
                _ => None,
            },
        ))))
    }

    async fn call(
        &self,
        request: Request<Streaming<CallRequest>>,
    ) -> Result<Response<Pieces>, Status> {
        let proven = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some("Bearer node-key");
        if !proven {
            return Err(Status::permission_denied("no node key"));
        }
        let mut said = request.into_inner();
        let Some(call_request::Request::Start(start)) =
            said.message().await?.and_then(|first| first.request)
        else {
            return Err(Status::invalid_argument("no start"));
        };
        if start.method == "/virtax.init.Init/Join" {
            let Some(call_request::Request::Chunk(first)) =
                said.message().await?.and_then(|next| next.request)
            else {
                return Err(Status::invalid_argument("no join"));
            };
            let asked = init::JoinRequest::decode(first.bytes.as_slice())
                .expect("the control node sends a join request");
            if asked.exec == "gone" {
                return Err(detailed(
                    Code::NotFound,
                    "no command of that name is kept in the machine",
                    "virtax.init.NoSuchExec",
                    &init::NoSuchExec { exec: asked.exec },
                ));
            }
            let joined = init::Written {
                written: Some(init::written::Written::Output(
                    format!("joined {}", asked.exec).into_bytes(),
                )),
            };
            return Ok(Response::new(Box::pin(tokio_stream::iter([Ok(Chunk {
                bytes: joined.encode_to_vec(),
            })]))));
        }
        if start.method == "/virtax.init.Init/Exec" {
            let Some(call_request::Request::Chunk(first)) =
                said.message().await?.and_then(|next| next.request)
            else {
                return Err(Status::invalid_argument("no exec"));
            };
            let asked = init::ExecRequest::decode(first.bytes.as_slice())
                .expect("the control node sends an exec request");
            while let Ok(Some(_)) = said.message().await {}
            let told = format!("keep={:?} name={:?}", asked.keep, asked.name);
            let written = |written: init::written::Written| Chunk {
                bytes: init::Written {
                    written: Some(written),
                }
                .encode_to_vec(),
            };
            return Ok(Response::new(Box::pin(tokio_stream::iter([
                Ok(written(init::written::Written::Output(told.into_bytes()))),
                Ok(written(init::written::Written::Taken(init::Taken {}))),
            ]))));
        }
        if start.method == "/virtax.files.Files/Write" {
            while said.message().await?.is_some() {}
            let entry = files::Entry {
                name: b"written".to_vec(),
                ..Default::default()
            };
            return Ok(Response::new(Box::pin(tokio_stream::iter([Ok(Chunk {
                bytes: entry.encode_to_vec(),
            })]))));
        }
        if start.method != "/virtax.files.Files/Stat" {
            return Ok(Response::new(Box::pin(said.filter_map(|_| None))));
        }
        let Some(call_request::Request::Chunk(asked)) =
            said.message().await?.and_then(|next| next.request)
        else {
            return Err(Status::invalid_argument("no request"));
        };
        assert_eq!(start.method, "/virtax.files.Files/Stat");
        let asked = files::StatRequest::decode(asked.bytes.as_slice())
            .expect("the control node sends a stat request");
        if asked.path != b"/etc/hostname" {
            return Err(not_found(&asked.path));
        }
        let entry = files::Entry {
            name: b"hostname".to_vec(),
            path: asked.path,
            size: 7,
            mode: 0o644,
            ..Default::default()
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(Chunk {
            bytes: entry.encode_to_vec(),
        })]))))
    }
}

#[tokio::test]
async fn files_and_the_console_reach_a_machine_through_its_worker() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let [_, b, c, _] = virtax_program::testing::loopback().octets();
        let control = Ipv4Addr::new(127, b, c, 10);
        let worker = Ipv4Addr::new(127, b, c, 21);
        tokio::spawn(
            Server::builder()
                .add_service(ReachServer::new(Fake))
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
        .unwrap();
        let mut running = Running::start(
            env!("CARGO_BIN_EXE_virtax-control"),
            &["--config", config.to_str().unwrap()],
        );
        let api = tcp(&mut running, SocketAddr::new(control.into(), PORT)).await;
        let proof = common::operator(&config).await;
        let key: NodeKey = toml::Value::String("node-key".to_owned())
            .try_into()
            .unwrap();
        let nodes_at = tcp(&mut running, SocketAddr::new(control.into(), ports::NODES)).await;
        let mut up = NodesClient::with_interceptor(nodes_at, NodeProof::new(Some(&key)).carry());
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
            .unwrap();
        };

        let mut cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
        loop {
            let joined = cluster
                .join(cluster::JoinRequest {
                    node: Some(Learner {
                        kind: Some(learner::Kind::Worker(Worker {
                            name: "worker-0".to_owned(),
                            at: worker.to_string(),
                        })),
                    }),
                    applies: Some(virtax_cluster::APPLIES),
                })
                .await;
            if joined.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let made = DiskClient::with_interceptor(api.clone(), proof.clone())
            .create(disk::CreateRequest {
                size: 1 << 30,
                described: None,
            })
            .await
            .unwrap()
            .into_inner();
        report(reported::Reported::Ready(ReadyDisk {
            disk: made.id.clone(),
            size: 0,
            says: None,
        }))
        .await;
        let mut machines = MachineClient::with_interceptor(api.clone(), proof.clone());
        let placed = machines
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
            .unwrap()
            .into_inner();

        let mut fs = FsClient::with_interceptor(api.clone(), proof.clone());
        let early = fs
            .stat(fs::StatRequest {
                machine: placed.id.clone(),
                path: b"/etc/hostname".to_vec(),
                user: None,
            })
            .await
            .unwrap_err();
        assert_eq!(early.code(), Code::FailedPrecondition);

        report(reported::Reported::Transition(Transition {
            machine: placed.id.clone(),
            to: Phase::Running as i32,
            on: String::new(),
        }))
        .await;
        let entry = fs
            .stat(fs::StatRequest {
                machine: placed.id.clone(),
                path: b"/etc/hostname".to_vec(),
                user: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(entry.name, b"hostname");
        assert_eq!(entry.size, 7);
        let missing = fs
            .stat(fs::StatRequest {
                machine: placed.id.clone(),
                path: b"/nowhere".to_vec(),
                user: None,
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);
        let detail: fs::NotFound =
            virtax_program::failure_detail(&missing, "virtax.control.fs.NotFound").unwrap();
        assert_eq!(detail.path, b"/nowhere");

        let typed = tokio_stream::iter([
            machine::ConsoleRequest {
                request: Some(machine::console_request::Request::Machine(
                    placed.id.clone(),
                )),
            },
            machine::ConsoleRequest {
                request: Some(machine::console_request::Request::Typed(machine::Chunk {
                    bytes: b"echo".to_vec(),
                })),
            },
        ]);
        let mut written = machines.console(typed).await.unwrap().into_inner();
        let echoed = written.next().await.unwrap().unwrap();
        assert_eq!(echoed.bytes, b"echo");

        let still = machines
            .moving(machine::MovingRequest {
                machine: placed.id.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(still.code(), Code::FailedPrecondition, "{still:?}");
        assert_eq!(still.message(), "the machine is not moving");
        assert_eq!(
            virtax_program::failure_detail::<virtax_machine::proto::NotMoving>(
                &still,
                "virtax.machine.NotMoving"
            ),
            Some(virtax_machine::proto::NotMoving {
                machine: placed.id.clone()
            }),
            "a machine that is not moving is said to be not moving in the control API's own words"
        );

        let not_given = |field: &str, refused: Status| {
            assert_eq!(
                refused.code(),
                Code::InvalidArgument,
                "{field}: {refused:?}"
            );
            assert_eq!(refused.message(), format!("the request leaves out {field}"));
            let detail: virtax_machine::refused::NotGiven =
                virtax_program::failure_detail(&refused, "virtax.NotGiven")
                    .expect("the refusal names the field");
            assert_eq!(detail.field, field);
        };
        async fn refused<T>(mut answers: Streaming<T>) -> Status {
            loop {
                match answers.next().await {
                    Some(Err(refused)) => return refused,
                    Some(Ok(_)) => continue,
                    None => panic!("the call ends without a refusal"),
                }
            }
        }
        let mut inside = InsideClient::with_interceptor(api.clone(), proof.clone());
        let exec_start = inside::ExecRequest {
            request: Some(inside::exec_request::Request::Start(inside::ExecStart {
                machine: placed.id.clone(),
                exec: Some(inside::Exec {
                    command: vec!["cat".to_owned()],
                    ..Default::default()
                }),
            })),
        };
        let typed = |typed: Option<inside::typed::Typed>| inside::ExecRequest {
            request: Some(inside::exec_request::Request::Typed(inside::Typed {
                typed,
            })),
        };
        for (field, then) in [
            ("request", inside::ExecRequest { request: None }),
            ("typed.typed", typed(None)),
            ("typed.end", typed(Some(inside::typed::Typed::End(false)))),
        ] {
            let answers = inside
                .exec(tokio_stream::iter([exec_start.clone(), then]))
                .await
                .unwrap()
                .into_inner();
            not_given(field, refused(answers).await);
        }
        let kept = |r#as: Option<&str>, keep: Option<bool>| inside::ExecRequest {
            request: Some(inside::exec_request::Request::Start(inside::ExecStart {
                machine: placed.id.clone(),
                exec: Some(inside::Exec {
                    command: vec!["sh".to_owned()],
                    r#as: r#as.map(str::to_owned),
                    keep,
                    ..Default::default()
                }),
            })),
        };
        for (r#as, keep, told) in [
            (
                Some("shell"),
                Some(true),
                r#"keep=Some(true) name=Some("shell")"#,
            ),
            (None, Some(false), "keep=Some(false) name=None"),
            (None, None, "keep=None name=None"),
        ] {
            let written: Vec<inside::Written> = inside
                .exec(tokio_stream::iter([kept(r#as, keep)]))
                .await
                .unwrap()
                .into_inner()
                .map(|written| written.expect("init's answer comes back"))
                .collect()
                .await;
            assert_eq!(
                written,
                [
                    inside::Written {
                        written: Some(inside::written::Written::Output(told.as_bytes().to_vec())),
                    },
                    inside::Written {
                        written: Some(inside::written::Written::Taken(inside::Taken {})),
                    },
                ],
                "as and keep reach init as given, and taken comes back"
            );
        }
        let join = |exec: &str| inside::JoinRequest {
            request: Some(inside::join_request::Request::Start(inside::JoinStart {
                machine: placed.id.clone(),
                exec: exec.to_owned(),
            })),
        };
        let joined: Vec<inside::Written> = inside
            .join(tokio_stream::iter([join("shell")]))
            .await
            .unwrap()
            .into_inner()
            .map(|written| written.expect("init's answer comes back"))
            .collect()
            .await;
        assert_eq!(
            joined,
            [inside::Written {
                written: Some(inside::written::Written::Output(b"joined shell".to_vec())),
            }],
            "a join reaches init's join with the command's name"
        );
        let gone = match inside.join(tokio_stream::iter([join("gone")])).await {
            Err(refused) => refused,
            Ok(answers) => refused(answers.into_inner()).await,
        };
        assert_eq!(
            virtax_program::failure_detail::<inside::NoSuchExec>(&gone, "virtax.init.NoSuchExec"),
            Some(inside::NoSuchExec {
                exec: "gone".to_owned()
            }),
            "init's NoSuchExec passes under its own name"
        );
        let answers = inside
            .join(tokio_stream::iter([inside::JoinRequest {
                request: Some(inside::join_request::Request::Start(inside::JoinStart {
                    machine: placed.id.clone(),
                    exec: String::new(),
                })),
            }]))
            .await;
        let left_out = match answers {
            Err(refused) => refused,
            Ok(answers) => refused(answers.into_inner()).await,
        };
        not_given("start.exec", left_out);
        let answers = inside
            .tunnel(tokio_stream::iter([
                inside::TunnelRequest {
                    request: Some(inside::tunnel_request::Request::Start(
                        inside::TunnelStart {
                            machine: placed.id.clone(),
                            to: Some(inside::tunnel_start::To::Port(inside::Port {
                                port: 80,
                                address: None,
                            })),
                        },
                    )),
                },
                inside::TunnelRequest { request: None },
            ]))
            .await
            .unwrap()
            .into_inner();
        not_given("request", refused(answers).await);
        let answers = inside
            .call(tokio_stream::iter([
                inside::CallRequest {
                    request: Some(inside::call_request::Request::Start(inside::CallStart {
                        machine: placed.id.clone(),
                        service: "agent".to_owned(),
                        method: "Ping".to_owned(),
                    })),
                },
                inside::CallRequest { request: None },
            ]))
            .await
            .unwrap()
            .into_inner();
        not_given("request", refused(answers).await);
        let answers = machines
            .console(tokio_stream::iter([
                machine::ConsoleRequest {
                    request: Some(machine::console_request::Request::Machine(
                        placed.id.clone(),
                    )),
                },
                machine::ConsoleRequest { request: None },
            ]))
            .await
            .unwrap()
            .into_inner();
        not_given("request", refused(answers).await);
        let written_up = fs
            .write(tokio_stream::iter([
                fs::WriteRequest {
                    request: Some(fs::write_request::Request::Start(fs::WriteStart {
                        machine: placed.id.clone(),
                        path: b"/tmp/f".to_vec(),
                        ..Default::default()
                    })),
                },
                fs::WriteRequest { request: None },
            ]))
            .await
            .unwrap_err();
        not_given("request", written_up);

        drop((fs, machines, cluster, written, api, inside));
        assert!(running.stop().await.success());
    })
    .await
    .expect("the test finishes within two minutes");
}

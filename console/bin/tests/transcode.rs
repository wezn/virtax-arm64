use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};

use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status, Streaming};
use virtax_cluster::proto::{Control, Learner, Member, Placed, Worker, learner, placed::Ended};
use virtax_console::{Api, Asked, Call, Caller, Class, Failure, Token};
use virtax_control_api::cluster::cluster_server::{Cluster, ClusterServer};
use virtax_control_api::cluster::{
    Event, EventsRequest, MachinePhase, NoSuchNode, NodeAnswer, NodeRequest, event, node_answer,
};
use virtax_control_api::license::license_server::{License, LicenseServer};
use virtax_control_api::license::{
    InstallRequest, LicenseSeen, NotTaken, Rejection, RemoveRequest, license_seen,
};
use virtax_control_api::machine::machine_server::{Machine, MachineServer};
use virtax_control_api::machine::{
    Chunk, ConsoleRequest, GetRequest, UpdateRequest, console_request,
};
use virtax_control_api::usage_reports::usage_reports_server::{UsageReports, UsageReportsServer};
use virtax_control_api::usage_reports::{Because, Reporting};
use virtax_machine::proto::{
    BlockDevice, Described, Device, Kind, Labels, Phase, Shape, Tags, device,
};

struct Fake;

fn proof<T>(request: &Request<T>) -> String {
    virtax_control_api::proof::carried(request.metadata())
        .unwrap_or("")
        .to_owned()
}

fn placed(id: String, described: Described) -> Placed {
    Placed {
        id,
        shape: Some(Shape {
            cpus: 2,
            memory: 1 << 40,
            most: None,
            kind: Kind::Efi.into(),
            devices: vec![Device {
                kind: Some(device::Kind::Block(BlockDevice {
                    name: "boot".to_owned(),
                    disk: "d-1".to_owned(),
                    mount_at: None,
                })),
            }],
        }),
        ended: Some(Ended::Code(3)),
        on: Some("worker-1".to_owned()),
        phase: Phase::Running.into(),
        wanted: Phase::Paused.into(),
        name: described.name.unwrap_or_default(),
        labels: described
            .labels
            .map(|labels| labels.labels)
            .unwrap_or_default(),
        tags: described.tags.map(|tags| tags.tags).unwrap_or_default(),
        ..Placed::default()
    }
}

#[tonic::async_trait]
impl Machine for Fake {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Placed>, Status> {
        let caller = proof(&request);
        let machine = request.into_inner().machine;
        if machine == "large" {
            let labels = (0..5)
                .map(|n| (format!("label-{n}"), "x".repeat(1 << 20)))
                .collect();
            return Ok(Response::new(Placed {
                id: machine,
                labels,
                ..Placed::default()
            }));
        }
        if machine == "gone" {
            return Err(virtax_program::failure(
                Code::NotFound,
                "no such node",
                "virtax.control.cluster.NoSuchNode",
                &NoSuchNode {
                    node: "worker-9".to_owned(),
                },
            ));
        }
        let described = Described {
            name: Some(caller),
            labels: Some(Labels {
                labels: HashMap::from([("team".to_owned(), "storage".to_owned())]),
            }),
            tags: Some(Tags {
                tags: vec!["web".to_owned()],
            }),
        };
        Ok(Response::new(placed(machine, described)))
    }

    async fn update(&self, request: Request<UpdateRequest>) -> Result<Response<Placed>, Status> {
        let update = request.into_inner();
        Ok(Response::new(placed(
            update.machine,
            update.described.unwrap_or_default(),
        )))
    }

    async fn console(
        &self,
        request: Request<Streaming<ConsoleRequest>>,
    ) -> Result<Response<BoxStream<Chunk>>, Status> {
        let mut typed = request.into_inner();
        let Some(Ok(ConsoleRequest {
            request: Some(console_request::Request::Machine(machine)),
        })) = typed.next().await
        else {
            return Err(Status::invalid_argument(
                "the first message names the machine",
            ));
        };
        let echoed = typed.map(move |typed| match typed?.request {
            Some(console_request::Request::Typed(chunk)) => Ok(Chunk {
                bytes: [machine.as_bytes(), b":", chunk.bytes.as_slice()].concat(),
            }),
            _ => Err(Status::invalid_argument("only typed chunks follow")),
        });
        Ok(Response::new(Box::pin(echoed)))
    }
}

#[tonic::async_trait]
impl Cluster for Fake {
    async fn node(&self, request: Request<NodeRequest>) -> Result<Response<NodeAnswer>, Status> {
        let node = request.into_inner().node;
        let answer = match node.as_str() {
            "ctl-0" => node_answer::Node::Control(Control {
                name: node,
                at: "10.0.0.1".to_owned(),
                ..Default::default()
            }),
            _ => node_answer::Node::Member(Member {
                node: Some(Learner {
                    kind: Some(learner::Kind::Worker(Worker {
                        name: node,
                        at: "10.0.0.2".to_owned(),
                    })),
                }),
                ..Member::default()
            }),
        };
        Ok(Response::new(NodeAnswer { node: Some(answer) }))
    }

    async fn events(
        &self,
        _: Request<EventsRequest>,
    ) -> Result<Response<BoxStream<Event>>, Status> {
        let phase = Event {
            at: 7,
            time: None,
            what: Some(event::What::MachinePhase(MachinePhase {
                machine: "m-1".to_owned(),
                from: Phase::Stopped.into(),
                to: Phase::Running.into(),
            })),
        };
        let events = vec![Ok(phase), Err(Status::unavailable("no leader"))];
        Ok(Response::new(Box::pin(tokio_stream::iter(events))))
    }
}

#[tonic::async_trait]
impl License for Fake {
    async fn install(
        &self,
        _request: Request<InstallRequest>,
    ) -> Result<Response<LicenseSeen>, Status> {
        Err(virtax_program::failure(
            Code::InvalidArgument,
            "the text is not a license this cluster takes",
            "virtax.control.license.NotTaken",
            &NotTaken {
                why: Rejection::NotALicense.into(),
            },
        ))
    }

    async fn get(
        &self,
        _request: Request<virtax_control_api::license::GetRequest>,
    ) -> Result<Response<LicenseSeen>, Status> {
        Ok(Response::new(LicenseSeen {
            cluster: None,
            state: Some(license_seen::State::None(license_seen::Unheld {})),
        }))
    }

    async fn remove(
        &self,
        _request: Request<RemoveRequest>,
    ) -> Result<Response<LicenseSeen>, Status> {
        Err(Status::not_found("the cluster has no license"))
    }
}

#[tonic::async_trait]
impl UsageReports for Fake {
    async fn get(
        &self,
        _request: Request<virtax_control_api::usage_reports::GetRequest>,
    ) -> Result<Response<Reporting>, Status> {
        Ok(Response::new(Reporting {
            sent: false,
            because: Because::NoClusterId.into(),
            last: None,
            next: None,
        }))
    }
}

async fn fake() -> Api {
    let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
        .await
        .expect("a port is free");
    let at = listener.local_addr().expect("the listener has an address");
    tokio::spawn(
        Server::builder()
            .add_service(MachineServer::new(Fake))
            .add_service(ClusterServer::new(Fake))
            .add_service(LicenseServer::new(Fake))
            .add_service(UsageReportsServer::new(Fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    Api::new(virtax_client::reach_addresses(vec![at], None).route())
}

fn asked(area: &str, operation: &str, request: Value) -> Asked {
    Asked::parse(Call {
        area: area.to_owned(),
        operation: operation.to_owned(),
        request,
    })
    .expect("the call is one the page may make")
}

fn token() -> Token {
    Token::new("secret-token".to_owned())
}

#[tokio::test]
async fn an_answer_comes_back_in_the_spec_shape() {
    let api = fake().await;

    let answer = api
        .ask(
            asked("machine", "get", json!({ "machine": "m-1" })),
            Some(&token()),
        )
        .await
        .expect("the machine is there");

    assert_eq!(
        answer,
        json!({
            "id": "m-1",
            "shape": {
                "cpus": 2,
                "memory": 1u64 << 40,
                "kind": "efi",
                "devices": [{ "kind": "block", "name": "boot", "disk": "d-1" }],
            },
            "ended": { "code": 3 },
            "on": "worker-1",
            "phase": "running",
            "wanted": "paused",
            "needs": { "architecture": "x86-64" },
            "name": "secret-token",
            "labels": { "team": "storage" },
            "tags": ["web"],
        })
    );
}

#[tokio::test]
async fn a_request_in_the_spec_shape_reaches_the_control_api() {
    let api = fake().await;

    let answer = api
        .ask(
            asked(
                "machine",
                "update",
                json!({ "machine": "m-2", "name": "web-1", "labels": { "env": "prod" }, "tags": ["a", "b"] }),
            ),
            Some(&token()),
        )
        .await
        .expect("the machine is updated");

    assert_eq!(answer["id"], "m-2");
    assert_eq!(answer["name"], "web-1");
    assert_eq!(answer["labels"], json!({ "env": "prod" }));
    assert_eq!(answer["tags"], json!(["a", "b"]));
}

#[tokio::test]
async fn an_answer_that_is_one_of_several_is_that_one() {
    let api = fake().await;

    let control = api
        .ask(
            asked("cluster", "node", json!({ "node": "ctl-0" })),
            Some(&token()),
        )
        .await
        .expect("the node is there");
    let member = api
        .ask(
            asked("cluster", "node", json!({ "node": "w-1" })),
            Some(&token()),
        )
        .await
        .expect("the node is there");

    assert_eq!(
        control,
        json!({ "kind": "control", "name": "ctl-0", "at": "10.0.0.1" })
    );
    assert_eq!(
        member,
        json!({
            "kind": "worker",
            "name": "w-1",
            "at": "10.0.0.2",
            "membership": "serving",
            "health": "alive",
        })
    );
}

#[tokio::test]
async fn a_failure_keeps_its_class_reason_and_details() {
    let api = fake().await;

    let failure = api
        .ask(
            asked("machine", "get", json!({ "machine": "gone" })),
            Some(&token()),
        )
        .await
        .expect_err("the machine is gone");

    assert_eq!(
        failure.to_json(),
        json!({ "failure": "missing", "reason": "no such node", "node": "worker-9" })
    );
}

#[tokio::test]
async fn a_request_the_operation_does_not_take_is_invalid() {
    let api = fake().await;

    let failure = api
        .ask(
            asked("machine", "get", json!({ "nothing": 1 })),
            Some(&token()),
        )
        .await
        .expect_err("the request is wrong");

    assert_eq!(failure.class, Class::Invalid);
}

#[tokio::test]
async fn an_operation_not_built_is_unavailable() {
    let api = fake().await;

    let stub = api
        .ask(asked("machine", "list", json!({})), Some(&token()))
        .await
        .expect_err("the fake has no list");
    let operation = api
        .ask(asked("machine", "fly", json!({})), Some(&token()))
        .await
        .expect_err("there is no such operation");

    assert_eq!(stub.class, Class::Unavailable);
    assert_eq!(operation.class, Class::Unavailable);
    assert_eq!(operation.details["operation"], "fly");
}

#[tokio::test]
async fn the_page_cannot_ask_what_the_console_does_itself() {
    for operation in ["begin", "finish", "signOut", "pair", "paired"] {
        let refused = Asked::parse(Call {
            area: "access".to_owned(),
            operation: operation.to_owned(),
            request: json!({}),
        })
        .expect_err("the console keeps this operation");
        assert_eq!(refused.class, Class::Invalid);
    }
}

#[tokio::test]
async fn an_operation_the_page_may_not_ask_is_refused_however_it_is_spelled() {
    for operation in [
        "Begin", "Finish", "SignOut", "Pair", "Paired", "BEGIN", "FINISH", "SIGNOUT", "PAIR",
        "PAIRED", "bEgIn", "fInIsH", "SiGnOuT", "signout", "pAiR", "PaIrEd",
    ] {
        let refused = Asked::parse(Call {
            area: "access".to_owned(),
            operation: operation.to_owned(),
            request: json!({}),
        })
        .expect_err(operation);
        assert_eq!(refused.class, Class::Invalid, "{operation}");
        assert_eq!(
            refused.reason, "the page cannot ask for this operation",
            "{operation}"
        );
    }
    for operation in ["provider", "Provider"] {
        let provider = Asked::parse(Call {
            area: "access".to_owned(),
            operation: operation.to_owned(),
            request: json!({}),
        })
        .expect("the page may ask who signs it in");
        assert!(
            matches!(provider.caller(), Caller::NotNeeded),
            "{operation}"
        );
    }
}

#[tokio::test]
async fn a_stream_is_followed_and_ends_with_its_failure() {
    let api = fake().await;

    let asking = api
        .ask(asked("cluster", "events", json!({})), Some(&token()))
        .await
        .expect_err("a stream is not asked");
    let following = api
        .follow(asked("cluster", "events", json!({})), Some(&token()))
        .expect("the stream can be followed");
    assert!(following.input.is_none());
    let mut answers = following.opening.open().await.expect("the stream opens");
    let mut items = Vec::new();
    while let Some(item) = answers.next().await {
        items.push(item);
    }

    assert_eq!(asking.class, Class::Invalid);
    assert_eq!(
        items,
        vec![
            Ok(json!({
                "at": 7,
                "what": "machine-phase",
                "machine": "m-1",
                "from": "stopped",
                "to": "running",
            })),
            Err(Failure::new(Class::Unavailable, "no leader")),
        ]
    );
}

#[tokio::test]
async fn what_the_page_sends_up_is_the_operation_input() {
    let api = fake().await;

    let following = api
        .follow(
            asked("machine", "console", json!({ "machine": "m-1" })),
            Some(&token()),
        )
        .expect("the console can be followed");
    let input = following.input.expect("the console takes input");
    let mut answers = following.opening.open().await.expect("the stream opens");
    input
        .send(json!({ "bytes": "bHM=" }))
        .await
        .expect("the input is a chunk");
    let echoed = answers.next().await;

    assert_eq!(echoed, Some(Ok(json!({ "bytes": "bS0xOmxz" }))));
}

#[tokio::test]
async fn an_operation_that_answers_once_is_not_followed() {
    let api = fake().await;

    let refused = api
        .follow(
            asked("machine", "get", json!({ "machine": "m-1" })),
            Some(&token()),
        )
        .err()
        .expect("get answers once");

    assert_eq!(refused.class, Class::Invalid);
}

#[tokio::test]
async fn the_license_and_the_usage_reports_come_back_in_the_spec_shape() {
    let api = fake().await;

    let license = api
        .ask(asked("license", "get", json!({})), Some(&token()))
        .await
        .expect("the license is told");
    let reporting = api
        .ask(asked("usageReports", "get", json!({})), Some(&token()))
        .await
        .expect("the reports are told");

    assert_eq!(license, json!({ "state": "none" }));
    assert_eq!(
        reporting,
        json!({ "sent": false, "because": "no-cluster-id" })
    );
}

#[tokio::test]
async fn a_text_that_is_not_a_license_comes_back_with_its_reason_alone() {
    let api = fake().await;
    let text = "virtax-lic1_not-really";

    let failure = api
        .ask(
            asked("license", "install", json!({ "text": text })),
            Some(&token()),
        )
        .await
        .expect_err("the text is not taken");

    assert_eq!(
        failure.to_json(),
        json!({
            "failure": "invalid",
            "reason": "the text is not a license this cluster takes",
            "why": "not-a-license",
        })
    );
    assert!(!failure.to_json().to_string().contains(text));
}

/// An answer past tonic's default 4 MiB, as a list of every machine of a
/// cluster of thousands is, comes back whole.
#[tokio::test]
async fn an_answer_past_four_mebibytes_comes_back_whole() {
    let api = fake().await;

    let answer = api
        .ask(
            asked("machine", "get", json!({ "machine": "large" })),
            Some(&token()),
        )
        .await
        .expect("an answer of 5 MiB is read");

    assert_eq!(
        answer["labels"].as_object().map(serde_json::Map::len),
        Some(5)
    );
    assert_eq!(
        answer["labels"]["label-4"].as_str().map(str::len),
        Some(1 << 20)
    );
}

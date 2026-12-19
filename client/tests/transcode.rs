use std::collections::HashMap;

use prost_reflect::{DynamicMessage, ReflectMessage};
use serde_json::{Value, json};
use virtax_client::shape::{self, Class, Said};
use virtax_cluster_proto::{Control, Learner, Member, Placed, Worker, learner, placed::Ended};
use virtax_control_api::cluster::{
    Event, MachinePhase, NoSuchNode, NodeAnswer, event, node_answer,
};
use virtax_control_api::machine::{
    Chunk, ConsoleRequest, GetRequest, UpdateRequest, console_request,
};
use virtax_machine::proto::{
    Architecture, BlockDevice, Described, Device, Kind, Labels, Needs, Phase, Shape, Tags, device,
};

fn dynamic<M: prost::Message>(message: &M, name: &str) -> DynamicMessage {
    let descriptor = shape::descriptor(name).expect("the control API has the message");
    DynamicMessage::decode(descriptor, message.encode_to_vec().as_slice()).expect("it decodes")
}

fn back<M: prost::Message + Default>(json: Value, name: &str) -> M {
    let descriptor = shape::descriptor(name).expect("the control API has the message");
    shape::from_json(descriptor, json)
        .expect("the JSON is the message's shape")
        .transcode_to()
        .expect("it decodes")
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
        needs: Some(Needs {
            architecture: Architecture::X8664.into(),
            interrupt_controller: None,
        }),
        ..Placed::default()
    }
}

#[test]
fn an_answer_comes_back_in_the_spec_shape() {
    let described = Described {
        name: Some("secret-token".to_owned()),
        labels: Some(Labels {
            labels: HashMap::from([("team".to_owned(), "storage".to_owned())]),
        }),
        tags: Some(Tags {
            tags: vec!["web".to_owned()],
        }),
    };
    let machine = placed("m-1".to_owned(), described);
    let expected = json!({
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
        "name": "secret-token",
        "labels": { "team": "storage" },
        "tags": ["web"],
        "needs": { "architecture": "x86-64" },
    });

    assert_eq!(
        shape::answer_to_json(&dynamic(&machine, "virtax.cluster.Placed")),
        expected
    );
    assert_eq!(back::<Placed>(expected, "virtax.cluster.Placed"), machine);
}

#[test]
fn a_request_in_the_spec_shape_reaches_the_control_api() {
    let given = json!({ "machine": "m-2", "name": "web-1", "labels": { "env": "prod" }, "tags": ["a", "b"] });

    let update: UpdateRequest = back(given.clone(), "virtax.control.machine.UpdateRequest");
    let answer = shape::answer_to_json(&dynamic(
        &placed(
            update.machine.clone(),
            update.described.clone().unwrap_or_default(),
        ),
        "virtax.cluster.Placed",
    ));

    assert_eq!(update.machine, "m-2");
    assert_eq!(answer["id"], "m-2");
    assert_eq!(answer["name"], "web-1");
    assert_eq!(answer["labels"], json!({ "env": "prod" }));
    assert_eq!(answer["tags"], json!(["a", "b"]));
    assert_eq!(
        shape::to_json(&dynamic(&update, "virtax.control.machine.UpdateRequest")),
        given
    );
}

#[test]
fn an_answer_that_is_one_of_several_is_that_one() {
    let control = NodeAnswer {
        node: Some(node_answer::Node::Control(Control {
            name: "ctl-0".to_owned(),
            at: "10.0.0.1".to_owned(),
            ..Default::default()
        })),
    };
    let member = NodeAnswer {
        node: Some(node_answer::Node::Member(Member {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: "w-1".to_owned(),
                    at: "10.0.0.2".to_owned(),
                })),
            }),
            ..Member::default()
        })),
    };
    let control_json = json!({ "kind": "control", "name": "ctl-0", "at": "10.0.0.1" });
    let member_json = json!({
        "kind": "worker",
        "name": "w-1",
        "at": "10.0.0.2",
        "membership": "serving",
        "health": "alive",
    });

    assert_eq!(
        shape::answer_to_json(&dynamic(&control, "virtax.control.cluster.NodeAnswer")),
        control_json
    );
    assert_eq!(
        shape::answer_to_json(&dynamic(&member, "virtax.control.cluster.NodeAnswer")),
        member_json
    );
    assert_eq!(
        back::<NodeAnswer>(control_json, "virtax.control.cluster.NodeAnswer"),
        control
    );
    assert_eq!(
        back::<NodeAnswer>(member_json, "virtax.control.cluster.NodeAnswer"),
        member
    );
}

#[test]
fn a_failure_keeps_its_class_reason_and_details() {
    let status = virtax_program::failure(
        tonic::Code::NotFound,
        "no such node",
        "virtax.control.cluster.NoSuchNode",
        &NoSuchNode {
            node: "worker-9".to_owned(),
        },
    );

    assert_eq!(
        shape::failure(&status).json(),
        json!({ "failure": "missing", "reason": "no such node", "node": "worker-9" })
    );
}

#[test]
fn a_request_the_operation_does_not_take_is_invalid() {
    let descriptor = shape::descriptor("virtax.control.machine.GetRequest").expect("get");

    assert!(shape::from_json(descriptor, json!({ "nothing": 1 })).is_err());
    let _: GetRequest = back(
        json!({ "machine": "m-1" }),
        "virtax.control.machine.GetRequest",
    );
}

#[test]
fn a_stream_ends_with_its_failure() {
    let phase = Event {
        at: 7,
        time: None,
        what: Some(event::What::MachinePhase(MachinePhase {
            machine: "m-1".to_owned(),
            from: Phase::Stopped.into(),
            to: Phase::Running.into(),
        })),
    };
    let expected = json!({
        "at": 7,
        "what": "machine-phase",
        "machine": "m-1",
        "from": "stopped",
        "to": "running",
    });

    assert_eq!(
        shape::answer_to_json(&dynamic(&phase, "virtax.control.cluster.Event")),
        expected
    );
    assert_eq!(
        back::<Event>(expected, "virtax.control.cluster.Event"),
        phase
    );
    let failed = shape::failure(&tonic::Status::unavailable("no leader"));
    assert_eq!(failed.class, Class::Unavailable);
    assert_eq!(
        failed.json(),
        json!({ "failure": "unavailable", "reason": "no leader" })
    );
}

#[test]
fn what_the_page_sends_up_is_the_operation_input() {
    let first: ConsoleRequest = shape::said(
        &json!({ "machine": "m-1" }),
        "virtax.control.machine.ConsoleRequest",
        Said::First,
    )
    .expect("the machine")
    .transcode_to()
    .expect("it decodes");
    let later: ConsoleRequest = shape::said(
        &json!({ "bytes": "bHM=" }),
        "virtax.control.machine.ConsoleRequest",
        Said::Later,
    )
    .expect("a chunk")
    .transcode_to()
    .expect("it decodes");
    let echoed = Chunk {
        bytes: b"m-1:ls".to_vec(),
    };

    assert_eq!(
        first.request,
        Some(console_request::Request::Machine("m-1".to_owned()))
    );
    assert_eq!(
        later.request,
        Some(console_request::Request::Typed(Chunk {
            bytes: b"ls".to_vec()
        }))
    );
    assert_eq!(
        shape::answer_to_json(&dynamic(&echoed, "virtax.control.machine.Chunk")),
        json!({ "bytes": "bS0xOmxz" })
    );
}

#[test]
fn the_console_can_read_a_case_of_its_own() {
    let descriptor = shape::descriptor("virtax.control.machine.ConsoleRequest").expect("console");
    let oneof = shape::lone_oneof(&descriptor).expect("one oneof");
    let mut cases = oneof.fields();
    let (start, then) = (
        cases.next().expect("the machine"),
        cases.next().expect("a chunk"),
    );

    let first = shape::case_from_json(descriptor.clone(), &start, json!("m-1")).expect("first");
    let later =
        shape::case_from_json(descriptor, &then, json!({ "bytes": "bHM=" })).expect("later");

    assert_eq!(first.descriptor().name(), "ConsoleRequest");
    assert_eq!(
        later
            .transcode_to::<ConsoleRequest>()
            .expect("decodes")
            .request,
        Some(console_request::Request::Typed(Chunk {
            bytes: b"ls".to_vec()
        }))
    );
}

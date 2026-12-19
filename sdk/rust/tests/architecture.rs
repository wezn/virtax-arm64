#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use fake::{Fake, lock, placed};
use virtax::{Architecture, Bytes, Member, Size};
use virtax_client::api::{cluster as c, disk as d, machine as m};
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

#[test]
fn an_architecture_is_written_and_read_as_the_spec_names_it() {
    assert_eq!(Architecture::X86_64.to_string(), "x86-64");
    assert_eq!(Architecture::Arm64.to_string(), "arm64");
    assert_eq!(
        "x86-64".parse::<Architecture>().unwrap(),
        Architecture::X86_64
    );
    assert_eq!(
        "arm64".parse::<Architecture>().unwrap(),
        Architecture::Arm64
    );
    assert!("amd64".parse::<Architecture>().is_err());
}

#[tokio::test]
async fn an_architecture_is_asked_for_only_where_it_is_given() {
    let (fake, client) = Fake::start().await;
    client
        .disks()
        .from_image("docker.io/library/nginx:1.29")
        .architecture(Architecture::Arm64)
        .await
        .unwrap();
    client
        .disks()
        .from_image("docker.io/library/nginx:1.29")
        .await
        .unwrap();
    let asked = fake.asked::<d::FromImageRequest>("Disk.FromImage");
    assert_eq!(
        asked[0].architecture,
        Some(model::Architecture::Arm64 as i32)
    );
    assert_eq!(
        asked[1].architecture, None,
        "what the cluster chooses, unless given"
    );

    client
        .machines()
        .create_efi("dsk_win", Size::new(2, Bytes::gib(4)))
        .architecture(Architecture::X86_64)
        .await
        .unwrap();
    client
        .machines()
        .create_efi("dsk_win", Size::new(2, Bytes::gib(4)))
        .await
        .unwrap();
    let efi = |asked: &m::CreateRequest| match asked
        .start
        .as_ref()
        .and_then(|start| start.from.clone())
    {
        Some(model::start::From::Efi(efi)) => efi,
        other => panic!("not an efi machine: {other:?}"),
    };
    let asked = fake.asked::<m::CreateRequest>("Machine.Create");
    assert_eq!(
        efi(&asked[0]).architecture,
        Some(model::Architecture::X8664 as i32)
    );
    assert_eq!(efi(&asked[1]).architecture, None);
}

#[tokio::test]
async fn what_a_machine_or_a_point_needs_is_x86_64_when_the_cluster_says_nothing() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_old", model::Phase::Running));
    let mut arm = placed("mch_arm", model::Phase::Running);
    arm.needs = Some(model::Needs {
        architecture: model::Architecture::Arm64 as i32,
        interrupt_controller: None,
    });
    fake.state.put(arm);
    let old = client.machine("mch_old").get().await.unwrap();
    assert_eq!(old.needs.architecture, Architecture::X86_64);
    let new = client.machine("mch_arm").get().await.unwrap();
    assert_eq!(new.needs.architecture, Architecture::Arm64);

    for (id, needs) in [
        ("pnt_old", None),
        ("pnt_arm", Some(model::Architecture::Arm64)),
    ] {
        lock(&fake.state.points).insert(
            id.into(),
            model::Point {
                id: id.into(),
                of: "mch_arm".into(),
                needs: needs.map(|architecture| model::Needs {
                    architecture: architecture as i32,
                    interrupt_controller: None,
                }),
                ..Default::default()
            },
        );
    }
    assert_eq!(
        client
            .point("pnt_old")
            .get()
            .await
            .unwrap()
            .needs
            .architecture,
        Architecture::X86_64
    );
    assert_eq!(
        client
            .point("pnt_arm")
            .get()
            .await
            .unwrap()
            .needs
            .architecture,
        Architecture::Arm64
    );
}

#[tokio::test]
async fn a_disk_says_its_architecture_only_when_the_cluster_does() {
    let (fake, client) = Fake::start().await;
    for (id, architecture) in [
        ("dsk_old", None),
        ("dsk_arm", Some(model::Architecture::Arm64 as i32)),
        ("dsk_newer", Some(7)),
    ] {
        lock(&fake.state.disks).insert(
            id.into(),
            model::Disk {
                id: id.into(),
                ready: true,
                architecture,
                ..Default::default()
            },
        );
    }
    assert_eq!(
        client.disk("dsk_old").get().await.unwrap().architecture,
        None
    );
    assert_eq!(
        client.disk("dsk_arm").get().await.unwrap().architecture,
        Some(Architecture::Arm64)
    );
    assert_eq!(
        client.disk("dsk_newer").get().await.unwrap().architecture,
        None,
        "an architecture this build does not know is none it can name"
    );
}

#[tokio::test]
async fn a_node_says_its_architecture_and_the_totals_say_each_one() {
    let (fake, client) = Fake::start().await;
    let arm = model::Has {
        architecture: model::Architecture::Arm64 as i32,
        interrupt_controllers: Vec::new(),
    };
    let worker = |name: &str, has: Option<model::Has>| cluster::Member {
        has,
        node: Some(cluster::Learner {
            kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                name: name.into(),
                at: "10.0.0.11".into(),
            })),
        }),
        ..Default::default()
    };
    fake.answer(
        "Cluster.Nodes",
        &c::NodesAnswer {
            controls: vec![
                cluster::Control {
                    name: "ctl-0".into(),
                    has: Some(arm.clone()),
                    ..Default::default()
                },
                cluster::Control {
                    name: "ctl-1".into(),
                    ..Default::default()
                },
            ],
            members: vec![
                worker("worker-1", Some(arm.clone())),
                worker("worker-2", None),
                cluster::Member {
                    has: Some(arm),
                    node: Some(cluster::Learner {
                        kind: Some(cluster::learner::Kind::Ingress(cluster::Ingress {
                            name: "ingress-1".into(),
                            at: "10.0.0.21".into(),
                        })),
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    );
    let nodes = client.nodes().await.unwrap();
    assert_eq!(nodes.controls[0].architecture, Some(Architecture::Arm64));
    assert_eq!(
        nodes.controls[1].architecture, None,
        "a node that has not said says none"
    );
    let has = |member: &Member| match member {
        Member::Worker(worker) => worker.has.as_ref().map(|has| has.architecture),
        Member::Ingress(ingress) => ingress.architecture,
        _ => unreachable!(),
    };
    assert_eq!(
        nodes.members.iter().map(has).collect::<Vec<_>>(),
        [Some(Architecture::Arm64), None, Some(Architecture::Arm64)]
    );

    fake.answer(
        "Cluster.Totals",
        &c::Totals {
            workers: 2,
            by_architecture: vec![
                c::ArchitectureTotals {
                    architecture: model::Architecture::X8664 as i32,
                    workers: 1,
                    machines: 3,
                    cpus: 8,
                    memory: 32 << 30,
                    memory_used: 4 << 30,
                },
                c::ArchitectureTotals {
                    architecture: model::Architecture::Arm64 as i32,
                    workers: 1,
                    machines: 0,
                    cpus: 64,
                    memory: 128 << 30,
                    memory_used: 0,
                },
            ],
            ..Default::default()
        },
    );
    let totals = client.totals().await.unwrap();
    assert_eq!(
        totals
            .by_architecture
            .iter()
            .map(|one| (
                one.architecture,
                one.workers,
                one.machines,
                one.cpus,
                one.memory
            ))
            .collect::<Vec<_>>(),
        [
            (Architecture::X86_64, 1, 3, 8, Bytes::gib(32)),
            (Architecture::Arm64, 1, 0, 64, Bytes::gib(128))
        ]
    );
    fake.answer("Cluster.Totals", &c::Totals::default());
    assert!(
        client.totals().await.unwrap().by_architecture.is_empty(),
        "a control of a build before architectures says none"
    );
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn an_architecture_is_written_in_json_by_the_spec_s_names() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_old", model::Phase::Running));
    let machine = client.machine("mch_old").get().await.unwrap();
    assert_eq!(
        serde_json::to_value(&machine).unwrap()["needs"],
        serde_json::json!({ "architecture": "x86-64" })
    );
    lock(&fake.state.disks).insert(
        "dsk_arm".into(),
        model::Disk {
            id: "dsk_arm".into(),
            architecture: Some(model::Architecture::Arm64 as i32),
            ..Default::default()
        },
    );
    lock(&fake.state.disks).insert(
        "dsk_old".into(),
        model::Disk {
            id: "dsk_old".into(),
            ..Default::default()
        },
    );
    let arm = serde_json::to_value(client.disk("dsk_arm").get().await.unwrap()).unwrap();
    assert_eq!(arm["architecture"], "arm64");
    let old = serde_json::to_value(client.disk("dsk_old").get().await.unwrap()).unwrap();
    assert!(
        old.get("architecture").is_none(),
        "a field with no value is left out"
    );
}

#[tokio::test]
async fn an_architecture_this_build_does_not_know_is_none_it_names() {
    let (fake, client) = Fake::start().await;
    let newer = model::Has {
        architecture: 7,
        interrupt_controllers: Vec::new(),
    };
    fake.answer(
        "Cluster.Nodes",
        &c::NodesAnswer {
            controls: vec![cluster::Control {
                name: "ctl-0".into(),
                has: Some(newer),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    assert_eq!(client.nodes().await.unwrap().controls[0].architecture, None);
    fake.answer(
        "Cluster.Totals",
        &c::Totals {
            by_architecture: vec![c::ArchitectureTotals {
                architecture: 7,
                workers: 1,
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    assert!(client.totals().await.unwrap().by_architecture.is_empty());
}

#[tokio::test]
async fn an_arm64_machine_says_its_interrupt_controller_and_a_worker_what_it_gives() {
    let (fake, client) = Fake::start().await;
    client
        .machines()
        .create_oci("dsk_arm", Size::new(2, Bytes::gib(1)))
        .interrupt_controller(virtax::InterruptController::GicV2)
        .await
        .unwrap();
    client
        .machines()
        .create_oci("dsk_arm", Size::new(2, Bytes::gib(1)))
        .await
        .unwrap();
    let oci = |asked: &m::CreateRequest| match asked
        .start
        .as_ref()
        .and_then(|start| start.from.clone())
    {
        Some(model::start::From::Oci(oci)) => oci,
        other => panic!("not an oci machine: {other:?}"),
    };
    let asked = fake.asked::<m::CreateRequest>("Machine.Create");
    assert_eq!(
        oci(&asked[0]).interrupt_controller,
        Some(model::InterruptController::GicV2 as i32)
    );
    assert_eq!(
        oci(&asked[1]).interrupt_controller,
        None,
        "what the cluster chooses, unless given"
    );

    let mut arm = placed("mch_arm", model::Phase::Running);
    arm.needs = Some(model::Needs {
        architecture: model::Architecture::Arm64 as i32,
        interrupt_controller: Some(model::InterruptController::GicV2 as i32),
    });
    fake.state.put(arm);
    let needs = client.machine("mch_arm").get().await.unwrap().needs;
    assert_eq!(
        needs.interrupt_controller,
        Some(virtax::InterruptController::GicV2)
    );
    assert_eq!(virtax::InterruptController::GicV2.to_string(), "gic-v2");
    fake.state.put(placed("mch_x86", model::Phase::Running));
    assert_eq!(
        client
            .machine("mch_x86")
            .get()
            .await
            .unwrap()
            .needs
            .interrupt_controller,
        None,
        "an x86-64 machine needs none"
    );

    fake.answer(
        "Cluster.Nodes",
        &c::NodesAnswer {
            members: vec![cluster::Member {
                has: Some(model::Has {
                    architecture: model::Architecture::Arm64 as i32,
                    interrupt_controllers: vec![
                        model::InterruptController::GicV3 as i32,
                        model::InterruptController::GicV2 as i32,
                    ],
                }),
                node: Some(cluster::Learner {
                    kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                        name: "worker-1".into(),
                        at: "10.0.0.11".into(),
                    })),
                }),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    let nodes = client.nodes().await.unwrap();
    let Member::Worker(worker) = &nodes.members[0] else {
        panic!("a worker")
    };
    assert_eq!(
        worker.has.as_ref().unwrap().interrupt_controllers,
        [
            virtax::InterruptController::GicV3,
            virtax::InterruptController::GicV2
        ]
    );
}

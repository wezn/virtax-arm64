#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, placed};
use virtax::{
    Block, Bytes, Egress, Kind, Most, Net, Phase, Ports, Protocol, Rule, SecretFile, SecretRef,
    Size, UsesService, WhenItEnds,
};
use virtax_client::api::{disk as d, inside as i, machine as m, network as n, point as p};
use virtax_machine::proto as model;

#[tokio::test]
async fn an_oci_machine_is_asked_for_with_everything_its_builder_was_given() {
    let (fake, client) = Fake::start().await;
    client
        .machines()
        .create_oci("dsk_boot", Size::new(4, Bytes::gib(8)))
        .most(Most::new().cpus(16).memory(Bytes::gib(64)))
        .name("api")
        .label("tier", "web")
        .tag("blue")
        .command(["/app/server"])
        .args(["--port", "8080"])
        .workdir("/app")
        .user("app")
        .when_it_ends(WhenItEnds::RestartOnFailure)
        .stop_signal("RTMIN+3")
        .env("LOG_LEVEL", "info")
        .env("PAYMENTS_KEY", SecretRef::new("sto_1", "STRIPE_KEY"))
        .env_from("sto_1")
        .file(
            SecretFile::new("/run/secrets/db", SecretRef::new("sto_1", "DATABASE_URL"))
                .mode(0o400)
                .user("app"),
        )
        .service(UsesService::new("metrics").config(r#"{"interval":"10s"}"#))
        .block(Block::new("data", "dsk_data").mount_at("/data"))
        .net(
            Net::new("inner", "net_2")
                .address("10.232.4.98")
                .egress(Egress::Rules(vec![
                    Rule::allow("10.0.0.0/8")
                        .protocol(Protocol::Tcp)
                        .ports(Ports::Span(5432, 5433)),
                    Rule::deny("0.0.0.0/0"),
                ]))
                .found_as("db"),
        )
        .on("worker-2")
        .await
        .unwrap();
    let [asked] = fake
        .asked::<m::CreateRequest>("Machine.Create")
        .try_into()
        .unwrap();
    let described = asked.described.unwrap();
    assert_eq!(described.name.as_deref(), Some("api"));
    assert_eq!(described.labels.unwrap().labels["tier"], "web");
    assert_eq!(described.tags.unwrap().tags, ["blue"]);
    assert_eq!(asked.on.as_deref(), Some("worker-2"));
    let Some(model::start::From::Oci(oci)) = asked.start.unwrap().from else {
        panic!("not an oci start")
    };
    assert_eq!(oci.disk, "dsk_boot");
    let size = oci.size.unwrap();
    assert_eq!((size.cpus, size.memory), (4, 8 << 30));
    assert_eq!(
        size.most.unwrap(),
        model::MostGiven {
            cpus: Some(16),
            memory: Some(64 << 30)
        }
    );
    let inside = oci.inside.unwrap();
    let run = inside.run.unwrap();
    assert_eq!(run.command, ["/app/server"]);
    assert_eq!(run.args, ["--port", "8080"]);
    assert_eq!(run.workdir.as_deref(), Some("/app"));
    assert_eq!(run.user.as_deref(), Some("app"));
    assert_eq!(run.when_it_ends(), model::WhenItEnds::RestartOnFailure);
    assert_eq!(run.stop_signal.as_deref(), Some("RTMIN+3"));
    let environment = inside.environment.unwrap();
    assert_eq!(
        environment.env["LOG_LEVEL"].env_value,
        Some(model::env_value::EnvValue::Value("info".into()))
    );
    assert_eq!(
        environment.env["PAYMENTS_KEY"].env_value,
        Some(model::env_value::EnvValue::Secret(model::SecretRef {
            store: "sto_1".into(),
            name: "STRIPE_KEY".into()
        }))
    );
    assert_eq!(environment.env_from, ["sto_1"]);
    assert_eq!(environment.files[0].mode, Some(0o400));
    assert_eq!(
        inside.services[0].config.as_deref(),
        Some(r#"{"interval":"10s"}"#)
    );
    let [data, inner] = asked.devices.try_into().unwrap();
    assert_eq!(
        data.kind,
        Some(model::device::Kind::Block(model::BlockDevice {
            name: "data".into(),
            disk: "dsk_data".into(),
            mount_at: Some("/data".into()),
        }))
    );
    let Some(model::device::Kind::Net(inner)) = inner.kind else {
        panic!("not a net")
    };
    assert_eq!(
        (inner.name.as_str(), inner.network.as_str()),
        ("inner", "net_2")
    );
    assert_eq!(inner.address.as_deref(), Some("10.232.4.98"));
    assert_eq!(inner.names, ["db"]);
    let Some(model::egress::Egress::Rules(rules)) = inner.egress.unwrap().egress else {
        panic!("not rules")
    };
    assert_eq!(rules.rules[0].action(), model::rule::Action::Allow);
    assert_eq!(rules.rules[0].protocol(), model::rule::Protocol::Tcp);
    assert_eq!(
        rules.rules[0].ports[0].port_or_range,
        Some(model::port_or_range::PortOrRange::Ports(model::PortRange {
            from: 5432,
            to: 5433
        }))
    );
    assert_eq!(rules.rules[1].action(), model::rule::Action::Deny);
}

#[tokio::test]
async fn an_efi_machine_and_one_from_a_point_start_as_they_say() {
    let (fake, client) = Fake::start().await;
    client
        .machines()
        .create_efi("dsk_win", Size::new(4, Bytes::gib(16)))
        .net(Net::new("main", "net_1").egress(Egress::Nothing))
        .await
        .unwrap();
    client
        .machines()
        .create_from_point("pnt_1", "dsk_copy")
        .name("fork")
        .await
        .unwrap();
    let [efi, point] = fake
        .asked::<m::CreateRequest>("Machine.Create")
        .try_into()
        .unwrap();
    assert_eq!(
        efi.start.unwrap().from,
        Some(model::start::From::Efi(model::FromEfi {
            architecture: None,
            disk: "dsk_win".into(),
            size: Some(model::Size {
                cpus: 4,
                memory: 16 << 30,
                most: None
            }),
        }))
    );
    let Some(model::device::Kind::Net(net)) = efi.devices[0].kind.clone() else {
        panic!("not a net")
    };
    assert_eq!(
        net.egress.unwrap().egress,
        Some(model::egress::Egress::Everything(false))
    );
    assert_eq!(
        point.start.unwrap().from,
        Some(model::start::From::Point(model::FromPoint {
            point: "pnt_1".into(),
            disk: "dsk_copy".into()
        }))
    );
}

#[tokio::test]
async fn lists_are_narrowed_as_asked() {
    let (fake, client) = Fake::start().await;
    client
        .machines()
        .list()
        .on("worker-1")
        .phase(Phase::Hibernated)
        .kind(Kind::Efi)
        .network("net_1")
        .disk("dsk_1")
        .name("web")
        .label("tier", "web")
        .tag("blue")
        .await
        .unwrap();
    let [machines] = fake
        .asked::<m::ListRequest>("Machine.List")
        .try_into()
        .unwrap();
    assert_eq!(machines.on.as_deref(), Some("worker-1"));
    assert_eq!(machines.phase(), model::Phase::Hibernated);
    assert_eq!(machines.kind(), model::Kind::Efi);
    assert_eq!(machines.network.as_deref(), Some("net_1"));
    assert_eq!(machines.disk.as_deref(), Some("dsk_1"));
    let matching = machines.matching.unwrap();
    assert_eq!(matching.name.as_deref(), Some("web"));
    assert_eq!(matching.labels["tier"], "web");
    assert_eq!(matching.tags, ["blue"]);

    let disks = client
        .disks()
        .list()
        .frozen(true)
        .unused()
        .tag("old")
        .await
        .unwrap();
    assert_eq!(disks.len(), 2);
    let [disks] = fake
        .asked::<d::ListRequest>("Disk.List")
        .try_into()
        .unwrap();
    assert_eq!((disks.frozen, disks.unused), (Some(true), Some(true)));
    assert_eq!(disks.matching.unwrap().tags, ["old"]);

    client.points().list().of("mch_1").await.unwrap();
    let [points] = fake
        .asked::<p::ListRequest>("Point.List")
        .try_into()
        .unwrap();
    assert_eq!(points.of.as_deref(), Some("mch_1"));

    client.networks().list().label("team", "a").await.unwrap();
    let [networks] = fake
        .asked::<n::ListRequest>("Network.List")
        .try_into()
        .unwrap();
    assert_eq!(networks.matching.unwrap().labels["team"], "a");
}

#[tokio::test]
async fn a_machines_operations_send_what_they_were_given() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Running));
    let web = client.machine("mch_1");

    web.stop()
        .force()
        .grace(Duration::from_secs(30))
        .await
        .unwrap();
    let [stop] = fake
        .asked::<m::StopRequest>("Machine.Stop")
        .try_into()
        .unwrap();
    assert_eq!((stop.force, stop.grace), (Some(true), Some(30)));

    fake.state.put(placed("mch_1", model::Phase::Running));
    web.move_().to("worker-3").await.unwrap();
    let [moved] = fake
        .asked::<m::MoveRequest>("Machine.Move")
        .try_into()
        .unwrap();
    assert_eq!(moved.to.as_deref(), Some("worker-3"));

    web.resize().cpus(6).memory(Bytes::gib(12)).await.unwrap();
    let [resize] = fake
        .asked::<m::ResizeRequest>("Machine.Resize")
        .try_into()
        .unwrap();
    assert_eq!((resize.cpus, resize.memory), (Some(6), Some(12 << 30)));

    let point = web.capture().name("before the upgrade").await.unwrap();
    assert_eq!(
        point.disk("boot").map(|disk| disk.as_str()),
        Some("dsk_frozen")
    );
    let [capture] = fake
        .asked::<m::CaptureRequest>("Machine.Capture")
        .try_into()
        .unwrap();
    assert_eq!(
        capture.described.unwrap().name.as_deref(),
        Some("before the upgrade")
    );

    web.update()
        .labels([("tier", "db")])
        .tags(Vec::<String>::new())
        .await
        .unwrap();
    let [update] = fake
        .asked::<m::UpdateRequest>("Machine.Update")
        .try_into()
        .unwrap();
    let described = update.described.unwrap();
    assert_eq!(described.name, None);
    assert_eq!(described.labels.unwrap().labels.len(), 1);
    assert!(described.tags.unwrap().tags.is_empty());

    web.plug(Block::new("scratch", "dsk_s")).await.unwrap();
    web.unplug("scratch").await.unwrap();
    web.egress("main", Egress::Nothing).await.unwrap();
    web.names("main", ["db", "primary"]).await.unwrap();
    let [unplug] = fake
        .asked::<m::UnplugRequest>("Machine.Unplug")
        .try_into()
        .unwrap();
    assert_eq!(unplug.name, "scratch");
    let [names] = fake
        .asked::<m::NamesRequest>("Machine.Names")
        .try_into()
        .unwrap();
    assert_eq!(
        (names.net.as_str(), names.names.as_slice()),
        ("main", ["db".to_owned(), "primary".to_owned()].as_slice())
    );

    web.set_environment(virtax::Environment::new().env("A", "1"))
        .await
        .unwrap();
    web.set_services([UsesService::new("metrics")])
        .await
        .unwrap();
    let [environment] = fake
        .asked::<i::EnvironmentRequest>("Inside.Environment")
        .try_into()
        .unwrap();
    assert!(environment.environment.unwrap().env.contains_key("A"));
    let [services] = fake
        .asked::<i::ServicesRequest>("Inside.Services")
        .try_into()
        .unwrap();
    assert_eq!(services.services[0].service, "metrics");
}

#[tokio::test]
async fn disks_networks_and_points_send_what_they_were_given() {
    let (fake, client) = Fake::start().await;
    client
        .disks()
        .create(Bytes::gib(100))
        .name("data")
        .await
        .unwrap();
    let [create] = fake
        .asked::<d::CreateRequest>("Disk.Create")
        .try_into()
        .unwrap();
    assert_eq!(create.size, 100 << 30);

    let image = client
        .disks()
        .from_image("ghcr.io/me/app:1")
        .credential("crd_1")
        .await
        .unwrap();
    assert!(matches!(
        image.state,
        virtax::DiskState::Making { waiting: Some(_) }
    ));
    client
        .disks()
        .from_image("docker.io/me/app:1")
        .sign_in("me", SecretRef::new("sto_1", "HUB"))
        .await
        .unwrap();
    let [with_credential, signed_in] = fake
        .asked::<d::FromImageRequest>("Disk.FromImage")
        .try_into()
        .unwrap();
    assert_eq!(with_credential.credential.as_deref(), Some("crd_1"));
    assert!(with_credential.credentials.is_none());
    let credentials = signed_in.credentials.unwrap();
    assert_eq!(credentials.username, "me");
    assert!(matches!(
        credentials.password,
        Some(d::credentials::Password::Secret(_))
    ));

    client
        .disks()
        .from_url("https://images.example.com/w.raw")
        .await
        .unwrap();
    let [url] = fake
        .asked::<d::FromUrlRequest>("Disk.FromUrl")
        .try_into()
        .unwrap();
    assert_eq!(url.url, "https://images.example.com/w.raw");

    let disk = client.disk("dsk_1");
    disk.copy().name("copy").await.unwrap();
    assert_eq!(
        disk.grow(Bytes::gib(200)).await.unwrap().size,
        Bytes::gib(200)
    );
    disk.ready().await.unwrap();
    assert_eq!(disk.remove().await.unwrap().as_str(), "dsk_1");
    let [grow] = fake
        .asked::<d::GrowRequest>("Disk.Grow")
        .try_into()
        .unwrap();
    assert_eq!(grow.size, 200 << 30);

    client.networks().create().name("db").await.unwrap();
    client.network("net_1").update().name("").await.unwrap();
    client.network("net_1").remove().await.unwrap();
    let [update] = fake
        .asked::<n::UpdateRequest>("Network.Update")
        .try_into()
        .unwrap();
    assert_eq!(update.described.unwrap().name.as_deref(), Some(""));

    let point = client.point("pnt_1");
    point.ready().await.unwrap();
    point.update().tag("kept").await.unwrap();
    point.remove().await.unwrap();
    assert_eq!(
        fake.methods(),
        [
            "Disk.Create",
            "Disk.FromImage",
            "Disk.FromImage",
            "Disk.FromUrl",
            "Disk.Copy",
            "Disk.Grow",
            "Disk.Ready",
            "Disk.Remove",
            "Network.Create",
            "Network.Update",
            "Network.Remove",
            "Point.Ready",
            "Point.Update",
            "Point.Remove",
        ]
    );
}

#[tokio::test]
async fn getting_or_listing_machines_is_one_call() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Running));
    fake.state.put(placed("mch_2", model::Phase::Stopped));
    let machine = client.machines().get("mch_1").await.unwrap();
    assert_eq!(machine.shape.blocks().count(), 1);
    assert_eq!(machine.shape.nets().count(), 1);
    assert_eq!(client.machines().list().await.unwrap().len(), 2);
    assert_eq!(fake.methods(), ["Machine.Get", "Machine.List"]);
}

#[tokio::test]
async fn a_net_whose_kept_egress_says_nothing_is_shown_as_letting_nothing_out() {
    let (fake, client) = Fake::start().await;
    let mut kept = placed("mch_1", model::Phase::Running);
    for device in kept
        .shape
        .iter_mut()
        .flat_map(|shape| shape.devices.iter_mut())
    {
        if let Some(model::device::Kind::Net(net)) = device.kind.as_mut() {
            net.egress = Some(model::Egress { egress: None });
        }
    }
    fake.state.put(kept);
    let machine = client.machines().get("mch_1").await.unwrap();
    let egress: Vec<&Egress> = machine.shape.nets().map(|net| &net.egress).collect();
    assert_eq!(egress, [&Egress::Nothing]);
}

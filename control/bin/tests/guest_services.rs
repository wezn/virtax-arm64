mod common;

use std::net::SocketAddr;

use tonic::Code;
use virtax_control_api::inside::inside_client::InsideClient;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_control_api::{PORT, inside, machine};
use virtax_machine::proto::{FromOci, Inside, Size, Start, UsesService, start};
use virtax_program::testing::{Running, loopback, tcp};

#[tokio::test]
async fn a_machine_is_given_only_the_guest_services_the_configuration_has() {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"

            [[common.guest_services]]
            name = "agent"
            image = "registry.example.com/agent"
            command = ["agent"]
            hooks = []

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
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
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    let uses = |name: &str| UsesService {
        service: name.to_owned(),
        config: None,
    };

    let unknown = InsideClient::with_interceptor(api.clone(), proof.clone())
        .services(inside::ServicesRequest {
            machine: "mch_none".to_owned(),
            services: vec![uses("agent"), uses("nope")],
        })
        .await
        .unwrap_err();
    assert_eq!(unknown.code(), Code::NotFound);
    let detail: virtax_cluster::proto::NoSuchGuestService =
        virtax_program::failure_detail(&unknown, "virtax.cluster.NoSuchGuestService").unwrap();
    assert_eq!(detail.service, "nope");

    let made = MachineClient::with_interceptor(api.clone(), proof.clone())
        .create(machine::CreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    interrupt_controller: None,
                    disk: "dsk_none".to_owned(),
                    size: Some(Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                    inside: Some(Inside {
                        services: vec![uses("nope")],
                        ..Default::default()
                    }),
                }))),
            }),
            on: Some("worker-0".to_owned()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(made.code(), Code::NotFound);

    let known = InsideClient::with_interceptor(api.clone(), proof.clone())
        .services(inside::ServicesRequest {
            machine: "mch_none".to_owned(),
            services: vec![uses("agent")],
        })
        .await
        .unwrap_err();
    assert_ne!(
        known.message(),
        unknown.message(),
        "a known service passes the check and the machine is looked for"
    );
    drop(api);
    assert!(running.stop().await.success());
}

//! A machine asked with more than 64 processors, to start with or as the
//! most it may be grown to, is refused before anything is made: on every
//! kind of machine.

mod common;

use std::net::SocketAddr;

use tonic::Code;
use virtax_control_api::PORT;
use virtax_control_api::machine;
use virtax_control_api::machine::machine_client::MachineClient;
use virtax_machine::proto as model;
use virtax_program::testing::{Running, loopback, tcp};

fn size(cpus: u32, most: Option<u32>) -> Option<model::Size> {
    Some(model::Size {
        cpus,
        memory: 1 << 30,
        most: most.map(|cpus| model::MostGiven {
            cpus: Some(cpus),
            memory: None,
        }),
    })
}

fn oci(size: Option<model::Size>) -> machine::CreateRequest {
    machine::CreateRequest {
        start: Some(model::Start {
            from: Some(model::start::From::Oci(Box::new(model::FromOci {
                interrupt_controller: None,
                disk: "dsk_none".to_owned(),
                size,
                inside: None,
            }))),
        }),
        described: None,
        devices: Vec::new(),
        on: None,
    }
}

fn efi(size: Option<model::Size>) -> machine::CreateRequest {
    machine::CreateRequest {
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                disk: "dsk_none".to_owned(),
                size,
                architecture: None,
            })),
        }),
        described: None,
        devices: Vec::new(),
        on: None,
    }
}

#[tokio::test]
async fn a_machine_with_more_than_64_processors_is_refused_before_anything_is_made() {
    let directory = tempfile::tempdir().expect("a directory");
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

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .expect("the configuration is written");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("the path is UTF-8")],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    let mut m = MachineClient::with_interceptor(api, proof);

    for (asked, request) in [
        (65, oci(size(65, None))),
        (65, oci(size(1, Some(65)))),
        (128, oci(size(2, Some(128)))),
        (65, efi(size(65, None))),
        (65, efi(size(1, Some(65)))),
    ] {
        let refused = m.create(request).await.expect_err("refused");
        assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
        assert_eq!(refused.message(), "a machine has at most 64 processors");
        let detail: model::TooManyProcessors =
            virtax_program::failure_detail(&refused, "virtax.machine.TooManyProcessors")
                .expect("the refusal says the processors asked");
        assert_eq!(detail.cpus, asked);
    }
    // 64 is no refusal of this kind: what is refused then is something else.
    for request in [oci(size(64, None)), oci(size(1, Some(64)))] {
        let refused = m.create(request).await.expect_err("no such disk");
        assert!(
            virtax_program::failure_detail::<model::TooManyProcessors>(
                &refused,
                "virtax.machine.TooManyProcessors"
            )
            .is_none(),
            "{refused:?}"
        );
    }
}

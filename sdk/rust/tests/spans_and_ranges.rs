#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, failure, lock};
use prost::Message;
use tonic::Code;
use virtax::{Conflict, Error, Invalid};
use virtax_client::api::{self, machine as m, network as n};
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

#[tokio::test]
async fn a_move_sends_its_span_in_milliseconds() {
    let (fake, client) = Fake::start().await;
    fake.state.put(fake::placed("mch_1", model::Phase::Running));
    client
        .machine("mch_1")
        .move_()
        .to("worker-2")
        .held_still_at_most(Duration::from_millis(50))
        .await
        .unwrap();
    client.machine("mch_1").move_().await.unwrap();
    let asked = fake.asked::<m::MoveRequest>("Machine.Move");
    assert_eq!(asked[0].held_still_at_most, Some(50));
    assert_eq!(asked[0].to.as_deref(), Some("worker-2"));
    assert_eq!(asked[1].held_still_at_most, None);
}

#[tokio::test]
async fn a_host_that_wakes_and_a_network_with_a_range_say_so() {
    let (fake, client) = Fake::start().await;
    fake.answer(
        "Host.Create",
        &cluster::Host {
            id: "hst_1".into(),
            wakes: true,
            ..Default::default()
        },
    );
    let host = client
        .hosts()
        .create("www.example.org", virtax::HostTarget::new("mch_1", 80))
        .wakes()
        .await
        .unwrap();
    assert!(host.wakes);
    assert_eq!(
        fake.asked::<api::host::CreateRequest>("Host.Create")[0].wakes,
        Some(true)
    );

    client
        .networks()
        .create()
        .range("10.70.4.0/24")
        .await
        .unwrap();
    client.networks().create().await.unwrap();
    let asked = fake.asked::<n::CreateRequest>("Network.Create");
    assert_eq!(asked[0].range.as_deref(), Some("10.70.4.0/24"));
    assert_eq!(asked[1].range, None);

    lock(&fake.state.networks).insert(
        "net_2".into(),
        model::Network {
            id: "net_2".into(),
            range: Some("10.70.4.0/24".into()),
            ..Default::default()
        },
    );
    let network = client.networks().get("net_2").await.unwrap();
    assert_eq!(network.range.as_deref(), Some("10.70.4.0/24"));
}

type Case = (
    Code,
    &'static str,
    &'static str,
    Vec<u8>,
    &'static str,
    fn(&Error) -> bool,
);

#[tokio::test]
async fn the_failures_of_spans_and_ranges_come_with_their_fields() {
    let (fake, client) = Fake::start().await;
    let cases: Vec<Case> = vec![
        (
            Code::InvalidArgument,
            "the longest a machine may be held still is more than nothing",
            "virtax.control.machine.NotASpan",
            m::NotASpan {
                held_still_at_most: 0,
            }
            .encode_to_vec(),
            "held still at most 0 ms",
            |e| {
                matches!(
                    e,
                    Error::Invalid(Invalid::NotASpan {
                        held_still_at_most: 0
                    })
                )
            },
        ),
        (
            Code::InvalidArgument,
            "the range is not within the addresses the cluster gives machines, or holds the gateway's address",
            "virtax.machine.NotInAddresses",
            model::NotInAddresses {
                range: "192.168.0.0/24".into(),
                addresses: "10.64.0.0/10".into(),
            }
            .encode_to_vec(),
            "range 192.168.0.0/24, addresses 10.64.0.0/10",
            |e| matches!(e, Error::Invalid(Invalid::NotInAddresses { .. })),
        ),
        (
            Code::InvalidArgument,
            "the address is not one of the network's range",
            "virtax.machine.NotOfTheNetwork",
            model::NotOfTheNetwork {
                address: "10.80.0.9".into(),
                range: "10.70.4.0/24".into(),
            }
            .encode_to_vec(),
            "address 10.80.0.9, range 10.70.4.0/24",
            |e| matches!(e, Error::Invalid(Invalid::NotOfTheNetwork { .. })),
        ),
        (
            Code::FailedPrecondition,
            "the range shares addresses with another network's range, or holds an address a net already has",
            "virtax.machine.RangeTaken",
            model::RangeTaken {
                range: "10.70.4.0/24".into(),
                network: Some("net_1".into()),
                address: None,
            }
            .encode_to_vec(),
            "range 10.70.4.0/24, network net_1)",
            |e| {
                matches!(e, Error::Conflict(Conflict::RangeTaken { network: Some(network), address: None, .. })
                    if network.as_str() == "net_1")
            },
        ),
    ];
    assert!(
        cases[0].3.is_empty(),
        "a span of nothing is all defaults, so its detail is empty on the wire"
    );
    for (code, sentence, name, detail, shown, is) in cases {
        fake.fail("Network.Create", failure(code, sentence, name, detail));
        let error = client.networks().create().await.expect_err("it fails");
        assert!(is(&error), "{name} came as {error:?}");
        assert_eq!(
            error.to_string(),
            format!("{sentence} ({})", shown.trim_end_matches(')'))
        );
    }
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn a_moving_machine_its_host_and_its_network_are_the_same_json_as_the_apis() {
    use virtax_client::shape;
    let (fake, client) = Fake::start().await;
    let mut placed = fake::placed("mch_1", model::Phase::Running);
    placed.moving = Some("worker-2".into());
    placed.held_still_at_most = Some(50);
    placed.needs = Some(model::Needs {
        architecture: model::Architecture::X8664.into(),
        interrupt_controller: None,
    });
    fake.state.put(placed.clone());
    let got = serde_json::to_value(client.machine("mch_1").get().await.unwrap()).unwrap();
    assert_eq!(got, shape::answer(&placed, "virtax.cluster.Placed"));
    assert_eq!(got["heldStillAtMost"], 50);

    let network = model::Network {
        id: "net_2".into(),
        range: Some("10.70.4.0/24".into()),
        ..Default::default()
    };
    lock(&fake.state.networks).insert("net_2".into(), network.clone());
    assert_eq!(
        serde_json::to_value(client.networks().get("net_2").await.unwrap()).unwrap(),
        shape::answer(&network, "virtax.machine.Network")
    );

    let host = cluster::Host {
        id: "hst_1".into(),
        wakes: true,
        ..Default::default()
    };
    fake.answer("Host.Get", &host);
    assert_eq!(
        serde_json::to_value(client.hosts().get("hst_1").await.unwrap()).unwrap(),
        shape::answer(&host, "virtax.cluster.Host")
    );
}

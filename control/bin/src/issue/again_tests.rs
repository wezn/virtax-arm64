//! A certificate whose issuer left the configuration is tried again no
//! sooner than an hour after it failed, and why it failed is kept once; one
//! whose time has passed with no new one is shown expired.

use std::time::Duration;

use virtax_cluster::proto::{IssueCertificate, IssuerChosen, Proof};
use virtax_control_api::certificate::GetRequest;
use virtax_control_api::certificate::certificate_server::Certificate as _;

use super::*;

/// A control node alone in its cluster, whose configuration has no issuer.
async fn control_node(keep: &std::path::Path) -> Arc<virtax_cluster::Cluster> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let address = std::net::Ipv4Addr::new(127, b, c, 1);
    let common: virtax_cluster::Common = toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{address}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads");
    let cluster = Arc::new(
        virtax_cluster::Cluster::start(
            virtax_cluster::Node::Control(common.controls[0].clone()),
            common,
            &keep.join("ctl-0"),
        )
        .await
        .expect("the node starts"),
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        while !cluster.is_leader() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it leads");
    cluster
}

/// The certificate `id` of the issuer `own`, issued, to expire at `until`.
async fn issued_until(api: &Api, id: &str, until: SystemTime) {
    let _: Certificate = api
        .propose(Change::IssueCertificate(IssueCertificate {
            id: id.to_owned(),
            made: None,
            hostnames: vec![String::from("a.example.com")],
            issuer: Some(IssuerChosen {
                name: String::from("own"),
                proof: Proof::Signed as i32,
            }),
            described: None,
        }))
        .await
        .expect("asked for");
    let _: Certificate = api
        .propose(Change::CertificateIssued(CertificateIssued {
            certificate: id.to_owned(),
            chain: String::from("a chain"),
            key: vec![1],
            expires: Some(prost_types::Timestamp {
                seconds: seconds(until),
                nanos: 0,
            }),
        }))
        .await
        .expect("issued");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_whose_issuer_is_gone_is_tried_once_in_a_minute() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path()).await;
    let api = Api::new(Arc::clone(&cluster));
    issued_until(
        &api,
        "crt_own",
        SystemTime::now() + Duration::from_secs(600),
    )
    .await;
    let asking = Arc::new(Mutex::new(Asking::default()));
    let (before, _) = cluster.repository().agreed();
    // A minute of the loop, which comes by every EVERY.
    for _ in 0..(60 / EVERY.as_secs()) {
        pass(&api, &asking).await;
    }
    let (after, _) = cluster.repository().agreed();
    assert_eq!(
        after.0 - before.0,
        1,
        "its failure is recorded once in a minute, not at every pass"
    );
    let kept = api
        .get(tonic::Request::new(GetRequest {
            certificate: String::from("crt_own"),
        }))
        .await
        .expect("it is there")
        .into_inner();
    assert_eq!(
        kept.why.as_deref(),
        Some("the configuration has no issuer own")
    );
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_past_its_date_with_no_new_one_is_shown_expired() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path()).await;
    let api = Api::new(Arc::clone(&cluster));
    issued_until(
        &api,
        "crt_past",
        SystemTime::now() - Duration::from_secs(60),
    )
    .await;
    let kept = api
        .get(tonic::Request::new(GetRequest {
            certificate: String::from("crt_past"),
        }))
        .await
        .expect("it is there")
        .into_inner();
    assert_eq!(kept.state(), certificate::State::Expired);
    cluster.stop().await;
}

/// What a control node asks of an authority goes on only while it leads:
/// the wait for it to lead no more lasts while it leads, and ends at once on
/// a node that does not lead.
#[tokio::test(flavor = "multi_thread")]
async fn an_ask_of_an_authority_goes_on_only_while_its_node_leads() {
    let keep = tempfile::tempdir().expect("a directory");
    let leading = Api::new(control_node(keep.path()).await);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), led_no_more(&leading))
            .await
            .is_err(),
        "a node that leads goes on"
    );
    let common: virtax_cluster::Common = toml::from_str(
        "controls = [{ name = \"ctl-0\", at = \"127.0.0.1\" }]\nkek = \"kek\"\nnode_key = \"node\"",
    )
    .expect("the configuration reads");
    let learner =
        virtax_cluster::Node::Learner(virtax_cluster::Learner::Worker(virtax_cluster::Worker {
            name: virtax_cluster::NodeName::from(String::from("worker-0")),
            at: String::from("127.0.0.2").into(),
        }));
    let following = Api::new(Arc::new(
        virtax_cluster::Cluster::new(learner, common).expect("a node that does not lead"),
    ));
    tokio::time::timeout(Duration::from_secs(5), led_no_more(&following))
        .await
        .expect("a node that does not lead stops at once");
}

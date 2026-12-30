use std::time::Duration;

use prost::Message;
use virtax_control_api::license::{
    LicenseNamed, LicenseSeen, NotTaken, Rejection as WireRejection, license_seen,
};
use virtax_control_api::machine::RulesNotAgreed;
use virtax_license::Rejection;

use crate::control_api::{Installed, installed, refusal};
use crate::failure::Failure;

const EXAMPLE: &str = include_str!("../cluster.example.toml");
const NOT_A_LICENSE: &str = "virtax-lic1_AAAA-not-a-license";

async fn dry_run(license: &str) -> anyhow::Result<()> {
    let directory = tempfile::tempdir().expect("a directory");
    let cluster = directory.path().join("cluster.toml");
    std::fs::write(&cluster, EXAMPLE).expect("written");
    crate::up::run(
        &cluster,
        None,
        true,
        Duration::from_secs(1),
        Some(license),
        &[],
    )
    .await
}

#[tokio::test]
async fn a_text_that_is_not_a_license_ends_even_a_dry_run_with_the_reason_alone() {
    let error = dry_run(NOT_A_LICENSE).await.expect_err("not a license");
    let failure = error
        .downcast_ref::<Failure>()
        .expect("a failure the spec names");
    assert_eq!(
        failure,
        &Failure::NotTaken {
            why: Rejection::NotALicense
        }
    );
    assert_eq!(failure.exit(), 2);
    let said = format!("{error:#} {error:?} {}", failure.problem(false));
    assert!(!said.contains("AAAA"), "{said}");
    assert_eq!(
        failure.problem(false),
        "error: the text is not a license this cluster takes\n  why: not-a-license\n"
    );
}

#[cfg(debug_assertions)]
#[path = "../../control/license/tests/sign/mod.rs"]
mod sign;

#[cfg(debug_assertions)]
fn signed(terms: virtax_license::Terms, cluster: Option<&str>) -> String {
    let mut payload = sign::payload();
    payload.terms = terms.number();
    payload.cluster = cluster.map(str::to_owned);
    sign::text(&payload)
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn an_evaluation_that_names_no_cluster_ends_even_a_dry_run_with_its_reason() {
    let error = dry_run(&signed(virtax_license::Terms::Evaluation, None))
        .await
        .expect_err("an evaluation is of one cluster");
    let failure = error
        .downcast_ref::<Failure>()
        .expect("a failure the spec names");
    assert_eq!(
        failure,
        &Failure::NotTaken {
            why: Rejection::UnboundEvaluation
        }
    );
    assert_eq!(failure.exit(), 2);
    assert_eq!(
        failure.problem(false),
        "error: the text is not a license this cluster takes\n  why: unbound-evaluation\n"
    );
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn a_bound_evaluation_and_the_other_terms_unbound_pass_the_installer_s_own_check() {
    use virtax_license::Terms;
    dry_run(&signed(
        Terms::Evaluation,
        Some("00112233445566778899aabbccddeeff"),
    ))
    .await
    .expect("a bound evaluation is the cluster's to judge");
    for terms in [Terms::Noncommercial, Terms::SmallCompany, Terms::Commercial] {
        dry_run(&signed(terms, None))
            .await
            .expect("a license of these terms is for any cluster");
    }
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn a_license_for_any_cluster_passes_the_installer_s_own_check() {
    dry_run(include_str!(
        "../../control/license/tests/vectors/bound-cluster.txt"
    ))
    .await
    .expect("a license bound to some cluster is the cluster's to refuse");
}

fn status(name: &str, detail: Vec<u8>) -> tonic::Status {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let details = RpcStatus {
        code: 0,
        message: String::new(),
        details: vec![Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: detail,
        }],
    };
    tonic::Status::with_details(tonic::Code::Unavailable, "", details.encode_to_vec().into())
}

#[test]
fn the_cluster_s_refusals_are_read_from_their_details() {
    assert_eq!(
        refusal(&status(
            "virtax.control.license.NotTaken",
            NotTaken {
                why: WireRejection::OtherCluster.into()
            }
            .encode_to_vec()
        )),
        Some(Failure::NotTaken {
            why: Rejection::OtherCluster
        })
    );
    assert_eq!(
        refusal(&status(
            "virtax.control.machine.RulesNotAgreed",
            RulesNotAgreed {
                needs: 6,
                agreed: 5,
                waits_for: vec![String::from("ctl-1")],
            }
            .encode_to_vec()
        )),
        Some(Failure::RulesNotAgreed {
            needs: 6,
            agreed: 5,
            waits_for: vec![String::from("ctl-1")],
        })
    );
    assert_eq!(
        refusal(&status(
            "virtax.control.license.NotTaken",
            NotTaken {
                why: WireRejection::UnboundEvaluation.into()
            }
            .encode_to_vec()
        )),
        Some(Failure::NotTaken {
            why: Rejection::UnboundEvaluation
        })
    );
    assert_eq!(refusal(&tonic::Status::unavailable("no leader")), None);
}

#[test]
fn an_installed_license_is_said_by_whom_it_was_given_to_and_how_it_stands() {
    let seen = LicenseSeen {
        cluster: None,
        state: Some(license_seen::State::ExpiringSoon(license_seen::Held {
            license: Some(LicenseNamed {
                licensee: String::from("Example-Ltd"),
                ..Default::default()
            }),
        })),
    };
    assert_eq!(
        installed(&seen).expect("it stands"),
        Installed {
            licensee: String::from("Example-Ltd"),
            state: "expiring-soon",
        }
    );
}

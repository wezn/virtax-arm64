//! From the eleventh rules a certificate made elsewhere never keeps showing
//! a pair its secrets no longer hold: what a raise could not carry, a set
//! whose own verdict was left because another crossed it, and a set made
//! before the raise and applied after it, are each judged again by the pass,
//! with no further set.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use virtax_cluster::proto::change::Change;
use virtax_cluster::proto::{
    CreateStore, GivenCertificate, Noted, RaiseRules, SetSecret, certificate_judged,
};
use virtax_machine::proto::{SecretRef, SecretStore};

use crate::api::Api;

const PATIENCE: Duration = Duration::from_secs(120);

/// A control node alone in its cluster, with a kek, of a build that applies
/// `applies` (this build's when none).
async fn control_node(
    keep: &std::path::Path,
    applies: Option<virtax_cluster::proto::Applies>,
) -> Arc<virtax_cluster::Cluster> {
    control_node_kek(keep, applies, true).await
}

/// As [`control_node`], its configuration with a kek or with none.
async fn control_node_kek(
    keep: &std::path::Path,
    applies: Option<virtax_cluster::proto::Applies>,
    kek: bool,
) -> Arc<virtax_cluster::Cluster> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let address = std::net::Ipv4Addr::new(127, b, c, 1);
    let common: virtax_cluster::Common = toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{address}\" }}]\n{}node_key = \"node\"",
        if kek { "kek = \"kek\"\n" } else { "" }
    ))
    .expect("the configuration reads");
    let node = virtax_cluster::Node::Control(common.controls[0].clone());
    let keep = keep.join("ctl-0");
    // A node opened again on the keep a node just stopped had waits until that
    // one has let its store go (its last task ended), as long as it takes,
    // within OPENED_AGAIN: the store is Locked until then.
    let opening = std::time::Instant::now();
    let cluster = Arc::new(loop {
        let started = match applies {
            Some(applies) => {
                virtax_cluster::Cluster::start_applying(
                    node.clone(),
                    common.clone(),
                    &keep,
                    applies,
                )
                .await
            }
            None => virtax_cluster::Cluster::start(node.clone(), common.clone(), &keep).await,
        };
        match started {
            Err(error) if locked(&error) && opening.elapsed() < OPENED_AGAIN => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            started => break started.expect("the node starts"),
        }
    });
    tokio::time::timeout(Duration::from_secs(20), async {
        while !cluster.is_leader() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it leads");
    cluster
}

/// How long a node opened again on a keep waits for the node before it to
/// have let the keep's store go.
const OPENED_AGAIN: Duration = Duration::from_secs(60);

/// Whether a start was refused because the keep's store is still held: by a
/// node on it that stopped and has not yet let it go.
fn locked(error: &virtax_cluster::Unstarted) -> bool {
    let virtax_cluster::Unstarted::Raft(
        virtax_cluster::raft::Unstarted::State(io) | virtax_cluster::raft::Unstarted::Log(io),
    ) = error
    else {
        return false;
    };
    io.get_ref()
        .and_then(|inner| inner.downcast_ref::<fjall::Error>())
        .is_some_and(|inner| matches!(inner, fjall::Error::Locked))
}

fn pair(name: &str) -> (String, String) {
    let made = rcgen::generate_simple_self_signed(vec![name.to_owned()]).unwrap();
    (made.cert.pem(), made.signing_key.serialize_pem())
}

fn reference(name: &str) -> SecretRef {
    SecretRef {
        store: "sto_1".to_owned(),
        name: name.to_owned(),
    }
}

/// A store holding a pair for each of `hosts`, and a certificate made from
/// each: `crt_<n>` from `cert-<n>` and `key-<n>`.
async fn certificates(api: &Api, hosts: &[String]) -> Vec<String> {
    let pairs = hosts
        .iter()
        .map(|host| {
            let (chain, key) = pair(host);
            (host.clone(), chain, key)
        })
        .collect::<Vec<_>>();
    certificates_of(api, &pairs).await
}

/// As [`certificates`], of the pairs given: a host, a chain and its key.
async fn certificates_of(api: &Api, pairs: &[(String, String, String)]) -> Vec<String> {
    let hosts: Vec<String> = pairs.iter().map(|(host, _, _)| host.clone()).collect();
    let mut sealed = HashMap::new();
    let mut chains = Vec::new();
    for (n, (_, chain, key)) in pairs.iter().enumerate() {
        let (chain, key) = (chain.clone(), key.clone());
        sealed.insert(format!("cert-{n}"), api.seal(chain.as_bytes()).unwrap());
        sealed.insert(format!("key-{n}"), api.seal(key.as_bytes()).unwrap());
        chains.push(chain);
    }
    let _: SecretStore = api
        .propose(Change::CreateStore(CreateStore {
            id: "sto_1".to_owned(),
            made: None,
            sealed,
            described: None,
        }))
        .await
        .expect("the store is made");
    for (n, host) in hosts.iter().enumerate() {
        let _: virtax_cluster::proto::Certificate = api
            .propose(Change::GivenCertificate(GivenCertificate {
                id: format!("crt_{n}"),
                certificate: Some(reference(&format!("cert-{n}"))),
                key: Some(reference(&format!("key-{n}"))),
                hostnames: vec![host.clone()],
                ..Default::default()
            }))
            .await
            .expect("the certificate is made");
    }
    chains
}

/// The chain the record shows for `id`, if any.
fn shown(api: &Api, id: &str) -> Option<String> {
    api.state()
        .table::<virtax_cluster::state::Certificates>()
        .get(&id.to_owned())
        .and_then(|kept| kept.shown.as_ref())
        .map(|shown| shown.chain.clone())
}

/// Waits until the record shows `wanted` for every certificate it names.
async fn until_shown(api: &Api, wanted: &[(String, String)]) {
    tokio::time::timeout(PATIENCE, async {
        while wanted
            .iter()
            .any(|(id, chain)| shown(api, id).as_deref() != Some(chain.as_str()))
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let left = wanted
            .iter()
            .filter(|(id, chain)| shown(api, id).as_deref() != Some(chain.as_str()))
            .count();
        panic!(
            "{left} of {} certificates do not show what their secrets hold",
            wanted.len()
        )
    });
}

/// A raise to the eleventh rules over more certificates made elsewhere
/// than its verdicts can carry is proposed and agreed, its verdicts under
/// the budget; the pass judges the rest after it, and each shows its pair.
#[tokio::test(flavor = "multi_thread")]
async fn a_raise_over_2500_certificates_is_agreed_and_each_has_its_pair_after_it() {
    const MANY: usize = 2500;
    let keep = tempfile::tempdir().expect("a directory");
    let tenth = virtax_cluster::proto::Applies { from: 5, to: 10 };
    let hosts: Vec<String> = (0..MANY).map(|n| format!("h{n}.example.com")).collect();
    let chains = {
        let cluster = control_node(keep.path(), Some(tenth)).await;
        let api = Api::new(Arc::clone(&cluster));
        let chains = certificates(&api, &hosts).await;
        cluster.stop().await;
        chains
    };
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let state = api.state();
    assert!(!virtax_cluster::rules::eleventh(&state), "at the tenth");
    let judged = api.judged_at_the_raise(&state, 11);
    let raise = RaiseRules {
        controls: Vec::new(),
        to: 11,
        judged,
    };
    assert!(
        raise.judged.len() < MANY,
        "the raise carries only what its budget takes: {}",
        raise.judged.len()
    );
    assert!(
        prost::Message::encoded_len(&raise) < 4 << 20,
        "under the largest change"
    );
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let _: Noted = api
        .propose(Change::RaiseRules(raise))
        .await
        .expect("the raise is agreed");
    let wanted: Vec<(String, String)> = chains
        .into_iter()
        .enumerate()
        .map(|(n, chain)| (format!("crt_{n}"), chain))
        .collect();
    until_shown(&api, &wanted).await;
    stop.cancel();
    cluster.stop().await;
}

fn set(
    api: &Api,
    name: &str,
    value: &str,
    judged: Vec<virtax_cluster::proto::CertificateJudged>,
) -> Change {
    Change::SetSecret(SetSecret {
        secret: Some(reference(name)),
        sealed: api.seal(value.as_bytes()).unwrap(),
        made: None,
        judged,
    })
}

/// (a) Two sets cross: the second's verdict was read of what the first
/// changed, and is left at the change. The pass judges again, and the
/// record ends showing what the secrets hold, with no further set.
#[tokio::test(flavor = "multi_thread")]
async fn a_set_whose_verdict_was_left_ends_showing_what_the_secrets_hold() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let hosts = vec!["a.example.com".to_owned()];
    let first = certificates(&api, &hosts).await;
    until_shown(&api, &[("crt_0".to_owned(), first[0].clone())]).await;
    let (chain, key) = pair("a.example.com");
    // The key first, then the certificate with a verdict read of the key
    // before: the two crossed, and the second's verdict is not of what the
    // secrets hold.
    let _: SecretStore = api
        .propose(set(&api, "key-0", &key, Vec::new()))
        .await
        .expect("the key is set");
    let left = virtax_cluster::proto::CertificateJudged {
        certificate: "crt_0".to_owned(),
        certificate_read: Vec::new(),
        key_read: Vec::new(),
        verdict: Some(certificate_judged::Verdict::Chain(chain.clone())),
    };
    let _: SecretStore = api
        .propose(set(&api, "cert-0", &chain, vec![left]))
        .await
        .expect("the certificate is set");
    until_shown(&api, &[("crt_0".to_owned(), chain)]).await;
    stop.cancel();
    cluster.stop().await;
}

/// (c) A set made while the proposing node's view was at the tenth carries
/// no verdict, and is applied once the raise is agreed: the pass judges the
/// certificate again, and the record shows the new pair.
#[tokio::test(flavor = "multi_thread")]
async fn a_set_made_before_the_raise_and_applied_after_it_ends_showing_its_pair() {
    let keep = tempfile::tempdir().expect("a directory");
    let tenth = virtax_cluster::proto::Applies { from: 5, to: 10 };
    let hosts = vec!["a.example.com".to_owned()];
    let first = {
        let cluster = control_node(keep.path(), Some(tenth)).await;
        let api = Api::new(Arc::clone(&cluster));
        let first = certificates(&api, &hosts).await;
        cluster.stop().await;
        first
    };
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let judged = api.judged_at_the_raise(&api.state(), 11);
    let _: Noted = api
        .propose(Change::RaiseRules(RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged,
        }))
        .await
        .expect("the raise is agreed");
    until_shown(&api, &[("crt_0".to_owned(), first[0].clone())]).await;
    let (chain, key) = pair("a.example.com");
    for (name, value) in [("key-0", &key), ("cert-0", &chain)] {
        let _: SecretStore = api
            .propose(set(&api, name, value, Vec::new()))
            .await
            .expect("set as at the tenth, with no verdict");
    }
    until_shown(&api, &[("crt_0".to_owned(), chain)]).await;
    stop.cancel();
    cluster.stop().await;
}

/// A raise proposed by a leader without the kek carries no verdicts: none
/// is taken as judged, so the first leader with the kek judges every
/// certificate after it, and each shows its pair.
#[tokio::test(flavor = "multi_thread")]
async fn a_raise_by_a_node_without_the_kek_leaves_every_certificate_to_be_judged() {
    let keep = tempfile::tempdir().expect("a directory");
    let tenth = virtax_cluster::proto::Applies { from: 5, to: 10 };
    let hosts: Vec<String> = (0..3).map(|n| format!("h{n}.example.com")).collect();
    let chains = {
        let cluster = control_node(keep.path(), Some(tenth)).await;
        let api = Api::new(Arc::clone(&cluster));
        let chains = certificates(&api, &hosts).await;
        cluster.stop().await;
        chains
    };
    {
        let cluster = control_node_kek(keep.path(), None, false).await;
        let api = Api::new(Arc::clone(&cluster));
        let judged = api.judged_at_the_raise(&api.state(), 11);
        assert!(
            judged.is_empty(),
            "a node without the kek judges nothing: {judged:?}"
        );
        let _: Noted = api
            .propose(Change::RaiseRules(RaiseRules {
                controls: Vec::new(),
                to: 11,
                judged,
            }))
            .await
            .expect("the raise is agreed");
        assert!(virtax_cluster::rules::eleventh(&api.state()));
        cluster.stop().await;
    }
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let wanted: Vec<(String, String)> = chains
        .into_iter()
        .enumerate()
        .map(|(n, chain)| (format!("crt_{n}"), chain))
        .collect();
    until_shown(&api, &wanted).await;
    stop.cancel();
    cluster.stop().await;
}

/// A certificate whose chain alone is past the budget, taken first, does
/// not stop the judging behind it: it shows the why of its own, with what
/// was read of its secrets (so it is not judged again until they change),
/// and the certificates after it show their pairs.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_past_the_budget_is_said_too_long_and_the_rest_are_judged() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let (leaf, key) = pair("h0.example.com");
    let long = leaf.repeat((super::BUDGET / leaf.len()) + 2);
    assert!(
        long.len() > super::BUDGET,
        "the chain alone is past the budget"
    );
    assert_eq!(
        virtax_program::pair::unshowable(&long, &key),
        None,
        "and whole"
    );
    let mut pairs = vec![("h0.example.com".to_owned(), long, key)];
    for n in 1..3 {
        let host = format!("h{n}.example.com");
        let (chain, key) = pair(&host);
        pairs.push((host, chain, key));
    }
    let chains = certificates_of(&api, &pairs).await;
    let wanted: Vec<(String, String)> = chains
        .into_iter()
        .enumerate()
        .skip(1)
        .map(|(n, chain)| (format!("crt_{n}"), chain))
        .collect();
    until_shown(&api, &wanted).await;
    let state = api.state();
    let kept = state
        .table::<virtax_cluster::state::Certificates>()
        .get(&"crt_0".to_owned())
        .cloned()
        .expect("the long one is kept");
    assert_eq!(kept.shown, None);
    assert_eq!(
        kept.certificate
            .and_then(|certificate| certificate.why)
            .as_deref(),
        Some(super::TOO_LONG)
    );
    assert!(
        !kept.judged_certificate.is_empty(),
        "what was read of it is taken"
    );
    assert!(
        api.judged_again(&state, &mut super::Read::default())
            .is_empty(),
        "nothing is left to judge"
    );
    stop.cancel();
    cluster.stop().await;
}

/// The pass hashes a secret again only when its store changed: while the
/// store is the very row its last try read, the digest it had stands (here
/// one put in its place, so that a reuse shows); once a set changes the
/// store, every secret of it is hashed anew, and only the certificate whose
/// secret the set changed is judged again.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_did_not_change_is_not_hashed_again() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path(), None).await;
    let api = Api::new(Arc::clone(&cluster));
    let hosts: Vec<String> = (0..3).map(|n| format!("h{n}.example.com")).collect();
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn(super::judge_again(api.clone(), stop.clone()));
    let chains = certificates(&api, &hosts).await;
    let wanted: Vec<(String, String)> = chains
        .into_iter()
        .enumerate()
        .map(|(n, chain)| (format!("crt_{n}"), chain))
        .collect();
    until_shown(&api, &wanted).await;
    stop.cancel();
    let mut read = super::Read::default();
    let state = api.state();
    assert!(
        api.judged_again(&state, &mut read).is_empty(),
        "every read is current"
    );
    assert_eq!(read.digests.len(), 6, "each secret's digest is kept");
    let unlike = |read: &mut super::Read| {
        for digest in read.digests.values_mut() {
            *digest = vec![0; 32];
        }
    };
    unlike(&mut read);
    assert_eq!(
        api.judged_again(&state, &mut read).len(),
        3,
        "an unchanged store's digests are those kept, not hashed again"
    );
    let (_, key) = pair("h0.example.com");
    let _: virtax_machine::proto::SecretStore = api
        .propose(set(&api, "key-0", &key, Vec::new()))
        .await
        .expect("the key is set");
    unlike(&mut read);
    let judged = api.judged_again(&api.state(), &mut read);
    assert_eq!(
        judged
            .iter()
            .map(|one| one.certificate.as_str())
            .collect::<Vec<_>>(),
        ["crt_0"],
        "a changed store is hashed anew"
    );
    cluster.stop().await;
}

/// A control node that does not lead keeps nothing of what the pass read:
/// here one of two control nodes, alone, which never leads, given a reading
/// as a leader that lost its lead would have it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_does_not_lead_keeps_nothing_the_pass_read() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let keep = tempfile::tempdir().expect("a directory");
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let (one, other) = (
        std::net::Ipv4Addr::new(127, b, c, 1),
        std::net::Ipv4Addr::new(127, b, c, 2),
    );
    let common: virtax_cluster::Common = toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{one}\" }}, {{ name = \"ctl-1\", at = \"{other}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads");
    let node = virtax_cluster::Node::Control(common.controls[0].clone());
    let cluster = Arc::new(
        virtax_cluster::Cluster::start(node, common, &keep.path().join("ctl-0"))
            .await
            .expect("the node starts"),
    );
    assert!(!cluster.is_leader(), "one of two does not lead alone");
    let api = Api::new(Arc::clone(&cluster));
    let mut read = super::Read {
        before: Some(api.state()),
        digests: [(("sto_1".to_owned(), "cert-0".to_owned()), vec![0; 32])].into(),
    };
    super::try_again(&api, &mut read).await;
    assert!(read.before.is_none(), "no state is held");
    assert!(read.digests.is_empty(), "no digest is kept");
    cluster.stop().await;
}

//! What this control node, which holds the kek, finds of certificates made
//! elsewhere before it proposes a change that sets their secrets, or the
//! raise to the eleventh rules: the record takes it only while the secrets
//! still hold what was read (virtax_cluster's `take_judged`).

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use sha2::Digest as _;
use virtax_cluster::proto::certificate::{FromSecrets, Source};
use virtax_cluster::proto::certificate_judged::Verdict;
use virtax_cluster::proto::{CertificateJudged, KeptCertificate};
use virtax_cluster::state::State;
use virtax_machine::proto::SecretRef;

use crate::api::Api;

/// Which certificates are judged: given what the record keeps of one, and
/// the digests its secrets have once the change is applied.
type Asked<'a> = dyn Fn(&FromSecrets, &KeptCertificate, &[u8], &[u8]) -> bool + 'a;

impl Api {
    /// Each certificate made elsewhere that names a secret of `store` that
    /// `sealed` sets, judged with its secrets as they are once the change is
    /// applied; none below the eleventh rules, which keep no pair.
    pub fn judged_at_a_set(
        &self,
        state: &State,
        store: &str,
        sealed: &HashMap<String, Vec<u8>>,
    ) -> Vec<CertificateJudged> {
        if !virtax_cluster::rules::eleventh(state) {
            return Vec::new();
        }
        let set = |secret: Option<&SecretRef>| {
            secret.is_some_and(|secret| secret.store == store && sealed.contains_key(&secret.name))
        };
        let pending = |secret: Option<&SecretRef>| {
            secret
                .filter(|secret| secret.store == store)
                .and_then(|secret| sealed.get(&secret.name))
                .cloned()
        };
        self.judged(state, &pending, &read_now, &|secrets, _, _, _| {
            set(secrets.certificate.as_ref()) || set(secrets.key.as_ref())
        })
    }

    /// The certificates made elsewhere, in the order taken, judged with their
    /// secrets as they are now, up to [`BUDGET`]: what a raise to the
    /// eleventh rules is given. Those past it are judged after the raise by
    /// [`judge_again`]. A node without the kek gives none: what it read
    /// would be taken as judged, and its secrets never judged again; the
    /// first leader with the kek judges them after the raise.
    pub fn judged_at_the_raise(&self, state: &State, to: u32) -> Vec<CertificateJudged> {
        if virtax_cluster::rules::eleventh(state)
            || !virtax_cluster::rules::eleventh_number(to)
            || self.cluster.common().kek.is_none()
        {
            return Vec::new();
        }
        self.judged(state, &|_| None, &read_now, &|_, _, _, _| true)
    }

    /// From the eleventh rules, each certificate made elsewhere whose last
    /// verdict taken was not read of what its secrets now hold, or that has
    /// none, judged again with its secrets as they are, up to [`BUDGET`]:
    /// only those are opened.
    /// A secret whose store is the very row `read` saw is not hashed again.
    pub fn judged_again(&self, state: &Arc<State>, read: &mut Read) -> Vec<CertificateJudged> {
        if !virtax_cluster::rules::eleventh(state) {
            return Vec::new();
        }
        let reading = Reading {
            read,
            state,
            next: RefCell::new(HashMap::new()),
        };
        let judged = self.judged(
            state,
            &|_| None,
            &|secret, sealed| reading.digest(secret, sealed),
            &|_, kept, chain, key| kept.judged_certificate != chain || kept.judged_key != key,
        );
        let next = reading.next.into_inner();
        read.digests = next;
        read.before = Some(Arc::clone(state));
        judged
    }

    /// The certificates `asked` names, in the order taken, judged, as many
    /// as [`BUDGET`] takes.
    fn judged(
        &self,
        state: &State,
        pending: &dyn Fn(Option<&SecretRef>) -> Option<Vec<u8>>,
        digest: &Digest<'_>,
        asked: &Asked<'_>,
    ) -> Vec<CertificateJudged> {
        let certificates = state.table::<virtax_cluster::state::Certificates>();
        let mut used = 0;
        let mut judged = Vec::new();
        for kept in
            state.in_taken_order::<virtax_cluster::state::Certificates>(certificates.in_order())
        {
            let Some(mut one) = self.judge(state, kept, pending, digest, asked) else {
                continue;
            };
            if prost::Message::encoded_len(&one) > BUDGET {
                one.verdict = Some(Verdict::Why(TOO_LONG.to_owned()));
            }
            used += prost::Message::encoded_len(&one);
            if used > BUDGET {
                break;
            }
            judged.push(one);
        }
        judged
    }

    fn judge(
        &self,
        state: &State,
        kept: &KeptCertificate,
        pending: &dyn Fn(Option<&SecretRef>) -> Option<Vec<u8>>,
        digest: &Digest<'_>,
        asked: &Asked<'_>,
    ) -> Option<CertificateJudged> {
        let certificate = kept.certificate.as_ref()?;
        let Some(Source::Secrets(secrets)) = &certificate.source else {
            return None;
        };
        // A secret being set is read as it will be; one the record holds,
        // where it is, and its digest as `digest` gives it.
        let sealed = |secret: Option<&SecretRef>| -> Option<(Cow<'_, [u8]>, Vec<u8>)> {
            if let Some(set) = pending(secret) {
                let read = sha2::Sha256::digest(&set).to_vec();
                return Some((Cow::Owned(set), read));
            }
            let secret = secret?;
            let held = state
                .table::<virtax_cluster::state::Stores>()
                .get(&secret.store)?
                .sealed
                .get(&secret.name)?;
            Some((Cow::Borrowed(held.as_slice()), digest(secret, held)))
        };
        let (chain, chain_read) = sealed(secrets.certificate.as_ref())?;
        let (key, key_read) = sealed(secrets.key.as_ref())?;
        if !asked(secrets, kept, &chain_read, &key_read) {
            return None;
        }
        let opened = |sealed: &[u8]| {
            self.open(sealed)
                .ok()
                .and_then(|plain| String::from_utf8(plain).ok())
        };
        let verdict = match (opened(&chain), opened(&key)) {
            (Some(chain), Some(key)) => verdict(&certificate.hostnames, chain, &key),
            _ => Verdict::Why("its secrets cannot be opened with this cluster's kek".to_owned()),
        };
        Some(CertificateJudged {
            certificate: certificate.id.clone(),
            certificate_read: chain_read,
            key_read,
            verdict: Some(verdict),
        })
    }
}

/// How a secret the record holds is hashed: `SecretRef` names it, and the
/// bytes are its sealed bytes.
type Digest<'a> = dyn Fn(&SecretRef, &[u8]) -> Vec<u8> + 'a;

fn read_now(_: &SecretRef, sealed: &[u8]) -> Vec<u8> {
    sha2::Sha256::digest(sealed).to_vec()
}

/// What the pass read of the stores at its last try: the state it read
/// them in, kept so that no row of it is freed while a later state is
/// compared with it by place, and the digest of each secret it hashed.
#[derive(Default)]
pub struct Read {
    before: Option<Arc<State>>,
    digests: HashMap<(String, String), Vec<u8>>,
}

/// One try's reading: a secret whose store is the very row the last try
/// saw has the digest it had; any other is hashed.
struct Reading<'a> {
    read: &'a Read,
    state: &'a State,
    next: RefCell<HashMap<(String, String), Vec<u8>>>,
}

impl Reading<'_> {
    fn digest(&self, secret: &SecretRef, sealed: &[u8]) -> Vec<u8> {
        let name = (secret.store.clone(), secret.name.clone());
        let stores = |state: &State| {
            state
                .table::<virtax_cluster::state::Stores>()
                .get(&secret.store)
                .map(std::ptr::from_ref)
        };
        let unchanged =
            self.read.before.as_deref().is_some_and(|before| {
                stores(before).is_some() && stores(before) == stores(self.state)
            });
        let digest = match (unchanged, self.read.digests.get(&name)) {
            (true, Some(known)) => known.clone(),
            _ => read_now(secret, sealed),
        };
        self.next.borrow_mut().insert(name, digest.clone());
        digest
    }
}

/// The most bytes of verdicts one change carries: well under the largest
/// change, so that a raise or a change of verdicts is never too large to
/// propose; what is past it is judged at the next try.
const BUDGET: usize = 1 << 20;

/// What a certificate whose chain alone is past [`BUDGET`] shows: it is
/// judged so, with what was read of its secrets, and the judging goes on
/// past it.
const TOO_LONG: &str = "its chain is too long to be judged";

/// From the eleventh rules, on the leader: each time the agreed state moves
/// on (a change applied, a snapshot installed, the first entry of a new
/// leader's term), one try at a change of verdicts for the certificates made
/// elsewhere whose shown pair is not of what their secrets now hold: a set
/// whose own verdict was left because another set crossed it, one set
/// before the raise was agreed, one past the raise's budget. No timer: once
/// every verdict is taken, nothing is proposed. A node without the kek
/// judges nothing.
pub async fn judge_again(api: Api, stop: tokio_util::sync::CancellationToken) {
    let Some(mut moves) = api.cluster.repository().moves() else {
        return;
    };
    let mut leading = Some(api.cluster.leading());
    let mut read = Read::default();
    loop {
        try_again(&api, &mut read).await;
        tokio::select! {
            () = stop.cancelled() => return,
            moved = moves.moved() => if moved.is_none() { return },
            changed = async {
                match leading.as_mut() {
                    Some(leading) => leading.changed().await,
                    None => std::future::pending().await,
                }
            } => if changed.is_err() { leading = None },
        }
    }
}

/// One try of [`judge_again`]: at its start, after each move of the agreed
/// state, and when the leader changes, so that a node that comes to lead
/// with nothing more to apply still judges what is left.
async fn try_again(api: &Api, read: &mut Read) {
    // A node that does not lead, or cannot open what it would judge, keeps
    // nothing of what it read: no state of the record is held while it
    // follows.
    if !api.cluster.is_leader() || api.cluster.common().kek.is_none() {
        *read = Read::default();
        return;
    }
    let judged = api.judged_again(&api.state(), read);
    if judged.is_empty() {
        return;
    }
    let count = judged.len();
    if let Err(status) = api
        .propose::<virtax_cluster::proto::Noted>(
            virtax_cluster::proto::change::Change::JudgeCertificates(
                virtax_cluster::proto::JudgeCertificates { judged },
            ),
        )
        .await
    {
        tracing::debug!(%status, count, "certificates made elsewhere are judged again at the next try");
    }
}

/// A pair's chain when it is whole and covers every one of `hosts`, or why
/// it cannot be shown. A new pair is judged as one given for the first time
/// is (`certificate::read`): one whose chain cannot be read whole, or whose
/// certificate is not valid as it is judged, is never shown in place of the
/// pair before, which stays.
fn verdict(hosts: &[String], chain: String, key: &str) -> Verdict {
    if let Some(why) = virtax_program::pair::unshowable(&chain, key) {
        return Verdict::Why(why);
    }
    if let Err(why) = whole_and_valid_now(&chain) {
        return Verdict::Why(why);
    }
    let names = virtax_program::pair::names(&chain);
    let uncovered = hosts.iter().find(|host| {
        !names
            .iter()
            .any(|name| virtax_cluster::apply::covers(name, host))
    });
    match uncovered {
        Some(host) => Verdict::Why(format!("its certificate does not cover {host}")),
        None => Verdict::Chain(chain),
    }
}

/// Whether every certificate of `chain` reads, and its first is valid now,
/// as a pair given for the first time must be.
fn whole_and_valid_now(chain: &str) -> Result<(), String> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;
    let certificates = CertificateDer::pem_slice_iter(chain.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| String::from("its certificate does not read"))?;
    let mut parsed = certificates
        .iter()
        .map(|certificate| x509_parser::parse_x509_certificate(certificate).map(|(_, it)| it));
    let first = parsed
        .next()
        .ok_or_else(|| String::from("its certificate secret holds no certificate"))?
        .map_err(|_| String::from("its certificate does not read"))?;
    if parsed.any(|other| other.is_err()) {
        return Err(String::from("a certificate of its chain does not read"));
    }
    crate::certificate::valid_now(first.validity())
}

#[cfg(test)]
mod pass_tests;
#[cfg(test)]
mod tests;

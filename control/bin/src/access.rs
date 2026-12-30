use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use tonic::{Code, Request, Response, Status};
use virtax_cluster::proto::{
    ApiKey, ApprovePairing, BeginSignIn, CreateKey, Pair, Person, RevokeKey, Revoked,
    SignInAttempt, SignOut, SignedOut, StartSession, Started, TakePairing, TakeSignIn, UpdateKey,
    WaitingPairing, change::Change,
};
use virtax_control_api::access::access_server::Access as Service;
use virtax_control_api::access::{
    ApproveAnswer, ApproveRequest, BeginAnswer, BeginRequest, CreateKeyAnswer, CreateKeyRequest,
    FinishRequest, GetKeyRequest, ListKeysAnswer, ListKeysRequest, MeAnswer, MeRequest,
    NeedsPerson, NoProvider, NoSuchKey, NoSuchPairing, PairAnswer, PairRequest, PairedRequest,
    PairingAnswer, PairingRequest, ProviderAnswer, ProviderRequest, RevokeKeyAnswer,
    RevokeKeyRequest, Session, SignOutAnswer, SignOutRequest, UpdateKeyRequest, me_answer,
};

use virtax_cluster::state::{PairingByCode, Pairings, People};

use crate::api::{Api, Kind, new_id, now, random_hex};
use crate::failure;
use crate::gate::{self, Caller, With};
use crate::things::matches;

use virtax_control_api::PAIRING_LASTS;

pub fn needs_person() -> Status {
    failure::failure(
        Code::PermissionDenied,
        "only a person who is signed in can do this, not an API key",
        "virtax.control.access.NeedsPerson",
        &NeedsPerson {},
    )
}

fn no_provider() -> Status {
    failure::failure(
        Code::Unavailable,
        "the configuration names no provider to sign in with",
        "virtax.control.access.NoProvider",
        &NoProvider {},
    )
}

fn no_such_pairing() -> Status {
    failure::failure(
        Code::NotFound,
        "no program is waiting with this code; it may have taken too long",
        "virtax.control.access.NoSuchPairing",
        &NoSuchPairing {},
    )
}

/// How long a pairing this node has not seen is waited for before the
/// program is told there is none: a follower applies what the leader agreed
/// well within it. Nothing is proposed for a pairing this node has not seen,
/// so a caller with no proof cannot write to the agreed changes with made-up
/// pairings.
const UNSEEN_PATIENCE: Duration = Duration::from_secs(2);

/// How many waits for a pairing this node has not seen may be in flight at
/// once. Paired needs no proof, so this is all that bounds what made-up
/// pairings cost; a follower that is behind needs very few at a time. Beyond
/// it, a pairing this node has not seen is answered at once, as one the
/// cluster does not have.
const UNSEEN_AT_ONCE: usize = 64;

/// How long, in bytes, what a pairing says it is for may be: vx says "vx on"
/// and its computer's name, which a host name keeps under 260.
const WHAT_LONGEST: usize = 512;

/// How many sign-ins begun and pairings asked for may wait at once, each of
/// them: each waits at most ten minutes, so this lets a hundred a minute
/// begin; past it, a new one is refused until some are done or have lasted
/// their time. The cluster holds the same bound at the change from the
/// eleventh rules, so it is the cluster's one number.
const WAITING_AT_MOST: usize = virtax_cluster::apply::WAITING_AT_MOST;

/// Why a new sign-in or pairing is refused as the request comes in: as
/// many of its kind as may are waiting already, not yet lasted their time
/// at `now`.
fn too_many_waiting<T: virtax_cluster::state::Held>(
    state: &virtax_cluster::state::State,
    until: impl Fn(&T::Row) -> Option<&prost_types::Timestamp>,
    now: SystemTime,
) -> Result<(), Status> {
    let waiting = state
        .table::<T>()
        .in_order()
        .filter(|row| {
            until(row)
                .and_then(|until| SystemTime::try_from(*until).ok())
                .is_some_and(|until| until > now)
        })
        .take(WAITING_AT_MOST)
        .count();
    match waiting < WAITING_AT_MOST {
        true => Ok(()),
        false => Err(too_many_waiting_now()),
    }
}

/// How many calls that need no proof and propose a change (a sign-in's
/// begin, a pairing) are worked on at once on this node, as `Paired`'s
/// waits are bounded: the rest wait their turn, and nothing of theirs is
/// read or proposed until they have it.
const UNPROVEN_AT_ONCE: usize = 64;

/// The turns of [`UNPROVEN_AT_ONCE`], one held for the whole of each such
/// call and let go however it ends, a dropped one included.
static UNPROVEN: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(UNPROVEN_AT_ONCE);

/// A turn of [`UNPROVEN`]; the semaphore is never closed.
async fn unproven_turn() -> tokio::sync::SemaphorePermit<'static> {
    UNPROVEN
        .acquire()
        .await
        .expect("the turns of calls with no proof are never closed")
}

/// The sign-ins' begins that ask the provider at once on this node, as
/// [`UNPROVEN_AT_ONCE`]: one more is refused as too many waiting, and
/// none waits for a turn, so a provider that is slow holds no more.
static DISCOVERING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(UNPROVEN_AT_ONCE);

/// The refusal of a sign-in or a pairing beyond [`WAITING_AT_MOST`].
fn too_many_waiting_now() -> Status {
    failure::failure(
        Code::ResourceExhausted,
        "too many sign-ins or pairings are waiting; ask again later",
        "virtax.control.access.TooManyWaiting",
        &virtax_control_api::access::TooManyWaiting {},
    )
}

/// The sign-ins this node began, by caller.
static SIGN_INS: crate::by_address::Begun = crate::by_address::Begun::new();

/// The pairings this node made, by caller.
static PAIRINGS: crate::by_address::Begun = crate::by_address::Begun::new();

impl Api {
    /// A turn for the caller of `request` to begin one more of `T`, refused
    /// when [`crate::by_address::AT_ONCE`] of its address are in progress
    /// that this node began. None when the caller's address is not known.
    fn hold<T>(
        &self,
        request: &Request<impl Sized>,
        begun: &'static crate::by_address::Begun,
        until: impl Fn(&T::Row) -> Option<&prost_types::Timestamp>,
    ) -> Result<Option<crate::by_address::Hold>, Status>
    where
        T: virtax_cluster::state::Held,
        T: virtax_cluster::state::Field<Key = String>,
    {
        let state = self.state();
        let common = self.cluster.common();
        let vouch = virtax_cluster::proof::Vouch::new(&common.node_key);
        let nodes = crate::by_address::Nodes {
            controls: &common.controls,
            state: &state,
        };
        let carried = virtax_cluster::rules::fourteenth(&state);
        let Some(caller) = crate::by_address::caller(request, &vouch, carried, &nodes) else {
            return Ok(None);
        };
        let now = SystemTime::now();
        let held = |id: &str| {
            state
                .table::<T>()
                .get(&id.to_owned())
                .and_then(&until)
                .and_then(|until| SystemTime::try_from(*until).ok())
                .is_some_and(|until| until > now)
        };
        begun.hold(caller, held, too_many_waiting_now).map(Some)
    }
}

/// The waits for unseen pairings in flight on this node.
static UNSEEN_WAITING: AtomicUsize = AtomicUsize::new(0);

/// The pairings waited on by Paired on this node, one call each, and no
/// more of them than may wait at once: Paired needs no proof, so this is
/// what bounds what its callers hold open.
static PAIRED: PairedWaits = PairedWaits::new(WAITING_AT_MOST);

/// The pairings being waited on, by id, at most `most` of them.
struct PairedWaits {
    most: usize,
    waited: std::sync::Mutex<Option<std::collections::HashSet<String>>>,
}

impl PairedWaits {
    const fn new(most: usize) -> Self {
        Self {
            most,
            waited: std::sync::Mutex::new(None),
        }
    }

    /// The one wait on pairing `id`, or TooManyWaiting when it is waited on
    /// already, or as many pairings are as may be.
    fn hold(&self, id: &str) -> Result<PairedWait<'_>, Status> {
        let mut waited = self
            .waited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let waited = waited.get_or_insert_with(Default::default);
        if waited.len() >= self.most || waited.contains(id) {
            return Err(too_many_waiting_now());
        }
        waited.insert(id.to_owned());
        Ok(PairedWait {
            waits: self,
            id: id.to_owned(),
        })
    }
}

/// A wait on one pairing, let go however the call ends, a dropped one
/// included.
struct PairedWait<'a> {
    waits: &'a PairedWaits,
    id: String,
}

impl Drop for PairedWait<'_> {
    fn drop(&mut self) {
        let mut waited = self
            .waits
            .waited
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(waited) = waited.as_mut() {
            waited.remove(&self.id);
        }
    }
}

/// The waits for unseen sign-ins in flight on this node, bounded by
/// [`UNSEEN_AT_ONCE`] apart from the pairings' so that neither crowds out
/// the other.
static UNSEEN_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

/// One wait for an unseen pairing, counted in `waiting` for as long as it is
/// held: let go however the call ends, a dropped one included.
struct Unseen<'a>(&'a AtomicUsize);

impl<'a> Unseen<'a> {
    fn take(waiting: &'a AtomicUsize) -> Option<Self> {
        waiting
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held < UNSEEN_AT_ONCE).then_some(held + 1)
            })
            .ok()
            .map(|_| Self(waiting))
    }
}

impl Drop for Unseen<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The pairing, taken once it is approved. `approved` waits until this
/// node's copy of the state has it approved (true) or does not have it
/// (false), and is nothing once the pairing has lasted its time. A pairing
/// this node does not have may be one its copy is behind on: `appears` waits
/// a short while for it to come, and only then is there none.
async fn taken_once_approved<Approved, Appears, Taken>(
    waiting: &AtomicUsize,
    mut approved: impl FnMut() -> Approved,
    mut appears: impl FnMut() -> Appears,
    take: impl FnOnce() -> Taken,
) -> Result<WaitingPairing, Status>
where
    Approved: std::future::Future<Output = Option<bool>>,
    Appears: std::future::Future<Output = bool>,
    Taken: std::future::Future<Output = Result<WaitingPairing, Status>>,
{
    loop {
        match approved().await {
            None => return Err(no_such_pairing()),
            Some(true) => {
                return take().await.map_err(|status| match status.code() {
                    Code::NotFound => no_such_pairing(),
                    _ => status,
                });
            }
            Some(false) => {
                let Some(_held) = Unseen::take(waiting) else {
                    return Err(no_such_pairing());
                };
                if !appears().await {
                    return Err(no_such_pairing());
                }
            }
        }
    }
}

fn no_such_key(key: &str) -> Status {
    failure::failure(
        Code::NotFound,
        "no such API key",
        "virtax.control.access.NoSuchKey",
        &NoSuchKey {
            key: key.to_owned(),
        },
    )
}

fn secret(kind: &str) -> Result<String, Status> {
    Ok(format!("{kind}_{}", random_hex(32)?))
}

fn person_caller(caller: &Caller) -> Result<&str, Status> {
    match caller.with {
        With::Session(_) => Ok(&caller.person),
        With::Key(_) => Err(needs_person()),
    }
}

fn person_of(api: &Api, id: &str) -> Person {
    let state = api.state();
    let kept = state.table::<People>().get(&id.to_owned()).cloned();
    kept.unwrap_or_else(|| Person {
        id: id.to_owned(),
        email: String::new(),
        name: None,
    })
}

impl Api {
    pub async fn sign_in(&self, person: Person) -> Result<Session, Status> {
        let token = secret("vxs")?;
        let lasts = Duration::from_secs(self.cluster.common().sessions_last.0);
        let until = prost_types::Timestamp::from(SystemTime::now() + lasts);
        let started: Started = self
            .propose(Change::StartSession(StartSession {
                person: Some(person),
                hash: gate::hash(&token),
                until: Some(until),
            }))
            .await?;
        Ok(Session {
            token,
            person: started.person,
            until: started.until,
        })
    }

    fn key(&self, person: &str, id: &str) -> Result<ApiKey, Status> {
        self.state()
            .table::<virtax_cluster::state::Keys>()
            .get(&id.to_owned())
            .and_then(|kept| kept.key.clone())
            .filter(|key| key.of == person)
            .ok_or_else(|| no_such_key(id))
    }
}

impl Api {
    /// Whether this node has the sign-in `attempt` under way: at once if
    /// its copy has it, else once it comes within [`UNSEEN_PATIENCE`], as
    /// one begun on another node a moment ago does, among at most
    /// [`UNSEEN_AT_ONCE`] such waits of its own ([`UNSEEN_ATTEMPTS`]), apart
    /// from the pairings'. Nothing is proposed for an attempt
    /// it does not have.
    async fn attempt_seen(&self, attempt: &str) -> bool {
        let id = attempt.to_owned();
        if self
            .state()
            .table::<virtax_cluster::state::Attempts>()
            .get(&id)
            .is_some()
        {
            return true;
        }
        let Some(_held) = Unseen::take(&UNSEEN_ATTEMPTS) else {
            return false;
        };
        let repository = Arc::clone(self.cluster.repository());
        tokio::time::timeout(
            UNSEEN_PATIENCE,
            repository.until(move |state| {
                state
                    .table::<virtax_cluster::state::Attempts>()
                    .get(&id)
                    .is_some()
                    .then_some(())
            }),
        )
        .await
        .is_ok_and(|seen| seen.is_some())
    }
}

#[tonic::async_trait]
impl Service for Api {
    async fn provider(
        &self,
        _request: Request<ProviderRequest>,
    ) -> Result<Response<ProviderAnswer>, Status> {
        self.cluster
            .common()
            .sign_in
            .as_ref()
            .map(|provider| {
                Response::new(ProviderAnswer {
                    issuer: provider.issuer.clone(),
                })
            })
            .ok_or_else(no_provider)
    }

    async fn begin(&self, request: Request<BeginRequest>) -> Result<Response<BeginAnswer>, Status> {
        let provider = self
            .cluster
            .common()
            .sign_in
            .clone()
            .ok_or_else(no_provider)?;
        let waiting = |state: &virtax_cluster::state::State| {
            too_many_waiting::<virtax_cluster::state::Attempts>(
                state,
                |attempt| attempt.until.as_ref(),
                SystemTime::now(),
            )
        };
        waiting(&self.state())?;
        let mut held =
            self.hold::<virtax_cluster::state::Attempts>(&request, &SIGN_INS, |attempt| {
                attempt.until.as_ref()
            })?;
        let asking = DISCOVERING
            .try_acquire()
            .map_err(|_| too_many_waiting_now())?;
        let (attempt, at, nonce) = self.signing.begin(&provider).await?;
        drop(asking);
        let _turn = unproven_turn().await;
        waiting(&self.state())?;
        if let Some(held) = held.as_mut() {
            held.proposing(&attempt);
        }
        let begun: Result<SignInAttempt, crate::api::Unproposed> = self
            .propose_known(Change::BeginSignIn(BeginSignIn {
                attempt: Some(SignInAttempt {
                    id: attempt.clone(),
                    nonce,
                    until: Some(prost_types::Timestamp::from(
                        SystemTime::now() + crate::signing::ATTEMPT_LASTS,
                    )),
                }),
                made: Some(now()),
            }))
            .await;
        match begun {
            Ok(_) => {}
            Err(crate::api::Unproposed::Not(status)) => {
                if let Some(held) = held.as_mut() {
                    held.not_proposed();
                }
                return Err(status);
            }
            Err(crate::api::Unproposed::Unknown(status)) => return Err(status),
        }
        if let Some(held) = held {
            held.begun(attempt.clone());
        }
        Ok(Response::new(BeginAnswer { attempt, at }))
    }

    async fn finish(&self, request: Request<FinishRequest>) -> Result<Response<Session>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let provider = self
            .cluster
            .common()
            .sign_in
            .clone()
            .ok_or_else(no_provider)?;
        let request = request.into_inner();
        if !self.attempt_seen(&request.attempt).await {
            return Err(crate::signing::no_such_attempt());
        }
        let taken: SignInAttempt = {
            let _turn = unproven_turn().await;
            self.propose(Change::TakeSignIn(TakeSignIn {
                attempt: request.attempt.clone(),
                made: Some(now()),
            }))
            .await
        }
        .map_err(|status| match status.code() {
            Code::NotFound => crate::signing::no_such_attempt(),
            _ => status,
        })?;
        let person = self
            .signing
            .finish(&provider, &request.attempt, &taken.nonce, &request.answer)
            .await?;
        self.sign_in(person).await.map(Response::new)
    }

    async fn pair(&self, request: Request<PairRequest>) -> Result<Response<PairAnswer>, Status> {
        let provider = self.cluster.common().sign_in.clone();
        let console = provider.ok_or_else(no_provider)?.console;
        let mut held =
            self.hold::<Pairings>(&request, &PAIRINGS, |pairing| pairing.until.as_ref())?;
        let what = request.into_inner().what;
        if what.as_ref().is_some_and(|what| what.len() > WHAT_LONGEST) {
            return Err(failure::refused(&virtax_machine::proto::OverLimit {
                what: virtax_machine::proto::over_limit::What::What as i32,
            }));
        }
        let _turn = unproven_turn().await;
        too_many_waiting::<Pairings>(
            &self.state(),
            |pairing| pairing.until.as_ref(),
            SystemTime::now(),
        )?;
        let since = SystemTime::now();
        let mut tries = 0;
        loop {
            tries += 1;
            let pairing = new_id(Kind::Pairing)?;
            let code = random_hex(4)?.to_uppercase();
            if let Some(held) = held.as_mut() {
                held.proposing(&pairing);
            }
            let paired: Result<WaitingPairing, crate::api::Unproposed> = self
                .propose_known(Change::Pair(Pair {
                    pairing: Some(WaitingPairing {
                        id: pairing.clone(),
                        code: code.clone(),
                        what: what.clone(),
                        since: Some(prost_types::Timestamp::from(since)),
                        until: Some(prost_types::Timestamp::from(since + PAIRING_LASTS)),
                        approved: None,
                    }),
                    made: Some(now()),
                }))
                .await;
            match paired {
                Ok(_) => {
                    if let Some(held) = held {
                        held.begun(pairing.clone());
                    }
                    let at = format!("{}/approve?code={code}", console.trim_end_matches('/'));
                    return Ok(Response::new(PairAnswer { pairing, code, at }));
                }
                Err(crate::api::Unproposed::Not(status)) => {
                    if let Some(held) = held.as_mut() {
                        held.not_proposed();
                    }
                    if status.code() == Code::InvalidArgument && tries < 3 {
                        continue;
                    }
                    return Err(status);
                }
                Err(crate::api::Unproposed::Unknown(status)) => return Err(status),
            }
        }
    }

    async fn pairing(
        &self,
        request: Request<PairingRequest>,
    ) -> Result<Response<PairingAnswer>, Status> {
        person_caller(&gate::of(&request)?)?;
        crate::given::Given::given(request.get_ref())?;
        let code = request.into_inner().code;
        let now = prost_types::Timestamp::from(SystemTime::now());
        let pairing = self
            .state()
            .table::<Pairings>()
            .on::<PairingByCode>(&code)
            .find(|pairing| {
                pairing.code == code
                    && pairing.approved.is_none()
                    && pairing.until.as_ref().is_some_and(|until| {
                        (until.seconds, until.nanos) > (now.seconds, now.nanos)
                    })
            })
            .cloned()
            .ok_or_else(no_such_pairing)?;
        Ok(Response::new(PairingAnswer {
            what: pairing.what,
            since: pairing.since,
        }))
    }

    async fn approve(
        &self,
        request: Request<ApproveRequest>,
    ) -> Result<Response<ApproveAnswer>, Status> {
        let caller = gate::of(&request)?;
        let person = person_caller(&caller)?.to_owned();
        crate::given::Given::given(request.get_ref())?;
        let code = request.into_inner().code;
        let token = secret("vxs")?;
        let lasts = Duration::from_secs(self.cluster.common().sessions_last.0);
        let _: Started = self
            .propose(Change::ApprovePairing(ApprovePairing {
                code,
                session: Some(StartSession {
                    person: Some(person_of(self, &person)),
                    hash: gate::hash(&token),
                    until: Some(prost_types::Timestamp::from(SystemTime::now() + lasts)),
                }),
                token: self.seal(token.as_bytes())?,
                made: Some(now()),
            }))
            .await
            .map_err(|status| match status.code() {
                Code::NotFound => no_such_pairing(),
                _ => status,
            })?;
        Ok(Response::new(ApproveAnswer { approved: person }))
    }

    async fn paired(&self, request: Request<PairedRequest>) -> Result<Response<Session>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let id = request.into_inner().pairing;
        let _waiting = PAIRED.hold(&id)?;
        let repository = Arc::clone(self.cluster.repository());
        let deadline = tokio::time::Instant::now() + PAIRING_LASTS;
        let taken = taken_once_approved(
            &UNSEEN_WAITING,
            || {
                let repository = Arc::clone(&repository);
                let id = id.clone();
                async move {
                    tokio::time::timeout_at(
                        deadline,
                        repository.until(move |state| match state.table::<Pairings>().get(&id) {
                            None => Some(false),
                            Some(pairing) if pairing.approved.is_some() => Some(true),
                            Some(_) => None,
                        }),
                    )
                    .await
                    .ok()
                    .flatten()
                }
            },
            || {
                let repository = Arc::clone(&repository);
                let id = id.clone();
                async move {
                    let patience = deadline.min(tokio::time::Instant::now() + UNSEEN_PATIENCE);
                    tokio::time::timeout_at(
                        patience,
                        repository.until(move |state| {
                            state.table::<Pairings>().get(&id).is_some().then_some(())
                        }),
                    )
                    .await
                    .is_ok_and(|seen| seen.is_some())
                }
            },
            || {
                self.propose(Change::TakePairing(TakePairing {
                    pairing: id.clone(),
                    made: Some(now()),
                }))
            },
        )
        .await?;
        let approved = taken.approved.ok_or_else(no_such_pairing)?;
        let token = String::from_utf8(self.open(&approved.token)?)
            .map_err(|_| Status::internal("the pairing's session cannot be read"))?;
        Ok(Response::new(Session {
            token,
            person: approved.person,
            until: approved.until,
        }))
    }

    async fn me(&self, request: Request<MeRequest>) -> Result<Response<MeAnswer>, Status> {
        let caller = gate::of(&request)?;
        Ok(Response::new(MeAnswer {
            person: Some(person_of(self, &caller.person)),
            with: Some(match caller.with {
                With::Session(_) => me_answer::With::Session(true),
                With::Key(key) => me_answer::With::Key(key),
            }),
        }))
    }

    async fn sign_out(
        &self,
        request: Request<SignOutRequest>,
    ) -> Result<Response<SignOutAnswer>, Status> {
        let caller = gate::of(&request)?;
        let With::Session(hash) = caller.with else {
            return Err(needs_person());
        };
        let signed_out: SignedOut = self
            .propose(Change::SignOut(SignOut {
                person: caller.person,
                hash,
            }))
            .await?;
        Ok(Response::new(SignOutAnswer {
            signed_out: signed_out.signed_out,
        }))
    }

    async fn create_key(
        &self,
        request: Request<CreateKeyRequest>,
    ) -> Result<Response<CreateKeyAnswer>, Status> {
        let caller = gate::of(&request)?;
        let person = person_caller(&caller)?.to_owned();
        let request = request.into_inner();
        let secret = secret("vxk")?;
        let key: ApiKey = self
            .propose(Change::CreateKey(CreateKey {
                id: new_id(Kind::Key)?,
                of: person,
                made: Some(now()),
                expires: request.expires,
                described: request.described,
                hash: gate::hash(&secret),
            }))
            .await?;
        Ok(Response::new(CreateKeyAnswer {
            key: Some(key),
            secret,
        }))
    }

    async fn get_key(&self, request: Request<GetKeyRequest>) -> Result<Response<ApiKey>, Status> {
        let caller = gate::of(&request)?;
        crate::given::Given::given(request.get_ref())?;
        self.key(&caller.person, &request.into_inner().key)
            .map(Response::new)
    }

    async fn list_keys(
        &self,
        request: Request<ListKeysRequest>,
    ) -> Result<Response<ListKeysAnswer>, Status> {
        let caller = gate::of(&request)?;
        let matching = request.into_inner().matching;
        let state = self.state();
        let keys = state
            .in_taken_order::<virtax_cluster::state::Keys>(
                state
                    .table::<virtax_cluster::state::Keys>()
                    .of_person(&caller.person),
            )
            .into_iter()
            .filter_map(|kept| kept.key.clone())
            .filter(|key| matches(key, matching.as_ref()))
            .collect();
        Ok(Response::new(ListKeysAnswer { keys }))
    }

    async fn update_key(
        &self,
        request: Request<UpdateKeyRequest>,
    ) -> Result<Response<ApiKey>, Status> {
        let caller = gate::of(&request)?;
        let person = person_caller(&caller)?.to_owned();
        crate::given::Given::given(request.get_ref())?;
        let request = request.into_inner();
        self.propose(Change::UpdateKey(UpdateKey {
            key: request.key,
            of: person,
            described: request.described,
        }))
        .await
        .map(Response::new)
    }

    async fn revoke_key(
        &self,
        request: Request<RevokeKeyRequest>,
    ) -> Result<Response<RevokeKeyAnswer>, Status> {
        let caller = gate::of(&request)?;
        let person = person_caller(&caller)?.to_owned();
        crate::given::Given::given(request.get_ref())?;
        let revoked: Revoked = self
            .propose(Change::RevokeKey(RevokeKey {
                key: request.into_inner().key,
                of: person,
            }))
            .await?;
        Ok(Response::new(RevokeKeyAnswer {
            revoked: revoked.revoked,
        }))
    }
}

#[cfg(test)]
mod paired_tests;

#[cfg(test)]
mod what_bounded_tests;

#[cfg(test)]
mod unproven_tests;

use std::sync::Arc;
use std::time::SystemTime;

use prost::Message;
use tonic::Status;
use virtax_cluster::Cluster;
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto::{Change, change};

use crate::failure;

#[derive(Clone)]
pub struct Api {
    pub cluster: Arc<Cluster>,
    pub signing: crate::signing::Signing,
    pub events: Arc<crate::events::Log>,
    pub workers: crate::channels::Channels,
    pub stop: tokio_util::sync::CancellationToken,
    pub raise: Arc<crate::build::Watch>,
    pub reports: Arc<crate::reports::Reports>,
}

impl Api {
    pub fn new(cluster: Arc<Cluster>) -> Self {
        Self {
            cluster,
            signing: crate::signing::Signing::default(),
            events: Arc::default(),
            workers: crate::channels::Channels::default(),
            stop: tokio_util::sync::CancellationToken::new(),
            raise: Arc::default(),
            reports: Arc::default(),
        }
    }

    /// A stream that fails (unavailable) the moment this node is told to
    /// stop, so that no caller holds the node's stop for its grace period and
    /// none takes what was cut for the whole: a follower asks again, of
    /// another node, with `after` for events.
    pub fn ending<S, T>(&self, stream: S) -> Ending<S>
    where
        S: tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static,
    {
        Ending {
            stream: Box::pin(stream),
            stop: Some(Box::pin(self.stop.clone().cancelled_owned())),
            over: false,
        }
    }

    pub fn state(&self) -> Arc<virtax_cluster::state::State> {
        self.cluster.repository().merged()
    }

    /// Waits until this node's copy holds every change agreed before this was
    /// asked, as far as the leader says the cluster has agreed. Only a leader
    /// whose build does not answer that (Unimplemented) is not waited for:
    /// until the roll is through, what is read is this node's copy as it is.
    /// Anything else that leaves it unknown is NoLeader, and nothing is read.
    pub async fn caught_up(&self) -> Result<(), Status> {
        let at = match self.cluster.agreed_up_to().await {
            Ok(at) => at,
            Err(status) if status.code() == tonic::Code::Unimplemented => return Ok(()),
            Err(_) => return Err(failure::no_leader()),
        };
        self.cluster
            .repository()
            .reached(at)
            .await
            .map_err(|held| Status::unavailable(held.to_string()))
    }

    pub async fn propose<A: Message + Default>(&self, change: change::Change) -> Result<A, Status> {
        self.propose_at(change).await.map(|(_, answer)| answer)
    }

    /// As [`Api::propose`], with where the change was agreed.
    pub async fn propose_at<A: Message + Default>(
        &self,
        change: change::Change,
    ) -> Result<(virtax_cluster::Position, A), Status> {
        self.proposed_at(change).await.map_err(Unproposed::status)
    }

    /// As [`Api::propose`], saying of a change not answered done whether
    /// the cluster may still take it.
    pub async fn propose_known<A: Message + Default>(
        &self,
        change: change::Change,
    ) -> Result<A, Unproposed> {
        self.proposed_at(change).await.map(|(_, answer)| answer)
    }

    async fn proposed_at<A: Message + Default>(
        &self,
        change: change::Change,
    ) -> Result<(virtax_cluster::Position, A), Unproposed> {
        let (at, outcome) = self
            .cluster
            .proposer()
            .propose(Change {
                change: Some(change),
            })
            .await
            .map_err(|error| {
                let status = failure::not_proposed(&error);
                match error {
                    virtax_cluster::NotProposed::Unknown(_) => Unproposed::Unknown(status),
                    virtax_cluster::NotProposed::NoLeader
                    | virtax_cluster::NotProposed::TooLarge { .. }
                    | virtax_cluster::NotProposed::KeyTooLong { .. } => Unproposed::Not(status),
                }
            })?;
        // Agreed from here on: whatever follows, the change is made.
        self.cluster
            .repository()
            .reached(at)
            .await
            .map_err(|held| Unproposed::Unknown(Status::unavailable(held.to_string())))?;
        match outcome {
            Some(Outcome::Done(answer)) => answer
                .decode::<A>()
                .map(|answer| (at, answer))
                .map_err(|error| Unproposed::Unknown(Status::internal(error.to_string()))),
            Some(Outcome::Refused(refusal)) => Err(Unproposed::Not(failure::of_refusal(refusal))),
            None => Err(Unproposed::Unknown(Status::internal(
                "the change was agreed without an answer",
            ))),
        }
    }
}

/// Why a change was not answered done, and whether the cluster holds it or
/// may yet.
#[derive(Debug)]
pub enum Unproposed {
    /// It was never put to the control nodes, or they agreed it and refused
    /// it: the cluster holds nothing of it.
    Not(Status),
    /// It may be made, or was made but not answered: as far as this node
    /// knows, the cluster may hold it.
    Unknown(Status),
}

impl Unproposed {
    pub fn status(self) -> Status {
        match self {
            Self::Not(status) | Self::Unknown(status) => status,
        }
    }
}

/// What a handler answers from: this node's copy of the cluster's state,
/// which on a follower may be behind the leader's, and the cluster's
/// agreement, which decides.
pub trait Agrees: Sync {
    fn state(&self) -> Arc<virtax_cluster::state::State>;

    /// Waits until [`Agrees::state`] holds every change agreed before this
    /// was asked.
    fn caught_up(&self) -> impl Future<Output = Result<(), Status>> + Send;

    /// Proposes `change`; once answered, [`Agrees::state`] has reached it.
    fn propose<A: Message + Default + Send>(
        &self,
        change: change::Change,
    ) -> impl Future<Output = Result<A, Status>> + Send;
}

impl Agrees for Api {
    fn state(&self) -> Arc<virtax_cluster::state::State> {
        Api::state(self)
    }

    fn caught_up(&self) -> impl Future<Output = Result<(), Status>> + Send {
        Api::caught_up(self)
    }

    fn propose<A: Message + Default + Send>(
        &self,
        change: change::Change,
    ) -> impl Future<Output = Result<A, Status>> + Send {
        Api::propose(self, change)
    }
}

pub fn now() -> prost_types::Timestamp {
    prost_types::Timestamp::from(SystemTime::now())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Network,
    Disk,
    Machine,
    Point,
    Port,
    Host,
    Gateway,
    SshKey,
    Certificate,
    Zone,
    Store,
    Key,
    Layer,
    Attempt,
    Nonce,
    Pairing,
    Credential,
}

impl Kind {
    const fn starts(self) -> &'static str {
        match self {
            Self::Network => "net",
            Self::Disk => "dsk",
            Self::Machine => "mch",
            Self::Point => "pnt",
            Self::Port => "prt",
            Self::Host => "hst",
            Self::Gateway => "gtw",
            Self::SshKey => "shk",
            Self::Certificate => "crt",
            Self::Zone => "zon",
            Self::Store => "sto",
            Self::Key => "key",
            Self::Credential => "rgc",
            Self::Layer => "lyr",
            Self::Attempt => "att",
            Self::Nonce => "non",
            Self::Pairing => "par",
        }
    }
}

/// `bytes` random bytes from the system, written in hex. A node never makes
/// an id, a token or a secret from anything else: when the system cannot
/// give them in full, the call that needed them fails.
pub fn random_hex(bytes: usize) -> Result<String, Status> {
    random_hex_with(bytes, getrandom::fill)
}

fn random_hex_with(
    bytes: usize,
    fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Result<String, Status> {
    let mut random = vec![0u8; bytes];
    fill(&mut random).map_err(|error| {
        Status::unavailable(format!(
            "this node cannot get random bytes from the system: {error}"
        ))
    })?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub fn new_id(kind: Kind) -> Result<String, Status> {
    Ok(format!("{}_{}", kind.starts(), random_hex(10)?))
}

impl Api {
    pub fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, Status> {
        let key = self.cluster.common().kek.as_ref().ok_or_else(|| {
            Status::failed_precondition("the configuration has no kek to keep secrets with")
        })?;
        virtax_cluster::kek::open(key, sealed).map_err(|error| Status::internal(error.to_string()))
    }

    pub fn seal(&self, plain: &[u8]) -> Result<Vec<u8>, Status> {
        let key = self.cluster.common().kek.as_ref().ok_or_else(|| {
            Status::failed_precondition("the configuration has no kek to keep secrets with")
        })?;
        virtax_cluster::kek::seal(key, plain).map_err(|error| Status::internal(error.to_string()))
    }
}

#[cfg(test)]
mod ending_tests;
#[cfg(test)]
pub mod lagging;
#[cfg(test)]
mod lagging_tests;

/// A stream that fails once its node is told to stop; see [`Api::ending`].
pub struct Ending<S> {
    stream: std::pin::Pin<Box<S>>,
    /// The node's stop, until it has come; then what the stream has ready is
    /// still given, and it fails once it has nothing ready.
    stop: Option<std::pin::Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>>,
    /// The stream has ended, whole or failed: nothing more.
    over: bool,
}

/// What a stream a stopping node still answers fails with: unavailable, with
/// no detail of its own, as a connection that broke, so that its caller
/// asks again.
pub fn stopping() -> Status {
    Status::unavailable(
        "the control node that answered is stopping: this was cut short, not ended; ask again",
    )
}

impl<S, T> tokio_stream::Stream for Ending<S>
where
    S: tokio_stream::Stream<Item = Result<T, Status>>,
{
    type Item = Result<T, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        if self.over {
            return Poll::Ready(None);
        }
        let stopped = match self.stop.as_mut() {
            Some(stop) => std::future::Future::poll(stop.as_mut(), context).is_ready(),
            None => true,
        };
        if stopped {
            self.stop = None;
        }
        match self.stream.as_mut().poll_next(context) {
            // What is ready is given, at the stop too: a command's Exited,
            // a listing's last entries.
            Poll::Ready(Some(said)) => Poll::Ready(Some(said)),
            Poll::Ready(None) => {
                self.over = true;
                Poll::Ready(None)
            }
            Poll::Pending if stopped => {
                self.over = true;
                Poll::Ready(Some(Err(stopping())))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Api {
    /// The answer to an operation whose change only the rules `needs` know,
    /// while the cluster applies older ones: the nodes that hold the raise
    /// back.
    pub fn rules_not_agreed(&self, state: &virtax_cluster::state::State, needs: u32) -> Status {
        rules_not_agreed(state, &self.control_names(), needs)
    }

    /// The control nodes the configuration names, by name.
    pub fn control_names(&self) -> Vec<String> {
        self.cluster
            .controls()
            .iter()
            .map(|control| control.name.to_string())
            .collect()
    }
}

/// [`Api::rules_not_agreed`], `controls` being the control nodes the
/// configuration names.
pub fn rules_not_agreed(
    state: &virtax_cluster::state::State,
    controls: &[String],
    needs: u32,
) -> Status {
    crate::failure::failure(
        tonic::Code::Unavailable,
        "the cluster's nodes do not all run a build that can do this yet",
        "virtax.control.machine.RulesNotAgreed",
        &not_agreed(state, controls, needs),
    )
}

/// What a refusal for rules not agreed says, `controls` being the control
/// nodes the configuration names: the nodes that hold the raise back, in
/// the order [`virtax_cluster::rules::raise`] gives them, whatever order
/// the state's rows were written in.
fn not_agreed(
    state: &virtax_cluster::state::State,
    controls: &[String],
    needs: u32,
) -> virtax_control_api::machine::RulesNotAgreed {
    let waits_for = virtax_cluster::rules::raise(state, controls)
        .map(|raise| raise.waits_for.into_iter().map(|one| one.node).collect())
        .unwrap_or_default();
    virtax_control_api::machine::RulesNotAgreed {
        needs,
        agreed: virtax_cluster::rules_of(state),
        waits_for,
    }
}

#[cfg(test)]
mod not_agreed_tests;

#[cfg(test)]
mod randomness_tests;

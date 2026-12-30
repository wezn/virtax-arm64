pub const BUILD: &str = env!("VIRTAX_CLUSTER_BUILD");

/// The rules this build can apply changes by, oldest to newest.
pub const APPLIES: proto::Applies = proto::Applies { from: 5, to: 15 };

/// The rules `state` names; a state from before there were numbered rules
/// names none, and is at the first.
pub fn rules_of(state: &state::State) -> u32 {
    state.rules().max(1)
}

pub mod agreed;
pub mod apply;
#[cfg(feature = "apply-held")]
pub mod apply_held;
pub mod configuration;
pub mod fabric;
pub mod figures;
pub mod heard;
pub mod image_says;
pub mod kek;
pub mod lineage;
pub mod node;
pub mod proof;
pub mod proposer;
mod quiet;
pub mod raft;
pub mod replica;
pub mod repository;
pub mod rules;
mod sizes;
pub mod state;
pub mod told;
mod traced;

#[cfg(test)]
mod build_id_tests;
#[cfg(test)]
mod learners_tests;
#[cfg(test)]
mod restore_cut_tests;
#[cfg(test)]
mod start_proof_tests;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub use configuration::{Common, Configuration, IngressConfig, Overcommit, Own, WorkerConfig};
pub use node::{Control, Ingress, Learner, Member, Node, NodeAddress, NodeName, Worker, known_by};
use openraft::BasicNode;
use openraft::async_runtime::watch::WatchReceiver;
pub use proposer::{Helds, NotProposed, Proposer, Said, Seen, Usage, Usages, never_proposed};
pub use repository::{Held, Moves, Repository};
pub use sizes::{LARGEST_CHANGE, LARGEST_MESSAGE};

use crate::proof::NodeProof;
use crate::raft::Raft;

pub use virtax_cluster_proto as proto;

pub mod ports {
    pub const NODES: u16 = 7401;
    pub const REPLICA: u16 = 7402;
    pub const WORKERS: u16 = 7403;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(pub u64);

#[derive(Debug, Clone, PartialEq)]
pub struct Agreed {
    pub change: proto::Change,
    pub at: Position,
    pub trace: Option<virtax_program::TraceContext>,
}

#[derive(Debug, thiserror::Error)]
pub enum Unstarted {
    #[error(transparent)]
    Channel(#[from] virtax_program::Error),
    #[error(transparent)]
    Raft(#[from] raft::Unstarted),
    #[error("this control node takes no part in the cluster: {0}")]
    Held(String),
    #[error(transparent)]
    Proof(#[from] proof::Unprovable),
}

/// How long a stopping node waits for its state to be kept.
const STOPPING: std::time::Duration = std::time::Duration::from_secs(5);

/// When this control node, while it leads, raises the rules, and to which:
/// its own watch as it says it to the other control nodes. Nothing while it
/// does not lead or watches nothing.
pub type RaiseDue = Arc<std::sync::Mutex<Option<(u32, std::time::SystemTime)>>>;

/// How this control node, when it leads, answers when the raise is due, as
/// the control program gives it: so that another control node's question
/// starts its watch as a caller's does. Unset, the stored [`RaiseDue`] is
/// answered.
pub type RaiseAnswer = Arc<std::sync::OnceLock<RaiseAnswering>>;

/// See [`RaiseAnswer`].
pub type RaiseAnswering = Box<dyn Fn() -> Option<(u32, std::time::SystemTime)> + Send + Sync>;

/// How this control node, when it leads, answers another control node that
/// asks how the cluster sends its usage reports: the control API's
/// Reporting, encoded, as the control program gives it.
pub type ReportsAnswer = Arc<std::sync::OnceLock<ReportsAnswering>>;

/// See [`ReportsAnswer`].
pub type ReportsAnswering = Box<dyn Fn() -> Vec<u8> + Send + Sync>;

pub struct Cluster {
    node: Node,
    common: Common,
    proof: NodeProof,
    raft: Option<Raft>,
    repository: Arc<Repository>,
    proposer: Arc<Proposer>,
    usage: Usages,
    seen: Seen,
    helds: Helds,
    said: Said,
    has_heard: proposer::HasHeard,
    fabric: Arc<fabric::Fabric>,
    heard: Arc<heard::Heard>,
    /// Where a state sent to this node row by row is written; none on a node
    /// that keeps no copy.
    receiving: Option<std::path::PathBuf>,
    /// The control node this node takes to lead, followed once for every
    /// caller of [`Cluster::leading`]; none on a node that keeps no copy.
    leader: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    raise_due: RaiseDue,
    raise_answer: RaiseAnswer,
    reports_answer: ReportsAnswer,
    /// The network this node sends changes over; none on a node that keeps
    /// no copy.
    network: Option<raft::Network>,
    _raft_metrics: Option<raft::metrics::MetricsGuard>,
    _learners: Option<LearnersGuard>,
}

/// Follows the control node `me` takes to lead, by `raft`'s metrics and what
/// it has `heard`, in one task for as long as the node runs or anyone
/// follows it.
/// Has `network` forget each node as soon as it is no longer a member of
/// the cluster, voter or learner: what it last heard of the node goes with it.
fn forget_who_left(raft: &Raft, network: raft::Network) {
    let mut metrics = raft.metrics();
    tokio::spawn(async move {
        let mut known = None;
        while metrics.changed().await.is_ok() {
            let members = {
                let watched = metrics.borrow_watched();
                let membership = &watched.membership_config;
                if known.as_ref() == Some(membership.log_id()) {
                    continue;
                }
                known = Some(*membership.log_id());
                membership
                    .membership()
                    .nodes()
                    .map(|(id, _)| *id)
                    .collect::<std::collections::BTreeSet<u64>>()
            };
            network.keep_only(&members);
        }
    });
}

/// What the leader changes of its raft's learners so that they are the
/// record's members, each at the address it joined with: the learners that
/// are no member, to take out; the members that are no learner, to put in;
/// and the learners at another address than their member's, to set there.
/// A voter, a control node, is never among them.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Learners {
    pub out: std::collections::BTreeSet<u64>,
    pub in_: BTreeMap<u64, BasicNode>,
    pub moved: BTreeMap<u64, BasicNode>,
    /// The raft ids two or more members' names share, with those names: an
    /// id is a hash of a name, so two names may meet on one. Nothing is
    /// changed of such an id's learner, whichever name it was made for.
    pub shared: BTreeMap<u64, Vec<String>>,
}

impl Learners {
    /// Whether there is nothing to change of the raft's learners.
    pub fn is_empty(&self) -> bool {
        self.out.is_empty() && self.in_.is_empty() && self.moved.is_empty()
    }
}

/// The learners the record's members want of `membership`, as [`Learners`]
/// says.
pub fn learners_wanted(
    state: &state::State,
    membership: &openraft::Membership<u64, BasicNode>,
) -> Learners {
    learners_wanted_by(state, membership, |name| {
        raft::id(&NodeName::from(name.to_owned()))
    })
}

/// [`learners_wanted`] when the state read, applied up to `applied`, holds
/// all that came before `membership`, the entry at `membership_at`: none
/// while it is below. The membership is the newest entry appended, not the
/// newest applied, and a learner is put in only after its member's Join is
/// applied: a state below the membership may lack the Join of a learner it
/// has, and would take that live learner for no member.
pub fn learners_settled(
    state: &state::State,
    applied: u64,
    membership: &openraft::Membership<u64, BasicNode>,
    membership_at: Option<u64>,
) -> Option<Learners> {
    (Some(applied) >= membership_at).then(|| learners_wanted(state, membership))
}

/// [`learners_wanted`], with `id_of` the raft id of a node's name.
fn learners_wanted_by(
    state: &state::State,
    membership: &openraft::Membership<u64, BasicNode>,
    id_of: impl Fn(&str) -> u64,
) -> Learners {
    let voters: std::collections::BTreeSet<u64> = membership.voter_ids().collect();
    let mut by_id: BTreeMap<u64, Vec<(String, BasicNode)>> = BTreeMap::new();
    let mut unaddressed = std::collections::BTreeSet::new();
    for member in state.table::<state::Members>().in_order() {
        let Some(kind) = member.node.as_ref().and_then(|node| node.kind.as_ref()) else {
            continue;
        };
        let (name, at) = match kind {
            proto::learner::Kind::Ingress(proto::Ingress { name, at })
            | proto::learner::Kind::Worker(proto::Worker { name, at }) => (name, at),
        };
        // A member with no address (an older build's row, or a join that
        // gave none) is a member: its learner is not taken out, and none is
        // moved or put in at "".
        if at.is_empty() {
            unaddressed.insert(id_of(name));
            continue;
        }
        by_id
            .entry(id_of(name))
            .or_default()
            .push((name.clone(), BasicNode::new(at.as_str())));
    }
    let mut learners = Learners::default();
    let mut wanted: BTreeMap<u64, BasicNode> = BTreeMap::new();
    for (id, named) in by_id {
        if voters.contains(&id) || unaddressed.contains(&id) {
            continue;
        }
        match <[(String, BasicNode); 1]>::try_from(named) {
            Ok([(_, node)]) => {
                wanted.insert(id, node);
            }
            Err(named) => {
                learners
                    .shared
                    .insert(id, named.into_iter().map(|(name, _)| name).collect());
            }
        }
    }
    for (id, node) in membership.nodes() {
        if voters.contains(id) || learners.shared.contains_key(id) || unaddressed.contains(id) {
            continue;
        }
        match wanted.get(id) {
            None => {
                learners.out.insert(*id);
            }
            Some(wanted) if wanted.addr != node.addr => {
                learners.moved.insert(*id, wanted.clone());
            }
            Some(_) => {}
        }
    }
    for (id, node) in wanted {
        if membership.get_node(&id).is_none() {
            learners.in_.insert(id, node);
        }
    }
    learners
}

/// How often the leader looks that its raft's learners are the members.
const LEARNERS_EVERY: std::time::Duration = std::time::Duration::from_secs(2);

/// While this node leads, sets its raft's learners to the record's members
/// ([`learners_wanted`]), whichever control node a join or a leave reached:
/// a follower's own step of it is refused by the raft, and so is made here.
/// One change of the membership at a time; what it cannot make now it makes
/// at a later look.
fn keep_learners(raft: &Raft, repository: Arc<Repository>) -> LearnersGuard {
    let raft = raft.clone();
    let task = tokio::spawn(async move {
        let mut every = tokio::time::interval(LEARNERS_EVERY);
        // The ids last said to be shared.
        let mut shared: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            if !raft.is_leader() {
                continue;
            }
            let (membership, membership_at) = {
                let metrics = raft.metrics();
                let metrics = metrics.borrow_watched();
                (
                    metrics.membership_config.membership().clone(),
                    metrics
                        .membership_config
                        .log_id()
                        .as_ref()
                        .map(|at| at.index),
                )
            };
            // The membership is the newest entry appended; the state read
            // must hold all that came before it (learners_settled).
            let (applied, state) = repository.agreed();
            let Some(learners) = learners_settled(&state, applied.0, &membership, membership_at)
            else {
                continue;
            };
            if learners.shared != shared {
                for (id, names) in &learners.shared {
                    tracing::warn!(
                        id,
                        names = names.join(", "),
                        "these members' names have one raft id: the leader changes nothing of that id's learner, which may be sent another member's changes or none; one of them should leave and join under another name"
                    );
                }
                shared.clone_from(&learners.shared);
            }
            if learners.is_empty() {
                continue;
            }
            tracing::info!(
                ?learners,
                "the leader sets its raft's learners to the members"
            );
            let changed = async {
                if !learners.out.is_empty() {
                    raft.change_membership(
                        openraft::ChangeMembers::RemoveNodes(learners.out.clone()),
                        false,
                    )
                    .await?;
                }
                if !learners.moved.is_empty() {
                    raft.change_membership(
                        openraft::ChangeMembers::SetNodes(learners.moved.clone()),
                        false,
                    )
                    .await?;
                }
                for (id, node) in &learners.in_ {
                    raft.add_learner(*id, node.clone(), false).await?;
                }
                anyhow::Ok(())
            };
            if let Err(error) = changed.await {
                tracing::debug!(%error, "the raft's learners are set at a later look");
            }
        }
    });
    LearnersGuard(task.abort_handle())
}

/// Ends the leader's look at its raft's learners with the node: the look
/// holds a handle of the raft, which would keep it, and its store, open.
struct LearnersGuard(tokio::task::AbortHandle);

impl Drop for LearnersGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn follow_leader(
    raft: &Raft,
    me: u64,
    heard: Arc<heard::Heard>,
) -> tokio::sync::watch::Receiver<Option<u64>> {
    let mut metrics = raft.metrics();
    let (send, receive) = tokio::sync::watch::channel(heard::effective(
        metrics.borrow_watched().current_leader,
        me,
        &heard,
    ));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(heard::LEADER_LOST_AFTER / 8);
        loop {
            tokio::select! {
                changed = metrics.changed() => if changed.is_err() { break },
                _ = tick.tick() => {}
                () = send.closed() => break,
            }
            let leader = heard::effective(metrics.borrow_watched().current_leader, me, &heard);
            send.send_if_modified(|known| {
                let changed = *known != leader;
                *known = leader;
                changed
            });
        }
    });
    receive
}

impl Cluster {
    /// Stops this node's part in the cluster: its state is kept on disk as it
    /// is applied, so that the node starts again from there.
    pub async fn stop(&self) {
        let Some(raft) = &self.raft else {
            return;
        };
        if let Err(error) = raft.shutdown().await {
            tracing::warn!(%error, "the node's part in the cluster did not stop cleanly");
        }
        if !self.repository.stopped(STOPPING).await {
            tracing::warn!(
                "the node's state was not kept as it stopped: it starts again from its log"
            );
        }
    }

    pub fn new(node: Node, common: Common) -> Result<Self, Unstarted> {
        let proof = NodeProof::new(Some(&common.node_key))?;
        let heard = Arc::<heard::Heard>::default();
        let proposer = Proposer::new(
            node.name().clone(),
            &common,
            &proof,
            None,
            None,
            Arc::clone(&heard),
            APPLIES,
        )?;
        let repository = Arc::new(Repository::new(None, node.name().as_str()));
        Ok(Self {
            node,
            common,
            proof,
            raft: None,
            repository,
            proposer: Arc::new(proposer),
            usage: Usages::default(),
            seen: Seen::default(),
            helds: Helds::default(),
            said: Said::default(),
            has_heard: proposer::HasHeard::default(),
            fabric: Arc::default(),
            heard,
            receiving: None,
            leader: None,
            raise_due: RaiseDue::default(),
            raise_answer: RaiseAnswer::default(),
            reports_answer: ReportsAnswer::default(),
            network: None,
            _raft_metrics: None,
            _learners: None,
        })
    }

    pub async fn start(node: Node, common: Common, keep: &Path) -> Result<Self, Unstarted> {
        Self::started(node, common, keep, APPLIES).await
    }

    /// `start`, as a node of a build that applies `applies` would: a new
    /// cluster it founds is raised to `applies.to`, and it applies nothing
    /// past it. For the tests that run a cluster through a raise.
    #[cfg(feature = "rules-at")]
    pub async fn start_applying(
        node: Node,
        common: Common,
        keep: &Path,
        applies: proto::Applies,
    ) -> Result<Self, Unstarted> {
        Self::started(node, common, keep, applies).await
    }

    async fn started(
        node: Node,
        common: Common,
        keep: &Path,
        applies: proto::Applies,
    ) -> Result<Self, Unstarted> {
        let proof = NodeProof::new(Some(&common.node_key))?;
        let network = raft::Network::new(proof.clone());
        let (raft, shared) =
            raft::start_applying(node.name(), keep, network.clone(), applies).await?;
        if let Node::Control(_) = node
            && let Some(why) = shared.held()
        {
            let _ = raft.shutdown().await;
            return Err(Unstarted::Held(why));
        }
        if let Node::Control(_) = node {
            let voters: BTreeMap<u64, BasicNode> = common
                .controls
                .iter()
                .map(|control| (raft::id(&control.name), BasicNode::new(control.at.as_str())))
                .collect();
            if let Err(error) = raft.initialize(voters).await {
                tracing::debug!(%error, "the cluster was started before");
            }
        }
        let heard = Arc::<heard::Heard>::default();
        let proposer = Proposer::new(
            node.name().clone(),
            &common,
            &proof,
            Some(raft.clone()),
            Some(Arc::clone(&shared)),
            Arc::clone(&heard),
            applies,
        )?;
        let repository = Arc::new(Repository::new(Some(shared), node.name().as_str()));
        let raft_metrics = raft::metrics::observe(&raft, &common.controls, Arc::clone(&repository));
        forget_who_left(&raft, network.clone());
        let learners = keep_learners(&raft, Arc::clone(&repository));
        let leader = follow_leader(&raft, raft::id(node.name()), Arc::clone(&heard));
        Ok(Self {
            node,
            common,
            proof,
            raft: Some(raft),
            repository,
            proposer: Arc::new(proposer),
            usage: Usages::default(),
            seen: Seen::default(),
            helds: Helds::default(),
            said: Said::default(),
            has_heard: proposer::HasHeard::default(),
            fabric: Arc::default(),
            heard,
            receiving: Some(raft::receiving_place(keep)),
            leader: Some(leader),
            raise_due: RaiseDue::default(),
            raise_answer: RaiseAnswer::default(),
            reports_answer: ReportsAnswer::default(),
            network: Some(network),
            _raft_metrics: Some(raft_metrics),
            _learners: Some(learners),
        })
    }

    /// The nodes this node, as the leader, sends changes to and cannot bring
    /// up to date now: since when, and why. A node is in it from the moment a
    /// call to it that carries changes is given up after it waited a second or
    /// more, or such calls fail for a second with no answer between, until a
    /// call that carries changes is answered again; a heartbeat's answer does
    /// not end it.
    pub fn not_following(&self) -> Vec<raft::NotFollowing> {
        self.network
            .as_ref()
            .map(raft::Network::not_following)
            .unwrap_or_default()
    }

    /// How many entries each node is behind this one, by its id in the
    /// cluster, while this node leads: the leader's last entry less the last
    /// one the node is known to hold, what `virtax.raft.replication.lag`
    /// says of it.
    pub fn lag(&self) -> Vec<(u64, u64)> {
        self.raft.as_ref().map(raft::lag).unwrap_or_default()
    }

    pub fn node(&self) -> &Node {
        &self.node
    }

    /// Says when this control node, as the leader, raises the rules to which:
    /// what it answers another control node that asks.
    pub fn say_raise_due(&self, due: Option<(u32, std::time::SystemTime)>) {
        *self
            .raise_due
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = due;
    }

    /// Has this control node, when it leads, answer another control node's
    /// question when the raise is due with `answering`; given once.
    pub fn answer_raise_due_with(&self, answering: RaiseAnswering) {
        let _ = self.raise_answer.set(answering);
    }

    /// Has this control node, when it leads, answer another control node's
    /// question how the cluster sends its usage reports with `answering`;
    /// given once.
    pub fn answer_usage_reports_with(&self, answering: ReportsAnswering) {
        let _ = self.reports_answer.set(answering);
    }

    /// How the cluster sends its usage reports, asked of the leader: the
    /// control API's Reporting, encoded; an error when no leader can be
    /// asked or it does not answer.
    pub async fn leader_usage_reports(&self) -> Result<Vec<u8>, tonic::Status> {
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.usage_reports(proto::UsageReportsRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner()
        .reporting
        .ok_or_else(|| tonic::Status::unavailable("the control node asked does not lead"))
    }

    /// How far the cluster has agreed, as the leader knows it while it is
    /// sure that it leads: answered here when this node leads, asked of the
    /// leader otherwise. Unimplemented, as it came, from a leader whose build
    /// does not answer it; [`NotProposed::NoLeader`] for anything else that
    /// leaves it unknown: no leader known, none that answers within
    /// [`raft::SURE_WITHIN`] once reached, or one not sure that it leads.
    pub async fn agreed_up_to(&self) -> Result<Position, tonic::Status> {
        if let Some(raft) = self.raft.as_ref().filter(|raft| raft.is_leader()) {
            return raft::agreed_up_to(raft).await;
        }
        let no_leader = || NotProposed::NoLeader.status();
        let leader = self.leader().ok_or_else(no_leader)?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|_| no_leader())?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        match tokio::time::timeout(
            raft::SURE_WITHIN,
            nodes.agreed_up_to(proto::AgreedUpToRequest {}),
        )
        .await
        {
            Ok(Ok(answer)) => Ok(Position(answer.into_inner().at)),
            Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => Err(status),
            Ok(Err(_)) | Err(_) => Err(no_leader()),
        }
    }

    /// When the leader raises the rules, asked of the leader: (to, due) as it
    /// watches, None when it watches nothing; an error when no leader can be
    /// asked. This node answers itself when it leads.
    pub async fn leader_raise_due(
        &self,
    ) -> Result<Option<(u32, std::time::SystemTime)>, tonic::Status> {
        if self.is_leader() {
            return Ok(*self
                .raise_due
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner));
        }
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.raise_due(proto::RaiseDueRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner();
        Ok(answer.to.zip(answer.due_ns).map(|(to, ns)| {
            (
                to,
                std::time::UNIX_EPOCH + std::time::Duration::from_nanos(ns),
            )
        }))
    }

    pub fn common(&self) -> &Common {
        &self.common
    }

    pub fn controls(&self) -> &[Control] {
        &self.common.controls
    }

    /// The control nodes of the cluster as this node's raft has them: its
    /// voters, by their ids ([`raft::voters`]). A control node is among them
    /// whether or not this node's configuration names it; a worker or an
    /// ingress node never is, nor a member that left. None on a node with no
    /// raft.
    pub fn voters(&self) -> std::collections::BTreeSet<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        self.raft
            .as_ref()
            .map(|raft| {
                raft::voters(
                    raft.metrics()
                        .borrow_watched()
                        .membership_config
                        .membership(),
                )
            })
            .unwrap_or_default()
    }

    pub fn repository(&self) -> &Arc<Repository> {
        &self.repository
    }

    pub fn proposer(&self) -> &Arc<Proposer> {
        &self.proposer
    }

    pub fn usage(&self) -> &Usages {
        &self.usage
    }

    /// What the workers last said of each connected network, as the leader
    /// heard it since it began to lead: this node's own when it leads, else
    /// the leader's, asked now; what the leader last told when it cannot be
    /// asked, however old. Never agreed.
    pub async fn fabric_seen(&self) -> std::collections::BTreeMap<String, fabric::Figures> {
        if let Some(raft) = self.raft.as_ref().filter(|raft| raft.is_leader()) {
            let term = raft.metrics().borrow_watched().current_term;
            let agreed = self.repository.agreed().1;
            return self
                .fabric
                .figures(term, std::time::SystemTime::now(), |worker| {
                    fabric::alive_worker(&agreed, worker)
                });
        }
        match self.leader_seen().await {
            Ok(figures) => {
                self.fabric.told(figures.clone());
                figures
            }
            Err(error) => {
                tracing::debug!(%error, "the leader is not asked what the fabric's networks learned");
                self.fabric.last_told()
            }
        }
    }

    async fn leader_seen(
        &self,
    ) -> Result<std::collections::BTreeMap<String, fabric::Figures>, tonic::Status> {
        let leader = self
            .leader()
            .ok_or_else(|| tonic::Status::unavailable("no control node leads"))?;
        let channel = virtax_program::tcp_channel(leader.at.as_str(), ports::NODES)
            .map_err(|error| tonic::Status::unavailable(format!("{error:#}")))?;
        let mut nodes =
            proto::nodes_client::NodesClient::with_interceptor(channel, self.proof.carry());
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            nodes.seen(proto::SeenRequest {}),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("the leader does not answer"))??
        .into_inner();
        Ok(fabric::read(answer))
    }

    /// What `node`'s build applies, as it last said to this control node,
    /// whether it is a member yet or not.
    pub fn applies_said(&self, node: &str) -> Option<proto::Applies> {
        self.said.lock().ok()?.get(node).copied()
    }

    /// What `node`, member or not yet, last said its host has.
    pub fn has_said(&self, node: &str) -> Option<virtax_machine::proto::Has> {
        self.has_heard.lock().ok()?.get(node).cloned()
    }

    /// What holds `node` up, as it last said; none while nothing does.
    pub fn held_by(&self, node: &str) -> Option<String> {
        self.helds.lock().ok()?.get(node).cloned()
    }

    pub fn seen(&self) -> &Seen {
        &self.seen
    }

    pub fn leader(&self) -> Option<&Control> {
        let raft = self.raft.as_ref()?;
        let leader = heard::effective(
            raft.metrics().borrow_watched().current_leader,
            raft::id(self.node.name()),
            &self.heard,
        )?;
        self.common
            .controls
            .iter()
            .find(|control| raft::id(&control.name) == leader)
    }

    /// Follows the control node this node takes to lead: every caller shares
    /// one watch, so that a follower costs nothing when Raft's metrics move.
    pub fn leading(&self) -> tokio::sync::watch::Receiver<Option<u64>> {
        match &self.leader {
            Some(leader) => leader.clone(),
            None => tokio::sync::watch::channel(None).1,
        }
    }

    pub fn control_of(&self, id: u64) -> Option<&Control> {
        self.common
            .controls
            .iter()
            .find(|control| raft::id(&control.name) == id)
    }

    pub fn is_leader(&self) -> bool {
        self.raft.as_ref().is_some_and(Raft::is_leader)
    }

    pub async fn learns(&self, learner: &Learner) -> Result<(), anyhow::Error> {
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not a control node"))?;
        let (name, at) = match learner {
            Learner::Ingress(Ingress { name, at }) | Learner::Worker(Worker { name, at }) => {
                (name, at)
            }
        };
        raft.add_learner(raft::id(name), BasicNode::new(at.as_str()), false)
            .await?;
        Ok(())
    }

    pub async fn forgets(&self, name: &NodeName) -> Result<(), anyhow::Error> {
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not a control node"))?;
        raft.change_membership(
            openraft::ChangeMembers::RemoveNodes([raft::id(name)].into()),
            false,
        )
        .await?;
        Ok(())
    }

    pub fn replica(
        &self,
    ) -> tonic::service::interceptor::InterceptedService<
        proto::replica_server::ReplicaServer<replica::Replica>,
        proof::Check,
    > {
        let check = match self.raft {
            Some(_) => self.proof.check(),
            None => NodeProof::default().check(),
        };
        tonic::service::interceptor::InterceptedService::new(
            proto::replica_server::ReplicaServer::new(replica::Replica::new(
                self.raft.clone(),
                Arc::clone(&self.heard),
                self.receiving.clone().map(replica::Receiving::at),
            ))
            .max_decoding_message_size(LARGEST_MESSAGE)
            .max_encoding_message_size(LARGEST_MESSAGE),
            check,
        )
    }

    pub fn nodes(
        &self,
    ) -> tonic::service::interceptor::InterceptedService<
        proto::nodes_server::NodesServer<proposer::Nodes>,
        proof::Check,
    > {
        tonic::service::interceptor::InterceptedService::new(
            proto::nodes_server::NodesServer::new(proposer::nodes(self))
                .max_decoding_message_size(LARGEST_MESSAGE)
                .max_encoding_message_size(LARGEST_MESSAGE),
            self.proof.check(),
        )
    }
}

/// What this node's host has of what a machine can need, as every node says
/// it from the eighth rules: the architecture its program was built for and
/// runs on.
pub fn host_has() -> virtax_machine::proto::Has {
    let architecture = match cfg!(target_arch = "aarch64") {
        true => virtax_machine::proto::Architecture::Arm64,
        false => virtax_machine::proto::Architecture::X8664,
    };
    virtax_machine::proto::Has {
        architecture: architecture as i32,
        interrupt_controllers: Vec::new(),
    }
}

/// What holds up a worker that joined at the eighth rules without saying
/// what its host has, until it says it: the cluster cannot tell what
/// machines it may take.
pub const HAS_UNSAID: &str =
    "this worker has not said what its host has, and takes machines once the cluster knows it";

/// What the worker `node` of `has` says holds it up for its architecture: a
/// worker of another architecture than x86-64 takes no machine until the
/// cluster can tell it apart, which is while the cluster applies rules
/// before the eighth and, from them on, until the agreed state records
/// what its host has. None for an x86-64 worker, which every worker the
/// state knows nothing of is taken for.
pub fn held_for_architecture(
    state: &state::State,
    node: &str,
    has: virtax_machine::proto::Has,
) -> Option<String> {
    let arm = has.architecture == virtax_machine::proto::Architecture::Arm64 as i32;
    if !arm {
        return None;
    }
    if !rules::eighth(state) {
        return Some(String::from(
            "this worker is arm64, and takes machines once the cluster applies rules 8",
        ));
    }
    let recorded = state
        .table::<state::Members>()
        .get(&String::from(node))
        .is_some_and(|member| member.has.is_some());
    (!recorded).then(|| {
        String::from(
            "this worker is arm64, and takes machines once the cluster has recorded what its host has",
        )
    })
}

/// How large this node's host is, as a control node and an ingress node say
/// it from the sixth rules: its processors, and the memory /proc/meminfo
/// says it has; none when that cannot be read.
pub fn host_size() -> Option<proto::Sized> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    Some(proto::Sized {
        cpus: u32::try_from(cpus).unwrap_or(u32::MAX),
        memory_total: kib.saturating_mul(1024),
    })
}

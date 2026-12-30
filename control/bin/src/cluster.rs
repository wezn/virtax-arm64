#[cfg(test)]
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Response, Status};
use virtax_cluster::proto::{
    Control, DrainNode, ExcludeNode, IncludeNode, JoinNode, LeaveNode, Left, Member, NodeKind,
    UndrainNode, change::Change, learner,
};
use virtax_cluster::state::{CallsOff, ControlApplies, ControlBuilds};
use virtax_cluster::{Ingress, NodeAddress, NodeName, Worker};
use virtax_control_api::cluster::cluster_server::Cluster as Service;
use virtax_control_api::cluster::{
    DrainRequest, Event, EventsRequest, ExcludeRequest, IncludeRequest, JoinRequest,
    LeadershipAnswer, LeadershipRequest, LeaveAnswer, LeaveRequest, NoSuchNode, NodeAnswer,
    NodeRequest, NodesAnswer, NodesRequest, PoolAnswer, PoolRequest, Raise, RaiseWaitsFor, Totals,
    TotalsRequest, UndrainRequest, VersionAnswer, VersionRequest, changed, event, node_answer,
};

use crate::api::Api;
use crate::failure;

fn no_such_node(node: &str) -> Status {
    failure::failure(
        Code::NotFound,
        "no such node",
        "virtax.control.cluster.NoSuchNode",
        &NoSuchNode {
            node: node.to_owned(),
        },
    )
}

fn member_name(member: &Member) -> &str {
    match member.node.as_ref().and_then(|node| node.kind.as_ref()) {
        Some(learner::Kind::Ingress(ingress)) => &ingress.name,
        Some(learner::Kind::Worker(worker)) => &worker.name,
        None => "",
    }
}

fn given(state: &virtax_cluster::state::State) -> Vec<Member> {
    state
        .taken_order::<virtax_cluster::state::Members>()
        .cloned()
        .map(|mut member| {
            if matches!(
                member.node.as_ref().and_then(|node| node.kind.as_ref()),
                Some(learner::Kind::Worker(_))
            ) {
                let name = member_name(&member).to_owned();
                member.memory_given = Some(virtax_cluster::apply::memory_given(state, &name));
                if let Some((pool, free)) = virtax_cluster::apply::pool_of(state, &name) {
                    member.pool = Some(pool);
                    member.pool_free = Some(free);
                }
            }
            member
        })
        .collect()
}

fn controls(api: &Api) -> Vec<Control> {
    let state = api.state();
    api.cluster
        .controls()
        .iter()
        .map(|control| {
            let row = state
                .table::<ControlBuilds>()
                .get(&control.name.to_string());
            Control {
                name: control.name.to_string(),
                at: control.at.to_string(),
                build: row.map(|row| row.build.clone()),
                held: (&control.name == api.cluster.node().name())
                    .then(|| api.cluster.repository().said_held())
                    .flatten(),
                applies: state
                    .table::<ControlApplies>()
                    .get(&control.name.to_string())
                    .map(|row| *row.applies()),
                cpus: row.and_then(|row| row.cpus),
                memory_total: row.and_then(|row| row.memory_total),
                has: row.and_then(|row| row.has.clone()),
            }
        })
        .collect()
}

impl Api {
    /// When the leader raises the rules to `to`. The leader says it from its
    /// own watch, which it starts at once when it watches nothing for `to`
    /// yet, so that it never answers a time other than the one it keeps; a
    /// control node that does not lead asks the leader, and has nothing to
    /// say when the leader cannot be asked or watches another raise.
    async fn raise_due(&self, to: u32) -> Option<std::time::SystemTime> {
        if self.cluster.is_leader() {
            // As the leader's loop judges it: no due time while a raise is
            // held back, and the wait a raise into the fourteenth rules asks.
            return crate::build::due_here(&self.cluster, &self.raise)
                .filter(|(watched, _)| *watched == to)
                .map(|(_, due)| due);
        }
        match self.cluster.leader_raise_due().await {
            Ok(Some((watched, due))) if watched == to => Some(due),
            Ok(other) => {
                tracing::debug!(?other, to, "the leader watches no raise to these rules");
                None
            }
            Err(status) => {
                tracing::debug!(%status, "the leader cannot be asked when the raise is due");
                None
            }
        }
    }
    /// The members, each with what holds it up as it last said, and an
    /// arm64 worker with every interrupt controller it gives said, a GICv3
    /// for one that says none.
    fn with_held(&self, members: Vec<Member>) -> Vec<Member> {
        let state = self.state();
        members
            .into_iter()
            .map(|member| {
                let held = self.cluster.held_by(member_name(&member));
                answered(&state, held, member)
            })
            .collect()
    }
}

/// `member` as Node and Nodes answer it from `state`: with what holds it
/// up as it last said (`held`), from the fourteenth rules what a draining
/// worker still holds, and the interrupt controllers an arm64 worker gives.
fn answered(
    state: &virtax_cluster::state::State,
    held: Option<String>,
    mut member: Member,
) -> Member {
    member.held = held;
    // What a worker lets its machines hold is the record's own, for placing
    // them: no caller is answered with it.
    member.memory_kept = None;
    member.holding = virtax_cluster::apply::holding(state, member_name(&member));
    gives_said(&mut member);
    member
}

#[cfg(test)]
#[path = "cluster_holding_tests.rs"]
mod holding_tests;

/// `member` with the interrupt controllers it gives said, when it is a
/// worker of arm64: what the cluster keeps as none is a GICv3 alone.
fn gives_said(member: &mut Member) {
    if !virtax_cluster::state::is_worker(member) {
        return;
    }
    if let Some(has) = member.has.as_mut() {
        has.interrupt_controllers = virtax_cluster::apply::architecture::gives(has)
            .into_iter()
            .map(|given| given as i32)
            .collect();
    }
}

type Stream_<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// The name among `others` whose raft id, as `id_of` makes it, is `named`'s
/// though the names differ.
fn id_shared(
    named: &str,
    others: impl Iterator<Item = String>,
    id_of: impl Fn(&str) -> u64,
) -> Option<String> {
    let id = id_of(named);
    others
        .filter(|other| other != named)
        .find(|other| id_of(other) == id)
}

#[cfg(test)]
mod id_shared_tests {
    use super::id_shared;

    /// A name whose id another name already has is found, whatever its
    /// own; the same name again is no other, and an id of its own none.
    #[test]
    fn a_name_whose_raft_id_another_has_is_found() {
        let id_of = |name: &str| match name {
            "w-live" | "w-made-up" => 7,
            "ctl-0" => 1,
            "w-other" => 2,
            _ => 3,
        };
        let others = || ["ctl-0", "w-live", "w-other"].into_iter().map(String::from);
        assert_eq!(
            id_shared("w-made-up", others(), id_of),
            Some(String::from("w-live"))
        );
        assert_eq!(
            id_shared("w-live", others(), id_of),
            None,
            "the same name again"
        );
        assert_eq!(id_shared("w-new", others(), id_of), None);
    }
}

#[tonic::async_trait]
impl Service for Api {
    async fn join(&self, request: Request<JoinRequest>) -> Result<Response<Member>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let node = request
            .node
            .and_then(|node| node.kind)
            .unwrap_or_else(|| learner::Kind::Worker(Default::default()));
        let named = match &node {
            learner::Kind::Ingress(ingress) => ingress.name.clone(),
            learner::Kind::Worker(worker) => worker.name.clone(),
        };
        if self
            .cluster
            .controls()
            .iter()
            .any(|control| control.name.as_str() == named)
        {
            return Err(failure::of_refusal(
                virtax_cluster::proto::NodeNameTaken { node: named }.into(),
            ));
        }
        // A node's raft id is a hash of its name, which a made-up name can be
        // given: a name whose id is another member's or a control node's is
        // refused as that name would be, before anything is proposed.
        let state = self.state();
        let others = self
            .cluster
            .controls()
            .iter()
            .map(|control| control.name.to_string())
            .chain(
                state
                    .table::<virtax_cluster::state::Members>()
                    .in_order()
                    .filter_map(|member| virtax_cluster::state::members::member_name(member))
                    .map(String::from),
            );
        if id_shared(&named, others, |name| {
            virtax_cluster::raft::id(&NodeName::from(name.to_owned()))
        })
        .is_some()
        {
            return Err(failure::of_refusal(
                virtax_cluster::proto::NodeNameTaken { node: named }.into(),
            ));
        }
        let applies = request
            .applies
            .or_else(|| self.cluster.applies_said(&named))
            .unwrap_or(virtax_cluster::proto::Applies { from: 1, to: 1 });
        let agreed = virtax_cluster::rules_of(&self.state());
        if !(applies.from <= agreed && agreed <= applies.to) {
            return Err(cannot_follow(applies, agreed));
        }
        let (kind, name, at) = match &node {
            learner::Kind::Ingress(ingress) => (NodeKind::Ingress, &ingress.name, &ingress.at),
            learner::Kind::Worker(worker) => (NodeKind::Worker, &worker.name, &worker.at),
        };
        let has = self
            .cluster
            .has_said(name)
            .filter(|_| virtax_cluster::rules::eighth(&self.state()));
        let member: Member = self
            .propose(Change::Join(JoinNode {
                name: name.clone(),
                at: at.clone(),
                kind: kind as i32,
                applies: Some(applies),
                has,
            }))
            .await?;
        let learner = match node {
            learner::Kind::Ingress(ingress) => virtax_cluster::Learner::Ingress(Ingress {
                name: NodeName::from(ingress.name),
                at: NodeAddress::from(ingress.at),
            }),
            learner::Kind::Worker(worker) => virtax_cluster::Learner::Worker(Worker {
                name: NodeName::from(worker.name),
                at: NodeAddress::from(worker.at),
            }),
        };
        if let Err(error) = self.cluster.learns(&learner).await {
            tracing::warn!(%error, "the leader does not send changes to the new member yet");
        }
        Ok(Response::new(member))
    }

    async fn drain(&self, request: Request<DrainRequest>) -> Result<Response<Member>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let node = request.into_inner().node;
        self.propose(Change::Drain(DrainNode { node }))
            .await
            .map(Response::new)
    }

    async fn exclude(&self, request: Request<ExcludeRequest>) -> Result<Response<Member>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let node = request.into_inner().node;
        self.propose(Change::Exclude(ExcludeNode { node }))
            .await
            .map(Response::new)
    }

    async fn include(&self, request: Request<IncludeRequest>) -> Result<Response<Member>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let node = request.into_inner().node;
        self.propose(Change::Include(IncludeNode { node }))
            .await
            .map(Response::new)
    }

    async fn leave(&self, request: Request<LeaveRequest>) -> Result<Response<LeaveAnswer>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let node = request.into_inner().node;
        let left: Left = self
            .propose(Change::Leave(LeaveNode { node: node.clone() }))
            .await?;
        if let Err(error) = self.cluster.forgets(&NodeName::from(node)).await {
            tracing::warn!(%error, "the leader still sends changes to the node that left");
        }
        Ok(Response::new(LeaveAnswer { left: left.left }))
    }

    async fn pool(&self, _request: Request<PoolRequest>) -> Result<Response<PoolAnswer>, Status> {
        Ok(Response::new(pool::answer(self)))
    }

    async fn totals(&self, _request: Request<TotalsRequest>) -> Result<Response<Totals>, Status> {
        Ok(Response::new(totals(&self.state())))
    }

    async fn version(
        &self,
        _request: Request<VersionRequest>,
    ) -> Result<Response<VersionAnswer>, Status> {
        let state = self.state();
        let build = virtax_cluster::BUILD;
        let controls = state
            .table::<ControlBuilds>()
            .in_order()
            .filter(|row| row.build.as_str() != build)
            .map(|row| row.node.clone());
        let members = state
            .taken_order::<virtax_cluster::state::Members>()
            .filter(|member| {
                member
                    .build
                    .as_deref()
                    .is_some_and(|theirs| theirs != build)
            })
            .map(|member| member_name(member).to_owned());
        let mut differing: Vec<String> = controls.chain(members).collect();
        differing.sort();
        let names: Vec<String> = self
            .cluster
            .controls()
            .iter()
            .map(|control| control.name.to_string())
            .collect();
        let raise = match virtax_cluster::rules::raise(&state, &names) {
            Some(raise) => Some(Raise {
                to: raise.to,
                waits_for: raise
                    .waits_for
                    .into_iter()
                    .map(|waiting| RaiseWaitsFor {
                        node: waiting.node,
                        applies: waiting.applies,
                        holds: Vec::new(),
                    })
                    .collect(),
                due: None,
            }),
            // A raise into the fourteenth rules that a live node that is no
            // member holds back has no due time; one it does not waits at
            // least as long as the leader takes to hear every node.
            None => match virtax_cluster::rules::raisable(&state, &names).filter(|to| {
                crate::build::raise_to(
                    &state,
                    Some(*to),
                    &crate::build::holders_of(&self.cluster, &state),
                )
                .is_some()
            }) {
                Some(to) => Some(Raise {
                    to,
                    waits_for: Vec::new(),
                    due: self.raise_due(to).await.map(prost_types::Timestamp::from),
                }),
                None => None,
            },
        };
        // A raise into the fourteenth rules waits too for each live node that
        // holds addresses and is no member: it is named with them.
        let holders = crate::build::holders_of(&self.cluster, &state);
        let named = |holders: std::collections::BTreeMap<String, Vec<String>>| {
            holders
                .into_iter()
                .map(|(node, holds)| RaiseWaitsFor {
                    node,
                    applies: None,
                    holds,
                })
                .collect::<Vec<_>>()
        };
        let raise = match raise {
            Some(mut raise) => {
                if crate::build::raise_to(&state, Some(raise.to), &holders).is_none() {
                    raise.waits_for.extend(named(holders));
                }
                Some(raise)
            }
            None => virtax_cluster::rules::raisable(&state, &names)
                .filter(|to| crate::build::raise_to(&state, Some(*to), &holders).is_none())
                .map(|to| Raise {
                    to,
                    waits_for: named(holders),
                    due: None,
                }),
        };
        Ok(Response::new(VersionAnswer {
            build: String::from(build),
            differing,
            rules: virtax_cluster::rules_of(&state),
            raise,
        }))
    }

    async fn nodes(
        &self,
        _request: Request<NodesRequest>,
    ) -> Result<Response<NodesAnswer>, Status> {
        Ok(Response::new(NodesAnswer {
            controls: controls(self),
            members: self.with_held(given(&self.state())),
            leader: self.cluster.leader().map(|leader| leader.name.to_string()),
        }))
    }

    async fn node(&self, request: Request<NodeRequest>) -> Result<Response<NodeAnswer>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let name = request.into_inner().node;
        if let Some(control) = controls(self)
            .into_iter()
            .find(|control| control.name == name)
        {
            return Ok(Response::new(NodeAnswer {
                node: Some(node_answer::Node::Control(control)),
            }));
        }
        self.with_held(given(&self.state()))
            .into_iter()
            .find(|member| member_name(member) == name)
            .map(|member| {
                Response::new(NodeAnswer {
                    node: Some(node_answer::Node::Member(member)),
                })
            })
            .ok_or_else(|| no_such_node(&name))
    }

    async fn undrain(&self, request: Request<UndrainRequest>) -> Result<Response<Member>, Status> {
        crate::given::Given::given(request.get_ref())?;
        let node = request.into_inner().node;
        self.propose(Change::Undrain(UndrainNode { node }))
            .await
            .map(Response::new)
    }

    async fn leadership(
        &self,
        _request: Request<LeadershipRequest>,
    ) -> Result<Response<Stream_<LeadershipAnswer>>, Status> {
        let mut leading = self.cluster.leading();
        let cluster = std::sync::Arc::clone(&self.cluster);
        let (send, receive) = mpsc::channel(8);
        tokio::spawn(async move {
            loop {
                let leader = *leading.borrow_and_update();
                if let Some(control) = leader.and_then(|id| cluster.control_of(id)) {
                    let answer = LeadershipAnswer {
                        leader: Some(Control {
                            name: control.name.to_string(),
                            at: control.at.to_string(),
                            ..Default::default()
                        }),
                    };
                    if send.send(Ok(answer)).await.is_err() {
                        break;
                    }
                }
                tokio::select! {
                    () = send.closed() => break,
                    changed = leading.changed() => if changed.is_err() { break },
                }
            }
        });
        Ok(Response::new(Box::pin(
            self.ending(ReceiverStream::new(receive)),
        )))
    }

    async fn events(
        &self,
        request: Request<EventsRequest>,
    ) -> Result<Response<Stream_<Event>>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let follow = request.follow.unwrap_or(true);
        let log = Arc::clone(&self.events);
        let mut seen = log.first(request.after);
        let mut latest = log.watch();
        let (send, receive) = mpsc::channel(64);
        tokio::spawn(async move {
            loop {
                latest.borrow_and_update();
                let (events, upto) = log.since(seen);
                for event in events {
                    if !about(&event, request.machine.as_deref(), request.node.as_deref()) {
                        continue;
                    }
                    if send.send(Ok(event)).await.is_err() {
                        return;
                    }
                }
                seen = upto;
                if !follow {
                    return;
                }
                tokio::select! {
                    () = send.closed() => return,
                    changed = latest.changed() => if changed.is_err() { return },
                }
            }
        });
        Ok(Response::new(Box::pin(
            self.ending(ReceiverStream::new(receive)),
        )))
    }
}

fn about(event: &Event, machine: Option<&str>, node: Option<&str>) -> bool {
    use event::What;
    let (of_machine, of_node): (Option<&str>, Vec<&str>) = match &event.what {
        Some(What::MachineCreated(e)) => (Some(&e.machine), vec![]),
        Some(What::MachineRemoved(e)) => (Some(&e.machine), vec![]),
        Some(What::MachinePhase(e)) => (Some(&e.machine), vec![]),
        Some(What::MachineMoved(e)) => (Some(&e.machine), vec![&e.from, &e.to]),
        Some(What::MachineCalledOff(e)) => (Some(&e.machine), vec![]),
        Some(What::PointCaptured(e)) => (Some(&e.of), vec![]),
        Some(What::PointReady(e)) => (Some(&e.of), vec![]),
        Some(What::PointFailed(e)) => (Some(&e.of), vec![]),
        Some(What::PointRemoved(e)) => (Some(&e.of), vec![]),
        Some(What::NodeJoined(e)) => (None, vec![&e.node]),
        Some(What::NodeLeft(e)) => (None, vec![&e.node]),
        Some(What::NodeMembership(e)) => (None, vec![&e.node]),
        Some(What::NodeHealth(e)) => (None, vec![&e.node]),
        Some(What::NodePlacement(e)) => (None, vec![&e.node]),
        Some(What::LeaderElected(e)) => (None, vec![&e.node]),
        Some(What::Changed(e)) if e.of == changed::Of::Machine as i32 => (Some(&e.id), vec![]),
        Some(What::Changed(e)) if e.of == changed::Of::Node as i32 => (None, vec![&e.id]),
        _ => (None, vec![]),
    };
    machine.is_none_or(|machine| of_machine == Some(machine))
        && node.is_none_or(|node| of_node.contains(&node))
}

/// What changed between two lists of things that each have an id no other
/// thing of its list has, as the state's lists do.
/// Kept for the tests alone: their oracle of what control told before the
/// kinds were held as tables.
#[cfg(test)]
struct Paired<'a, T> {
    /// What is new or no longer the same, with what it was if it was there,
    /// in the order of its id.
    changed: Vec<(&'a str, Option<&'a T>, &'a T)>,
    /// What is gone, in the order of its id.
    gone: Vec<(&'a str, &'a T)>,
}

/// Pairs `before` and `after`. Lists keep their order as changes are
/// applied, so they are walked side by side while their ids match, and only
/// what follows the first place they differ is matched by id.
#[cfg(test)]
fn paired<'a, T: PartialEq>(
    before: &'a [T],
    after: &'a [T],
    id: impl Fn(&T) -> &str,
) -> Paired<'a, T> {
    let mut changed = Vec::new();
    let mut gone = Vec::new();
    let side_by_side = before
        .iter()
        .zip(after)
        .take_while(|(was, now)| id(was) == id(now))
        .count();
    for (was, now) in before.iter().zip(after).take(side_by_side) {
        if was != now {
            changed.push((id(now), Some(was), now));
        }
    }
    let (before, after) = (&before[side_by_side..], &after[side_by_side..]);
    if !before.is_empty() || !after.is_empty() {
        let old: HashMap<&str, &T> = before.iter().map(|was| (id(was), was)).collect();
        let new: HashMap<&str, &T> = after.iter().map(|now| (id(now), now)).collect();
        for (name, now) in &new {
            match old.get(name) {
                Some(was) if was == now => {}
                was => changed.push((*name, was.copied(), *now)),
            }
        }
        gone.extend(
            old.iter()
                .filter(|(name, _)| !new.contains_key(*name))
                .map(|(name, was)| (*name, *was)),
        );
    }
    changed.sort_unstable_by_key(|(name, _, _)| *name);
    gone.sort_unstable_by_key(|(name, _)| *name);
    Paired { changed, gone }
}

/// What differs of `K` from `before` to `after`: from the keys the changes
/// between them touched when `since` says which, else from both tables
/// walked whole. Either way the same pairs, in key order.
fn pairs<'a, K: virtax_cluster::state::Held>(
    before: &'a virtax_cluster::state::State,
    after: &'a virtax_cluster::state::State,
    since: Option<&virtax_cluster::state::Since>,
) -> virtax_cluster::state::Pairs<'a, K> {
    use virtax_cluster::state::{Table, TouchedKeys};
    match since.map(virtax_cluster::state::Since::keys::<K>) {
        Some(TouchedKeys::Some(keys)) => {
            Table::paired_at(before.table::<K>(), after.table::<K>(), &keys)
        }
        Some(TouchedKeys::Whole) | None => Table::paired(before.table::<K>(), after.table::<K>()),
    }
}

/// The rows of `K` in `after` that may differ from `before`, in blob order:
/// those of the keys the changes between them touched when `since` says
/// which, else every row.
fn touched_in_order<'a, K: virtax_cluster::state::Held>(
    after: &'a virtax_cluster::state::State,
    since: Option<&virtax_cluster::state::Since>,
) -> Vec<&'a K::Row> {
    use virtax_cluster::state::TouchedKeys;
    let table = after.table::<K>();
    match since.map(virtax_cluster::state::Since::keys::<K>) {
        Some(TouchedKeys::Some(keys)) => table.in_order_of(keys.iter()).collect(),
        Some(TouchedKeys::Whole) | None => table.in_order().collect(),
    }
}

/// What `changes` tells of a kind held as a table, keyed by the thing's id:
/// each row new or not the same, then each row gone, in key order.
fn kind_changes<K: virtax_cluster::state::Held<Key = String>>(
    events: &mut Vec<event::What>,
    of: virtax_control_api::cluster::changed::Of,
    before: &virtax_cluster::state::State,
    after: &virtax_cluster::state::State,
    since: Option<&virtax_cluster::state::Since>,
) {
    use virtax_control_api::cluster::Changed;
    let pairs = pairs::<K>(before, after, since);
    for (id, _, _) in pairs.changed {
        events.push(event::What::Changed(Changed {
            of: of as i32,
            id: id.clone(),
            gone: false,
        }));
    }
    for (id, _) in pairs.gone {
        events.push(event::What::Changed(Changed {
            of: of as i32,
            id: id.clone(),
            gone: true,
        }));
    }
}

/// What changed of a kind held as a table: each row whose key is
/// new or whose row differs, then each key gone, both in key order.
fn table_changes<K: virtax_cluster::state::Held<Key = String>>(
    events: &mut Vec<event::What>,
    of: virtax_control_api::cluster::changed::Of,
    before: &virtax_cluster::state::State,
    after: &virtax_cluster::state::State,
    since: Option<&virtax_cluster::state::Since>,
) {
    use virtax_control_api::cluster::Changed;
    let pairs = pairs::<K>(before, after, since);
    let changed = pairs.changed.into_iter().map(|(id, _, _)| (id, false));
    let gone = pairs.gone.into_iter().map(|(id, _)| (id, true));
    events.extend(changed.chain(gone).map(|(id, gone)| {
        event::What::Changed(Changed {
            of: of as i32,
            id: id.clone(),
            gone,
        })
    }));
}

/// The refusal of a node that asks to join with a build that cannot apply
/// the agreed rules, exactly as applying its join refuses it.
fn cannot_follow(applies: virtax_cluster::proto::Applies, agreed: u32) -> Status {
    failure::of_refusal(
        virtax_cluster::proto::CannotFollow {
            applies: Some(applies),
            agreed,
        }
        .into(),
    )
}

#[cfg(test)]
mod cannot_follow_tests;
#[cfg(test)]
mod differences_tests;
#[cfg(test)]
mod paired_rows_tests;
#[cfg(test)]
mod paired_tests;
mod pool;
#[cfg(test)]
mod pool_tests;
#[cfg(test)]
mod taken_order_tests;

/// What changed from `before` to `after`, as events: every kind walked
/// whole. [`differences_since`] gives the same from what the changes
/// between them touched.
#[cfg(test)]
pub fn differences(
    before: &virtax_cluster::state::State,
    after: &virtax_cluster::state::State,
) -> Vec<event::What> {
    differences_since(before, after, None)
}

/// What changed from `before` to `after`, as events, in the same order as
/// [`differences`]: read from the rows the changes between them touched
/// when `since` says which (what control's events cost is then what
/// changed), and from each kind walked whole where it does not, or where a
/// change took the kind in whole.
pub fn differences_since(
    before: &virtax_cluster::state::State,
    after: &virtax_cluster::state::State,
    since: Option<&virtax_cluster::state::Since>,
) -> Vec<event::What> {
    use event::What;
    use virtax_control_api::cluster::{
        Changed, DiskCreated, DiskReady, DiskRemoved, MachineCalledOff, MachineCreated,
        MachineMoved, MachinePhase, MachineRemoved, NetworkCreated, NetworkRemoved, NodeHealth,
        NodeJoined, NodeLeft, NodeMembership, NodePlacement, PointCaptured, PointFailed,
        PointReady, PointRemoved, changed, machine_called_off, node_health, node_membership,
        node_placement,
    };
    let mut events = Vec::new();

    let machines = pairs::<virtax_cluster::state::Machines>(before, after, since);
    for &(id, was, machine) in &machines.changed {
        match was {
            None => events.push(What::MachineCreated(MachineCreated {
                machine: id.to_string(),
            })),
            Some(was) => {
                if was.phase != machine.phase {
                    events.push(What::MachinePhase(MachinePhase {
                        machine: id.to_string(),
                        from: was.phase,
                        to: machine.phase,
                    }));
                }
                if let (Some(from), Some(to)) = (&was.on, &machine.on)
                    && from != to
                {
                    events.push(What::MachineMoved(MachineMoved {
                        machine: id.to_string(),
                        from: from.clone(),
                        to: to.clone(),
                    }));
                }
                if was.phase == machine.phase && was != machine {
                    events.push(What::Changed(Changed {
                        of: changed::Of::Machine as i32,
                        id: id.to_string(),
                        gone: false,
                    }));
                }
            }
        }
    }
    for &(id, _) in &machines.gone {
        events.push(What::MachineRemoved(MachineRemoved {
            machine: id.to_string(),
        }));
    }
    for row in touched_in_order::<CallsOff>(after, since) {
        let (machine, off) = (&row.machine, row.off());
        let told = before
            .table::<CallsOff>()
            .get(machine)
            .is_some_and(|was| was.off().times == off.times);
        if !told {
            let doing = match off.doing() {
                virtax_cluster::proto::Doing::Move => machine_called_off::Doing::Move,
                virtax_cluster::proto::Doing::Hibernation => machine_called_off::Doing::Hibernation,
                virtax_cluster::proto::Doing::Start => machine_called_off::Doing::Start,
                virtax_cluster::proto::Doing::Run => machine_called_off::Doing::Run,
            };
            events.push(What::MachineCalledOff(MachineCalledOff {
                machine: machine.clone(),
                doing: doing.into(),
                why: off.why.clone(),
            }));
        }
    }

    let disks = pairs::<virtax_cluster::state::Disks>(before, after, since);
    for &(id, was, disk) in &disks.changed {
        match was {
            None => events.push(What::DiskCreated(DiskCreated {
                disk: id.to_string(),
            })),
            Some(was) if !was.ready && disk.ready => events.push(What::DiskReady(DiskReady {
                disk: id.to_string(),
            })),
            Some(was) if was != disk => events.push(What::Changed(Changed {
                of: changed::Of::Disk as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for &(id, _) in &disks.gone {
        events.push(What::DiskRemoved(DiskRemoved {
            disk: id.to_string(),
        }));
    }

    let points = pairs::<virtax_cluster::state::Points>(before, after, since);
    for &(id, was, point) in &points.changed {
        match was {
            None => events.push(What::PointCaptured(PointCaptured {
                point: id.to_string(),
                of: point.of.clone(),
            })),
            Some(was) if !was.ready && point.ready => events.push(What::PointReady(PointReady {
                point: id.to_string(),
                of: point.of.clone(),
            })),
            Some(was) if was.failed.is_none() && point.failed.is_some() => {
                events.push(What::PointFailed(PointFailed {
                    point: id.to_string(),
                    of: point.of.clone(),
                    why: point.failed.clone().unwrap_or_default(),
                }));
            }
            Some(was) if was != point => events.push(What::Changed(Changed {
                of: changed::Of::Point as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for &(id, point) in &points.gone {
        events.push(What::PointRemoved(PointRemoved {
            point: id.to_string(),
            of: point.of.clone(),
        }));
    }

    let networks = pairs::<virtax_cluster::state::Networks>(before, after, since);
    for &(id, was, network) in &networks.changed {
        match was {
            None => events.push(What::NetworkCreated(NetworkCreated {
                network: id.to_string(),
            })),
            Some(was) if was != network => events.push(What::Changed(Changed {
                of: changed::Of::Network as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for &(id, _) in &networks.gone {
        events.push(What::NetworkRemoved(NetworkRemoved {
            network: id.to_string(),
        }));
    }

    let members = pairs::<virtax_cluster::state::Members>(before, after, since);
    for &(name, was, member) in &members.changed {
        match was {
            None => events.push(What::NodeJoined(NodeJoined {
                node: name.to_string(),
            })),
            Some(was) => {
                if was.membership != member.membership {
                    events.push(What::NodeMembership(NodeMembership {
                        node: name.to_string(),
                        to: match member.membership() {
                            virtax_cluster::proto::Membership::Serving => {
                                node_membership::To::Serving
                            }
                            virtax_cluster::proto::Membership::Draining => {
                                node_membership::To::Draining
                            }
                            virtax_cluster::proto::Membership::Drained => {
                                node_membership::To::Drained
                            }
                        } as i32,
                    }));
                }
                if was.health != member.health {
                    events.push(What::NodeHealth(NodeHealth {
                        node: name.to_string(),
                        to: match member.health() {
                            virtax_cluster::proto::Health::Alive => node_health::To::Alive,
                            virtax_cluster::proto::Health::Dead => node_health::To::Dead,
                        } as i32,
                    }));
                }
                let told = was.membership != member.membership
                    || was.health != member.health
                    || was.placement != member.placement;
                if !told && was != member {
                    events.push(What::Changed(Changed {
                        of: changed::Of::Node as i32,
                        id: name.to_string(),
                        gone: false,
                    }));
                }
                if was.placement != member.placement {
                    events.push(What::NodePlacement(NodePlacement {
                        node: name.to_string(),
                        to: match member.placement() {
                            virtax_cluster::proto::Placement::Included => {
                                node_placement::To::Included
                            }
                            virtax_cluster::proto::Placement::Excluded => {
                                node_placement::To::Excluded
                            }
                        } as i32,
                    }));
                }
            }
        }
    }
    for &(name, _) in &members.gone {
        events.push(What::NodeLeft(NodeLeft {
            node: name.to_string(),
        }));
    }

    for row in touched_in_order::<ControlBuilds>(after, since) {
        let name = &row.node;
        if before
            .table::<ControlBuilds>()
            .get(name)
            .map(|was| &was.build)
            != Some(&row.build)
        {
            events.push(What::Changed(Changed {
                of: changed::Of::Node as i32,
                id: name.clone(),
                gone: false,
            }));
        }
    }
    table_changes::<virtax_cluster::state::Stores>(
        &mut events,
        changed::Of::Store,
        before,
        after,
        since,
    );
    table_changes::<virtax_cluster::state::Credentials>(
        &mut events,
        changed::Of::Credential,
        before,
        after,
        since,
    );
    kind_changes::<virtax_cluster::state::Ports>(
        &mut events,
        changed::Of::Port,
        before,
        after,
        since,
    );
    kind_changes::<virtax_cluster::state::Gateways>(
        &mut events,
        changed::Of::Gateway,
        before,
        after,
        since,
    );
    table_changes::<virtax_cluster::state::Hosts>(
        &mut events,
        changed::Of::Host,
        before,
        after,
        since,
    );
    table_changes::<virtax_cluster::state::Zones>(
        &mut events,
        changed::Of::Zone,
        before,
        after,
        since,
    );
    table_changes::<virtax_cluster::state::Certificates>(
        &mut events,
        changed::Of::Certificate,
        before,
        after,
        since,
    );
    events
}

/// What the cluster as a whole has and uses: the workers' processors and
/// memory as they told them, and the pool as [`pool::seen`] gives it.
pub fn totals(state: &virtax_cluster::state::State) -> Totals {
    let workers: Vec<&virtax_cluster::proto::Member> = state
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter(|member| {
            matches!(
                member.node.as_ref().and_then(|node| node.kind.as_ref()),
                Some(virtax_cluster::proto::learner::Kind::Worker(_))
            )
        })
        .collect();
    let pool = pool::seen(state);
    Totals {
        workers: u32::try_from(workers.len()).unwrap_or(u32::MAX),
        machines: u32::try_from(state.table::<virtax_cluster::state::Machines>().len())
            .unwrap_or(u32::MAX),
        cpus: workers
            .iter()
            .filter_map(|member| member.cpus)
            .map(u64::from)
            .sum(),
        memory: workers
            .iter()
            .filter_map(|member| member.memory_total)
            .sum(),
        memory_used: workers
            .iter()
            .filter_map(|member| member.memory_in_use)
            .sum(),
        pool: pool.volumes.iter().map(|volume| volume.size).sum(),
        pool_used: pool.volumes.iter().map(|volume| volume.used).sum(),
        by_architecture: by_architecture(state, &workers),
    }
}

/// The totals of each architecture the cluster's workers or machines are
/// of, x86-64 first: what each architecture has to place machines on. Every
/// worker member counts, whatever its membership, placement or health; below
/// the eighth rules, where every worker is x86-64, the x86-64 row is there
/// with none.
fn by_architecture(
    state: &virtax_cluster::state::State,
    workers: &[&virtax_cluster::proto::Member],
) -> Vec<virtax_control_api::cluster::ArchitectureTotals> {
    use virtax_cluster::apply::architecture::{has_of, needs_of};
    use virtax_machine::proto::Architecture;
    let below_eighth = !virtax_cluster::rules::eighth(state);
    [Architecture::X8664, Architecture::Arm64]
        .into_iter()
        .map(|architecture| architecture as i32)
        .filter_map(|architecture| {
            let ours: Vec<&&virtax_cluster::proto::Member> = workers
                .iter()
                .filter(|member| has_of(member).architecture == architecture)
                .collect();
            let machines = state
                .table::<virtax_cluster::state::Machines>()
                .in_order()
                .filter(|machine| needs_of(machine).architecture == architecture)
                .count();
            let x86 = architecture == Architecture::X8664 as i32;
            (!ours.is_empty() || machines > 0 || (x86 && below_eighth)).then(|| {
                virtax_control_api::cluster::ArchitectureTotals {
                    architecture,
                    workers: u32::try_from(ours.len()).unwrap_or(u32::MAX),
                    machines: u32::try_from(machines).unwrap_or(u32::MAX),
                    cpus: ours
                        .iter()
                        .filter_map(|member| member.cpus)
                        .map(u64::from)
                        .sum(),
                    memory: ours.iter().filter_map(|member| member.memory_total).sum(),
                    memory_used: ours.iter().filter_map(|member| member.memory_in_use).sum(),
                }
            })
        })
        .collect()
}

#[cfg(test)]
mod gives_tests;
#[cfg(test)]
mod totals_tests;

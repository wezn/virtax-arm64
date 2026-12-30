use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;
use virtax_cluster::Cluster;
use virtax_cluster::proto::{Built, Noted, RaiseRules, change::Change};

use virtax_cluster::state::{ControlApplies, ControlBuilds, Listeners, Members, Ranges, State};

use crate::api::Api;

const EVERY: Duration = Duration::from_secs(10);

pub async fn tell(api: Api, stop: CancellationToken) {
    let own = api.cluster.node().name().to_string();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        let state = api.state();
        let row = state.table::<ControlBuilds>().get(&own);
        let recorded = row.map(|row| row.build.clone());
        let said = row.map(|row| (row.cpus, row.memory_total));
        let size = virtax_cluster::host_size().filter(|size| {
            virtax_cluster::rules::sixth(&state)
                && said != Some((Some(size.cpus), Some(size.memory_total)))
        });
        let applies = state
            .table::<ControlApplies>()
            .get(&own)
            .map(|row| *row.applies());
        if let Some(said) =
            virtax_cluster::proposer::has_told(&state, &own, Some(virtax_cluster::host_has()))
            && let Err(status) = api.propose::<Noted>(Change::HasSaid(said)).await
        {
            tracing::debug!(%status, "what this control node's host has is not recorded yet");
        }
        let told = Some(virtax_cluster::APPLIES);
        if recorded.as_deref() == Some(virtax_cluster::BUILD) && applies == told && size.is_none() {
            continue;
        }
        let change = Change::Built(Built {
            node: own.clone(),
            build: String::from(virtax_cluster::BUILD),
            applies: told,
            size,
            of_itself: true,
        });
        if let Err(status) = api.propose::<Noted>(change).await {
            tracing::debug!(%status, "this control node's build is not recorded yet");
        }
    }
}

/// How often the leader looks whether the rules can be raised.
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// Since when every node has been able to apply rules `to` without a break,
/// as this control node has watched it while it led: in memory only, so that
/// a leader that starts again, or another control node that becomes the
/// leader, starts the time again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watched {
    pub to: u32,
    pub since: Instant,
    pub wall: SystemTime,
}

#[derive(Debug, Default)]
pub struct Watch(Mutex<Option<Watched>>);

impl Watch {
    /// When the raise to `to` is due, as this node, leading, answers it: from
    /// its watch, which starts at `now` and `wall` when it watches nothing for
    /// `to` yet, so that what it answers is always what it then keeps and
    /// raises by. `said` hears the due time while the watch is held, as the
    /// leader's own look says it, so that what another control node is told
    /// never goes back to an older answer.
    pub fn due_or_begin(
        &self,
        to: u32,
        after: Duration,
        now: Instant,
        wall: SystemTime,
        said: impl FnOnce(u32, SystemTime),
    ) -> SystemTime {
        let mut watched = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = match *watched {
            Some(kept) if kept.to == to => kept,
            _ => {
                let begun = Watched {
                    to,
                    since: now,
                    wall,
                };
                *watched = Some(begun);
                begins(to, after);
                begun
            }
        };
        let due = kept.wall + after;
        said(to, due);
        due
    }
}

/// One look of the leader: what it watches from now on, and whether to raise
/// now. `to` is the newest rules every node can apply when newer than the
/// agreed ones. The time starts again when this node does not lead, when no
/// newer rules can be applied by all (a node said it applies less, or one
/// that cannot joined), and when the rules all can apply change.
pub fn looked(
    watched: Option<Watched>,
    leading: bool,
    to: Option<u32>,
    now: Instant,
    wall: SystemTime,
    after: Duration,
) -> (Option<Watched>, bool) {
    let (true, Some(to)) = (leading, to) else {
        return (None, false);
    };
    let watched = match watched {
        Some(watched) if watched.to == to => watched,
        _ => Watched {
            to,
            since: now,
            wall,
        },
    };
    (Some(watched), now.duration_since(watched.since) >= after)
}

/// One look of the leader's loop, as [`looked`], from what it read at `read`
/// of whether it leads and which rules can be raised: a watch a question
/// began after that reading is kept as it is, for the next look to judge,
/// since a reading older than the watch cannot.
pub fn looked_after(
    watched: Option<Watched>,
    read: Instant,
    leading: bool,
    to: Option<u32>,
    now: Instant,
    wall: SystemTime,
    after: Duration,
) -> (Option<Watched>, bool) {
    match watched.filter(|watched| watched.since >= read) {
        Some(begun) => (Some(begun), false),
        None => looked(watched, leading, to, now, wall, after),
    }
}

/// The nodes that hold an address of a range and are neither a member nor a
/// control node the cluster knows, and that said `here` within `within` of
/// `now` as `seen` has it: each with the addresses it holds. From the
/// fourteenth rules such a node holds nothing, and the raise into them frees
/// what it holds, so the leader does not raise into them while one is alive.
pub fn live_holders(
    state: &State,
    seen: &BTreeMap<String, Instant>,
    now: Instant,
    within: Duration,
) -> BTreeMap<String, Vec<String>> {
    let mut holders = holders_no_member(state);
    holders.retain(|node, _| {
        seen.get(node)
            .is_some_and(|at| now.saturating_duration_since(*at) <= within)
    });
    holders
}

/// Every node that holds an address of a range, or answers DNS at an
/// address, and is neither a member nor a control node the cluster knows,
/// heard of late or not: what a raise into the fourteenth rules frees. Each
/// with the addresses it holds, its listener's last when no range has it.
pub fn holders_no_member(state: &State) -> BTreeMap<String, Vec<String>> {
    let known = |node: &String| {
        state.table::<Members>().get(node).is_some()
            || state.table::<ControlBuilds>().get(node).is_some()
    };
    let mut holders: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for range in state.table::<Ranges>().in_order() {
        for held in range.held.iter().filter(|held| !known(&held.by)) {
            holders
                .entry(held.by.clone())
                .or_default()
                .push(held.address.clone());
        }
    }
    // A node that answers DNS holds its listener's address too, whether or
    // not a range has it: at the raise its listener goes as its addresses do.
    for listener in state.table::<Listeners>().in_order() {
        let Some(dns) = listener
            .dns
            .as_ref()
            .filter(|dns| !dns.address.is_empty() && !known(&listener.node))
        else {
            continue;
        };
        let held = holders.entry(listener.node.clone()).or_default();
        if !held.contains(&dns.address) {
            held.push(dns.address.clone());
        }
    }
    holders
}

/// The rules the leader raises to: `to`, unless it raises into the fourteenth
/// rules while `holders` (as [`live_holders`] finds them) hold addresses.
pub fn raise_to(
    state: &State,
    to: Option<u32>,
    holders: &BTreeMap<String, Vec<String>>,
) -> Option<u32> {
    let into_the_fourteenth = to.is_some_and(|to| into_the_fourteenth(state, to));
    to.filter(|_| !into_the_fourteenth || holders.is_empty())
}

/// The live holders of `cluster`'s state that are no members, as
/// [`live_holders`] finds them from what the cluster has seen.
pub(crate) fn holders_of(cluster: &Cluster, state: &State) -> BTreeMap<String, Vec<String>> {
    let seen = cluster
        .seen()
        .lock()
        .map(|seen| seen.clone())
        .unwrap_or_default();
    let within = heard_within(Duration::from_secs(cluster.common().dead_after.0));
    live_holders(state, &seen, Instant::now(), within)
}

/// How often an ingress node says `here` (the ingress's `report::EVERY`).
const INGRESS_REPORTS_EVERY: Duration = Duration::from_secs(10);

/// How long since a node's last `here` the leader takes it to be there, for
/// a raise into the fourteenth rules: the configuration's `dead_after`, and
/// never less than three of an ingress's reports, so that a live node is not
/// taken for gone between two reports, nor after one lost.
pub fn heard_within(dead_after: Duration) -> Duration {
    dead_after.max(3 * INGRESS_REPORTS_EVERY)
}

/// How long the leader watches newer rules every node can apply before it
/// raises to `to`: `after`, and for a raise into the fourteenth rules never
/// less than `heard`, so that a leader that has just begun to lead has heard
/// every node there before it judges which hold addresses.
pub fn wait_before(state: &State, to: u32, after: Duration, heard: Duration) -> Duration {
    match into_the_fourteenth(state, to) {
        true => after.max(heard),
        false => after,
    }
}

/// Whether a raise of `state` to `to` crosses into the fourteenth rules.
pub fn into_the_fourteenth(state: &State, to: u32) -> bool {
    !virtax_cluster::rules::fourteenth(state) && virtax_cluster::rules::fourteenth_number(to)
}

/// One look of the leader's raise loop at what it read at `read`: the rules
/// `raisable` all nodes can apply, held back by `holders` as [`raise_to`]
/// holds them, watched for [`wait_before`] as [`looked_after`] watches them.
/// The watch after the look, and the rules to raise to now, if any. A node
/// that begins to hold at the thirteenth between this look and the raise's
/// apply, one commit, is freed by the raise as any holder that is no member.
#[expect(
    clippy::too_many_arguments,
    reason = "one look takes what the loop read and its clocks"
)]
pub fn look(
    before: Option<Watched>,
    read: Instant,
    leading: bool,
    state: &State,
    raisable: Option<u32>,
    holders: &BTreeMap<String, Vec<String>>,
    now: (Instant, SystemTime),
    after: Duration,
    heard: Duration,
) -> (Option<Watched>, Option<u32>) {
    let to = raise_to(state, raisable, holders);
    let wait = to.map_or(after, |to| wait_before(state, to, after, heard));
    let (next, due) = looked_after(before, read, leading, to, now.0, now.1, wait);
    (next, to.filter(|_| due))
}

/// Says, at warn, each node that holds the raise into the fourteenth rules
/// back, in the words of [`virtax_cluster::proposer::NOT_A_MEMBER`]: once when
/// it starts, and once every [`virtax_cluster::proposer::SAID_AGAIN`] while it
/// does.
fn say_holders(
    said: &mut BTreeMap<String, Instant>,
    holders: &BTreeMap<String, Vec<String>>,
    now: Instant,
) {
    said.retain(|node, _| holders.contains_key(node));
    for (node, addresses) in holders {
        if said.get(node).is_some_and(|at| {
            now.saturating_duration_since(*at) < virtax_cluster::proposer::SAID_AGAIN
        }) {
            continue;
        }
        tracing::warn!(
            node,
            addresses = addresses.join(", "),
            "the raise to rules 14 waits: {}",
            virtax_cluster::proposer::NOT_A_MEMBER
        );
        said.insert(node.clone(), now);
    }
}

/// The control nodes a raise to `to` names: the configuration's, for a raise
/// to the fifteenth rules or newer, whose apply does not count a build kept
/// of a name that is neither a member nor one of them; none below.
fn named_at_the_raise(to: u32, controls: &[String]) -> Vec<String> {
    match virtax_cluster::rules::fifteenth_number(to) {
        true => controls.to_vec(),
        false => Vec::new(),
    }
}

/// The builds the record keeps as control nodes' under a name that is no
/// member and none of the control nodes `controls` names, by name: a node
/// whose build as a member was agreed after it left. Each holds every raise
/// to rules its build cannot apply, and the name may not join again. The
/// same reckoning as the raise's ([`virtax_cluster::rules::left_behind`]),
/// so that this warning and the raise never name different builds.
pub fn phantoms(state: &State, controls: &[String]) -> BTreeMap<String, String> {
    virtax_cluster::rules::left_behind(state, controls)
        .into_iter()
        .collect()
}

/// Says, at warn, each name [`phantoms`] finds, below the fifteenth rules:
/// once when it is first seen, and once every
/// [`virtax_cluster::proposer::SAID_AGAIN`] while it is there.
fn say_phantoms(
    said: &mut BTreeMap<String, Instant>,
    phantoms: &BTreeMap<String, String>,
    now: Instant,
) {
    said.retain(|node, _| phantoms.contains_key(node));
    for (node, build) in phantoms {
        if said.get(node).is_some_and(|at| {
            now.saturating_duration_since(*at) < virtax_cluster::proposer::SAID_AGAIN
        }) {
            continue;
        }
        tracing::warn!(
            node,
            build,
            "the record keeps a build of this name as a control node's, but it is no member and no control node of this cluster: the name cannot join again, and it holds back a raise below rules 15 that its build cannot apply; it holds no raise to rules 15 back, and that raise forgets it"
        );
        said.insert(node.clone(), now);
    }
}

/// Says that the leader watches newer rules every node can apply.
fn begins(to: u32, after: Duration) {
    tracing::info!(
        to,
        after_s = after.as_secs(),
        "every node can apply newer rules: the leader raises them once that has lasted"
    );
}

/// The control nodes `cluster` judges and names a raise by: those its
/// configuration names, and every voter of its raft, a control node, whose build
/// the record keeps as a control node's
/// ([`virtax_cluster::rules::controls_at_the_raise`]).
fn controls_of(cluster: &Cluster, state: &State) -> Vec<String> {
    let configured: Vec<String> = cluster
        .controls()
        .iter()
        .map(|control| control.name.to_string())
        .collect();
    virtax_cluster::rules::controls_at_the_raise(state, &configured, &cluster.voters())
}

/// When `cluster`, leading, raises the rules: the newest rules every node can
/// apply, and the time its watch `raise` says, which this starts when it
/// watches nothing for them yet. Nothing when it does not lead, or when no
/// newer rules can be raised.
pub fn due_here(cluster: &Cluster, raise: &Watch) -> Option<(u32, SystemTime)> {
    if !cluster.is_leader() {
        return None;
    }
    let state = cluster.repository().merged();
    let controls = controls_of(cluster, &state);
    let to = virtax_cluster::rules::raisable(&state, &controls);
    let to = raise_to(&state, to, &holders_of(cluster, &state))?;
    let heard = heard_within(Duration::from_secs(cluster.common().dead_after.0));
    let after = wait_before(
        &state,
        to,
        Duration::from_secs(cluster.common().raise_after.0),
        heard,
    );
    let due = raise.due_or_begin(to, after, Instant::now(), SystemTime::now(), |to, due| {
        cluster.say_raise_due(Some((to, due)));
    });
    Some((to, due))
}

/// Has `cluster`, when it leads, answer another control node's question when
/// the raise is due as it answers a caller: from its watch `raise`, started
/// by the question when it watches nothing yet.
pub fn answer_raise_due(cluster: &Arc<Cluster>, raise: &Arc<Watch>) {
    let (cluster_of, raise) = (Arc::downgrade(cluster), Arc::clone(raise));
    cluster.answer_raise_due_with(Box::new(move || -> Option<(u32, SystemTime)> {
        let cluster = cluster_of.upgrade()?;
        due_here(&cluster, &raise)
    }));
}

/// The leader raises the cluster's rules, by itself, to the newest rules
/// every control node and every member can apply, once all of them have been
/// able to apply them without a break for the configuration's `raise_after`.
/// A new cluster has nothing to go back to: its leader raises it at once to
/// the newest rules its own build applies.
pub async fn raise(api: Api, stop: CancellationToken) {
    let after = Duration::from_secs(api.cluster.common().raise_after.0);
    let mut said: BTreeMap<String, Instant> = BTreeMap::new();
    let mut said_phantoms: BTreeMap<String, Instant> = BTreeMap::new();
    let mut said_borrowed: BTreeMap<String, Instant> = BTreeMap::new();
    let mut said_running: BTreeMap<String, Instant> = BTreeMap::new();
    let mut walked_borrowed: Option<(virtax_cluster::Position, Instant)> = None;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(LOOK_EVERY) => {}
        }
        let read = Instant::now();
        let leading = api.cluster.is_leader();
        let state = api.state();
        let controls = controls_of(&api.cluster, &state);
        if leading && virtax_cluster::rules::founding(&state) {
            let to = virtax_cluster::APPLIES.to;
            let judged = api.judged_at_the_raise(&state, to);
            let controls = named_at_the_raise(to, &controls);
            match api
                .propose::<Noted>(Change::RaiseRules(RaiseRules {
                    to,
                    judged,
                    controls,
                }))
                .await
            {
                Ok(_) => tracing::info!(
                    to,
                    "a new cluster is raised to the rules of its first leader's build"
                ),
                Err(_) if !virtax_cluster::rules::founding(&api.state()) => {
                    tracing::debug!(to, "a new cluster was raised by another change first");
                }
                Err(status) => tracing::warn!(%status, to, "a new cluster is not raised yet"),
            }
            continue;
        }
        // The points are walked only when the agreed position has moved
        // since the last walk, or once a SAID_AGAIN: a cluster at rest pays
        // nothing a pass.
        match leading {
            true => {
                let (at, _) = api.cluster.repository().agreed();
                let due = walked_borrowed.as_ref().is_none_or(|(walked, when)| {
                    *walked != at || when.elapsed() >= virtax_cluster::proposer::SAID_AGAIN
                });
                if due {
                    crate::borrowed::say(
                        &mut said_borrowed,
                        &crate::borrowed::borrowed(&state),
                        Instant::now(),
                    );
                    crate::borrowed::say_running(
                        &mut said_running,
                        &crate::borrowed::running_over(&state),
                        Instant::now(),
                    );
                    walked_borrowed = Some((at, Instant::now()));
                }
            }
            false => {
                said_borrowed.clear();
                said_running.clear();
                walked_borrowed = None;
            }
        }
        let to = leading
            .then(|| virtax_cluster::rules::raisable(&state, &controls))
            .flatten();
        let holders = match to {
            Some(_) => holders_of(&api.cluster, &state),
            None => BTreeMap::new(),
        };
        // From the fifteenth rules no such build is left: the raise into them
        // forgot them, and a member's told after it left keeps none.
        match leading && !virtax_cluster::rules::fifteenth(&state) {
            true => say_phantoms(
                &mut said_phantoms,
                &phantoms(&state, &controls),
                Instant::now(),
            ),
            false => said_phantoms.clear(),
        }
        let held_back = to.is_some() && raise_to(&state, to, &holders).is_none();
        match held_back {
            true => say_holders(&mut said, &holders, Instant::now()),
            false => said.clear(),
        }
        let heard = heard_within(Duration::from_secs(api.cluster.common().dead_after.0));
        let raised = {
            let mut watched = api.raise.0.lock().unwrap_or_else(PoisonError::into_inner);
            let before = *watched;
            let (next, raised) = look(
                before,
                read,
                leading,
                &state,
                to,
                &holders,
                (Instant::now(), SystemTime::now()),
                after,
                heard,
            );
            let wait = |to: u32| wait_before(&state, to, after, heard);
            if let Some(next) = next
                && before.is_none_or(|before| before.since != next.since)
            {
                begins(next.to, wait(next.to));
            }
            if before.is_some() && next.is_none() {
                tracing::info!("the time before a raise of the rules starts again");
            }
            *watched = next;
            api.cluster
                .say_raise_due(next.map(|next| (next.to, next.wall + wait(next.to))));
            raised
        };
        let Some(to) = raised else {
            continue;
        };
        let agreed = virtax_cluster::rules_of(&state);
        let judged = api.judged_at_the_raise(&state, to);
        let freed = match into_the_fourteenth(&state, to) {
            true => holders_no_member(&state),
            false => BTreeMap::new(),
        };
        match api
            .propose::<Noted>(Change::RaiseRules(RaiseRules {
                to,
                judged,
                controls: named_at_the_raise(to, &controls),
            }))
            .await
        {
            Ok(_) => {
                tracing::info!(from = agreed, to, "the cluster's rules are raised");
                for (node, addresses) in &freed {
                    tracing::warn!(
                        node,
                        addresses = addresses.join(", "),
                        "at the raise to rules 14 the addresses of this node are held by none: it is not a member, and was not heard from within the time the raise waits for"
                    );
                }
            }
            Err(status) => tracing::warn!(%status, to, "the cluster's rules are not raised yet"),
        }
    }
}

#[cfg(test)]
#[path = "build_tests.rs"]
mod tests;

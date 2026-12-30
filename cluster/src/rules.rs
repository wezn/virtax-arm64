//! Which rules the cluster applies changes by, and how far they can be
//! raised: the spec's upgrade.

use crate::proto::{self, Applies};
use crate::state::{ControlApplies, ControlBuilds, Members, State, member_name};

/// A node that holds a raise back, with what its build applies when it has
/// said; one that is down has not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub node: String,
    pub applies: Option<Applies>,
}

/// A raise some node's build is ready for and others hold back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raise {
    pub to: u32,
    pub waits_for: Vec<Waiting>,
}

/// Whether `state` is a new cluster's, before the change that raises it to
/// the newest rules its first leader's build applies: it names no rules, as
/// no state a build of numbered rules keeps does. Nothing but that raise is
/// agreed while it is.
pub fn founding(state: &crate::state::State) -> bool {
    state.rules() == 0
}

/// Whether `state` applies changes by the fifth rules or newer: the one
/// question every part of the fifth rules asks ([`fifth`]).
pub fn fifth(state: &crate::state::State) -> bool {
    fifth_number(crate::rules_of(state))
}

/// [`fifth`] for a number of rules that no state taken in holds yet (a
/// log's, a header's, a rest's not taken in), 0 read as the first rules.
pub fn fifth_number(rules: u32) -> bool {
    rules.max(1) >= fifth::RULES
}

/// The number of the sixth rules: the cluster's id, its license, and the
/// size of every node.
pub const SIXTH: u32 = 6;

/// Whether `state` applies changes by the sixth rules or newer: the cluster
/// keeps its id, its license and the sizes of its control and ingress nodes
/// only from them on.
pub fn sixth(state: &crate::state::State) -> bool {
    sixth_number(crate::rules_of(state))
}

/// [`sixth`] for a number of rules that no state holds yet (a log made for
/// those rules).
pub fn sixth_number(rules: u32) -> bool {
    rules >= SIXTH
}

/// The number of the seventh rules: networks connected to a fabric, a
/// worker's endpoint, and addresses that are one net's within a scope.
pub const SEVENTH: u32 = 7;

/// Whether `state` applies changes by the seventh rules or newer.
pub fn seventh(state: &crate::state::State) -> bool {
    seventh_number(crate::rules_of(state))
}

/// [`seventh`] for a number of rules that no state holds yet.
pub fn seventh_number(rules: u32) -> bool {
    rules >= SEVENTH
}

/// The number of the eighth rules: hosts of more than one architecture, what
/// a node's host has and what a machine needs of a worker. It is the gate
/// for what else must wait for one raise before the rules are released:
/// whatever joins it asks [`eighth`] as these do, and says so here.
pub const EIGHTH: u32 = 8;

/// Whether `state` applies changes by the eighth rules or newer: only then
/// does the cluster keep what a node's host has, what a machine needs, and
/// a disk's architecture, and place a machine only on a worker that covers
/// it.
pub fn eighth(state: &crate::state::State) -> bool {
    eighth_number(crate::rules_of(state))
}

/// [`eighth`] for a number of rules that no state holds yet.
pub fn eighth_number(rules: u32) -> bool {
    rules >= EIGHTH
}

/// The number of the ninth rules: a disk or a point pinned, kept whole on
/// every worker of its architecture.
pub const NINTH: u32 = 9;

/// Whether `state` applies changes by the ninth rules or newer: only then
/// can a disk or a point be pinned.
pub fn ninth(state: &crate::state::State) -> bool {
    ninth_number(crate::rules_of(state))
}

/// [`ninth`] for a number of rules that no state holds yet.
pub fn ninth_number(rules: u32) -> bool {
    rules >= NINTH
}

/// The number of the tenth rules: a disk not written to since it was last
/// frozen is not frozen again, a frozen layer that holds nothing is in no
/// chain, and a disk made from an image is ready only over the layer the
/// image has.
pub const TENTH: u32 = 10;

/// Whether `state` applies changes by the tenth rules or newer.
pub fn tenth(state: &crate::state::State) -> bool {
    tenth_number(crate::rules_of(state))
}

/// [`tenth`] for a number of rules that no state holds yet.
pub fn tenth_number(rules: u32) -> bool {
    rules >= TENTH
}

/// The number of the eleventh rules: what the record does at the change
/// that control did only before proposing (a disk a worker still holds, a
/// point's own disks and its secrets, the bounds on sign-ins and pairings),
/// and what the record keeps that it kept nowhere (a certificate's pair
/// shown); what the raise to them puts right is said of each thing itself
/// and never stops, starts or changes a machine that runs. Every piece of
/// them asks [`eleventh`] at the change and keeps the way of the tenth below.
pub const ELEVENTH: u32 = 11;

/// Whether `state` applies changes by the eleventh rules or newer.
pub fn eleventh(state: &crate::state::State) -> bool {
    eleventh_number(crate::rules_of(state))
}

/// [`eleventh`] for a number of rules that no state holds yet.
pub fn eleventh_number(rules: u32) -> bool {
    rules >= ELEVENTH
}

/// The number of the twelfth rules: a worker's word that its local store
/// lost a disk's newest writes is taken, marks the disk lost and lets it go,
/// and a lost disk is never a block, a copy's source or part of a capture.
/// The raise to them repairs nothing.
pub const TWELFTH: u32 = 12;

/// Whether `state` applies changes by the twelfth rules or newer.
pub fn twelfth(state: &crate::state::State) -> bool {
    twelfth_number(crate::rules_of(state))
}

/// [`twelfth`] for a number of rules that no state holds yet.
pub fn twelfth_number(rules: u32) -> bool {
    rules >= TWELFTH
}

/// The number of the thirteenth rules: a worker's word that a machine's run
/// ended before the worker saw it end, said before it starts the machine
/// again, fails every point of the machine not yet taken, and changes
/// neither its phase nor its wanted phase. A machine that waits because no
/// worker can take it says, in its waiting, which workers are short and of
/// what (`apply::short_of_whom`, from the reckoning a refusal's figures come
/// from), and a drain says the same of a machine it cannot move. On a worker
/// that puts no memory away, placement gives a machine its own memory and
/// every layer of memory under it, a layer several machines there have under
/// them once (`apply::place`). A disk in doubt is put to no new use
/// ([`DOUBT_HELD`]): no machine is made with it, it is plugged into none, and
/// no machine that has it is captured. The raise to them repairs nothing, and
/// moves, stops or touches nothing already placed: a machine over a disk in
/// doubt runs on.
pub const THIRTEENTH: u32 = 13;

/// Whether `state` applies changes by the thirteenth rules or newer.
pub fn thirteenth(state: &crate::state::State) -> bool {
    thirteenth_number(crate::rules_of(state))
}

/// [`thirteenth`] for a number of rules that no state holds yet.
pub fn thirteenth_number(rules: u32) -> bool {
    rules >= THIRTEENTH
}

/// The number of the rules from which a disk in doubt is put to no new use:
/// no machine is made with it, nor from a point that is doubtful or one of
/// whose disks is; it is plugged into none; and no machine that has it is
/// captured; as a copy and a start were refused from the fifth. A machine
/// that has such a disk already is not touched: it runs on, moves, and is
/// hibernated and woken as before, so that the raise takes no running
/// machine away.
pub const DOUBT_HELD: u32 = THIRTEENTH;

/// Whether `state` applies changes by the [`DOUBT_HELD`] rules or newer.
pub fn doubt_held(state: &crate::state::State) -> bool {
    doubt_held_number(crate::rules_of(state))
}

/// [`doubt_held`] for a number of rules that no state holds yet.
pub fn doubt_held_number(rules: u32) -> bool {
    rules >= DOUBT_HELD
}

/// The number of the fourteenth rules: a draining worker is drained only
/// once no machine is on it, it holds no disk it has not let go, and no
/// machine that moved from it is still on its way; a disk it said lost does
/// not hold its drain, since it can never let such a disk go; a worker that
/// is dead is drained once no machine is on it, as before. A worker that still holds a
/// disk does not leave, and is told which disks; a dead one leaves, and the
/// disks it held are said lost by it and stay held by it, never nobody's. A
/// node that leaves holds no address, nor again whatever it says: the
/// hosts' records are made again without it, a gateway on it names no
/// holder, and another node's configuration may name it; until one does, a
/// certificate of a host on it is not renewed over HTTP. A pinned point
/// that carries another keeps that one's memory and state
/// (`apply::pin::layers_of`). A pin standing at the raise grows by them with
/// no room asked, since room is judged only at a pin change: where it does
/// not fit it shows as waiting and short, and the next pin change to that
/// worker counts the larger set and may be refused NoRoomToPin, until a
/// caller unpins or frees room. At the raise, addresses held by a node that
/// is no member are held by none: one that left before it, or one that never
/// joined (a known control node keeps what it holds), and such a node's DNS
/// listener goes; the zones' name servers, the hosts' records and the
/// gateways on them are made again. The raise refuses nothing, and repairs
/// nothing else: a worker drained before it stays drained. From them too
/// an ingress node opens each API connection it copies to a control node
/// with a header naming its caller, vouched for with the node key, which a
/// control node of an older build could not read. A certificate keeps the
/// values its proving over DNS put in place, and the end of its proving or
/// its removal takes from the records only the values no other certificate
/// keeps: two certificates proven at once under one name (a name and the
/// wildcard under it) each leave the other's, and the record goes with the
/// last value.
pub const FOURTEENTH: u32 = 14;

/// Whether `state` applies changes by the fourteenth rules or newer.
pub fn fourteenth(state: &crate::state::State) -> bool {
    fourteenth_number(crate::rules_of(state))
}

/// [`fourteenth`] for a number of rules that no state holds yet.
pub fn fourteenth_number(rules: u32) -> bool {
    rules >= FOURTEENTH
}

/// The fifteenth rules: placement counts the memory a point captured of a
/// hibernated machine carries under the machine made from it. The change
/// that leaves a draining worker with no machine on it and nothing held back
/// drains it, whatever its kind: a machine carried on elsewhere from a point,
/// a start or a wake that ends an arrival from it; not the next change that
/// happens to settle drains. And a start given up ends the arrival it was,
/// so a draining worker does not wait for someone to start, wake or stop
/// that machine. The cluster keeps the build of a node that is no member
/// only as a control node says it of itself: a member's build agreed after
/// it left keeps nothing. And the raise to them does not count the build
/// kept of a name that is neither a member nor a control node (one its
/// leader's configuration names, or a voter of the cluster's raft), and
/// forgets it and the rules it said, and what that name held.
pub const FIFTEENTH: u32 = 15;

/// Whether `state` applies changes by the fifteenth rules or newer.
pub fn fifteenth(state: &crate::state::State) -> bool {
    fifteenth_number(crate::rules_of(state))
}

/// [`fifteenth`] for a number of rules that no state holds yet.
pub fn fifteenth_number(rules: u32) -> bool {
    rules >= FIFTEENTH
}

/// Whether a node whose build said `applies` can apply `rules`: one that
/// said nothing cannot.
pub fn can(applies: Option<Applies>, rules: u32) -> bool {
    applies.is_some_and(|applies| applies.from <= rules && rules <= applies.to)
}

/// What every node has said its build applies, by name, as the state has
/// it: each control node that has said its build, and each member, which
/// holds a raise back while it is down as one that has said nothing does.
/// The leader judges a raise by it, and every node judges the raise again by
/// it as it applies it, so that the two can never disagree. With `controls`,
/// the control nodes a leader's configuration names, a build kept of a name
/// that is neither a member nor one of them is not counted ([`left_behind`]).
fn said(state: &State, controls: Option<&[String]>) -> Vec<(String, Option<Applies>)> {
    let members = state.table::<Members>().in_order().filter_map(|member| {
        let name = String::from(member_name(member)?);
        let alive = member.health() == proto::Health::Alive;
        Some((name, member.applies.filter(|_| alive)))
    });
    let applies = state.table::<ControlApplies>();
    state
        .table::<ControlBuilds>()
        .in_order()
        .filter(|known| controls.is_none_or(|controls| !left(state, controls, &known.node)))
        .map(|known| {
            (
                known.node.clone(),
                applies.get(&known.node).map(|said| *said.applies()),
            )
        })
        .chain(members)
        .collect()
}

/// Whether the record keeps the build of `node` though it is neither a
/// member nor one of `controls`: a member whose build was told after it
/// left, below the fifteenth rules.
fn left(state: &State, controls: &[String], node: &String) -> bool {
    state.table::<Members>().get(node).is_none() && !controls.contains(node)
}

/// The control nodes a leader judges and names a raise by: those its
/// configuration names, `configured`, and every node whose build the record
/// keeps as a control node's and that is a voter of the cluster's raft,
/// `voters` (their ids, [`crate::raft::voters`]). A control node one
/// configuration names before another's does, and which runs, is so never
/// taken for a build left behind: its build is counted, and kept.
pub fn controls_at_the_raise(
    state: &State,
    configured: &[String],
    voters: &std::collections::BTreeSet<u64>,
) -> Vec<String> {
    let mut controls = configured.to_vec();
    for known in state.table::<ControlBuilds>().in_order() {
        let id = crate::raft::id(&crate::NodeName::from(known.node.clone()));
        if voters.contains(&id) && !controls.contains(&known.node) {
            controls.push(known.node.clone());
        }
    }
    controls
}

/// The builds the record keeps of names that are neither members nor one of
/// `controls`, the control nodes a leader's configuration names: by name,
/// with the build. The raise to the fifteenth rules does not count them, and
/// forgets them.
pub fn left_behind(state: &State, controls: &[String]) -> Vec<(String, String)> {
    state
        .table::<ControlBuilds>()
        .in_order()
        .filter(|known| left(state, controls, &known.node))
        .map(|known| (known.node.clone(), known.build.clone()))
        .collect()
}

/// What every node has said, with each configured control node that has not
/// said its build yet, as one that has said nothing. Counted as `counted`
/// says, as [`said`] counts.
fn said_by_all(
    state: &State,
    controls: &[String],
    counted: Option<&[String]>,
) -> Vec<(String, Option<Applies>)> {
    let mut nodes = said(state, counted);
    for name in controls {
        if !nodes.iter().any(|(known, _)| known == name) {
            nodes.push((name.clone(), None));
        }
    }
    nodes
}

/// The newest rules some node's build applies, when they are newer than the
/// agreed ones and some node holds a raise to them back: none when no node
/// applies newer rules, or every node can follow. `controls` are the control
/// nodes the configuration names. A raise to the fifteenth rules or newer
/// does not count a build that [`left_behind`] names.
pub fn raise(state: &State, controls: &[String]) -> Option<Raise> {
    let newest = |nodes: &[(String, Option<Applies>)]| {
        nodes
            .iter()
            .filter_map(|(_, applies)| applies.map(|applies| applies.to))
            .max()
    };
    let without = said_by_all(state, controls, Some(controls));
    let nodes = match newest(&without) {
        Some(to) if fifteenth_number(to) => without,
        _ => said_by_all(state, controls, None),
    };
    let to = newest(&nodes)?;
    if to <= crate::rules_of(state) {
        return None;
    }
    let waits_for: Vec<Waiting> = nodes
        .into_iter()
        .filter(|(_, applies)| !can(*applies, to))
        .map(|(node, applies)| Waiting { node, applies })
        .collect();
    (!waits_for.is_empty()).then_some(Raise { to, waits_for })
}

/// The newest rules every node can apply, when they are newer than the
/// agreed ones: what the leader raises the cluster's rules to. It asks what
/// every node applies as the raise's own apply judges it (`all_can`), and
/// more: every control node the configuration names must have said it, so
/// that the leader never proposes a raise the apply would refuse, nor one
/// past a control node that has not said its build yet. Never past what
/// this build applies, whatever the nodes said: a leader does not propose
/// rules it would be held at. A raise to the fifteenth rules or newer is
/// judged without the builds [`left_behind`] names, as its apply judges it.
pub fn raisable(state: &State, controls: &[String]) -> Option<u32> {
    let judged = |counted: Option<&[String]>| {
        let agreed = crate::rules_of(state);
        let nodes = said_by_all(state, controls, counted);
        let newest = nodes
            .iter()
            .map(|(_, applies)| applies.map(|applies| applies.to))
            .min()??
            .min(crate::APPLIES.to);
        (newest > agreed
            && nodes.iter().all(|(_, applies)| can(*applies, newest))
            && all_can_raising(state, newest, counted))
        .then_some(newest)
    };
    judged(Some(controls))
        .filter(|to| fifteenth_number(*to))
        .or_else(|| judged(None))
}

/// Whether every node the state knows can apply `rules`, judged from the
/// state alone, as each node does when it applies a raise and as the leader
/// does before it proposes one.
pub fn all_can(state: &State, rules: u32) -> bool {
    all_can_raising(state, rules, None)
}

/// [`all_can`] for a raise that names `controls`, the control nodes its
/// leader's configuration names: a raise to the fifteenth rules or newer
/// does not count a build that [`left_behind`] names.
pub fn all_can_raising(state: &State, rules: u32, controls: Option<&[String]>) -> bool {
    let counted = controls.filter(|_| fifteenth_number(rules));
    said(state, counted)
        .iter()
        .all(|(_, applies)| can(*applies, rules))
}

pub mod fifth;

#[cfg(test)]
mod tests;

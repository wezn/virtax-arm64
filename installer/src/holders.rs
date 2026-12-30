//! From rules 14 only a member or a control node holds an address. At the
//! raise into them, an address held by a node that is neither, one that left
//! or one that never joined, is held by none. Before a run that would bring
//! that raise changes any host, it names every such node with what it
//! holds, live or not, and goes on only with the operator's word for each.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use virtax_cluster::proto::{Control, Member, Range};

use crate::control_api::member_name_and_kind;

/// The rules from which only a member or a control node holds an address.
pub(crate) const ONLY_MEMBERS_HOLD: u32 = 14;

/// The operator's word, on `up`'s command line, that a node named here is to
/// hold nothing from [`ONLY_MEMBERS_HOLD`]: the one place it is named.
pub(crate) const LET_GO: &str = "let-go";

/// Whether a release that applies `applies` brings a cluster on `agreed`
/// into [`ONLY_MEMBERS_HOLD`]: it can apply them, and the cluster is not on
/// them yet.
pub(crate) fn raises_into(applies: Option<crate::failure::Applies>, agreed: Option<u32>) -> bool {
    applies.is_some_and(|applies| applies.to >= ONLY_MEMBERS_HOLD)
        && agreed.is_some_and(|agreed| agreed < ONLY_MEMBERS_HOLD)
}

/// Every node that holds an address of a range and is neither a member nor
/// a control node, live or not, with the addresses it holds in the order the
/// ranges say them: what the raise into [`ONLY_MEMBERS_HOLD`] frees.
pub(crate) fn holders_no_member(
    ranges: &[Range],
    members: &[Member],
    controls: &[Control],
) -> BTreeMap<String, Vec<String>> {
    let known = |node: &str| {
        members
            .iter()
            .any(|member| member_name_and_kind(member).is_some_and(|(name, _)| name == node))
            || controls.iter().any(|control| control.name == node)
    };
    let mut holders: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for range in ranges {
        for held in range.held.iter().filter(|held| !known(&held.by)) {
            holders
                .entry(held.by.clone())
                .or_default()
                .push(held.address.clone());
        }
    }
    holders
}

/// What the run says of `holders`, given the operator's word for the nodes
/// in `let_go`: the warnings it goes on with when every one is let go, or
/// the refusal, every holder not let go named with what to do, when one is
/// not. A word for a node that holds nothing here is refused too, so that a
/// name mistyped is never taken for a word given.
pub(crate) fn judged(
    holders: &BTreeMap<String, Vec<String>>,
    let_go: &[String],
    version: &str,
) -> Result<Vec<String>> {
    let unheld: Vec<&String> = let_go
        .iter()
        .filter(|node| !holders.contains_key(node.as_str()))
        .collect();
    if !unheld.is_empty() {
        let named: Vec<String> = unheld
            .iter()
            .map(|node| format!("--{LET_GO} {node}"))
            .collect();
        bail!(
            "preflight refused the rollout before any node was changed:\n  {} names no node that holds an address and is not a member; nothing is let go of a node this run does not name",
            listed(&named)
        );
    }
    let why = format!(
        "From rules {ONLY_MEMBERS_HOLD}, which {version} raises the cluster to, only a member or a control node holds an address. The leader does not raise while such a node is still heard from, and at the raise what such a node held is held by none."
    );
    let refused: Vec<String> = holders
        .iter()
        .filter(|(node, _)| !let_go.iter().any(|given| given == *node))
        .map(|(node, addresses)| {
            format!(
                "{node}, which holds {} and is not a member: join it first, or give --{LET_GO} {node} to have its addresses held by none from rules {ONLY_MEMBERS_HOLD}",
                listed(addresses)
            )
        })
        .collect();
    if !refused.is_empty() {
        bail!(
            "preflight refused the rollout before any node was changed:\n  {}\n  {why}",
            refused.join("\n  ")
        );
    }
    Ok(holders
        .iter()
        .map(|(node, addresses)| {
            format!(
                "{node}, which holds {} and is not a member: its addresses are held by none from rules {ONLY_MEMBERS_HOLD}, as --{LET_GO} {node} says",
                listed(addresses)
            )
        })
        .collect())
}

/// `items` as a sentence lists them: `a`, `a and b`, `a, b and c`.
fn listed(items: &[impl AsRef<str>]) -> String {
    match items {
        [] => String::new(),
        [one] => one.as_ref().to_owned(),
        [first @ .., last] => format!(
            "{} and {}",
            first
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>()
                .join(", "),
            last.as_ref()
        ),
    }
}

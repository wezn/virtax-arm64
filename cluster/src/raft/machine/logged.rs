//! The generated log the machine's tests are fed: the changes of the
//! cluster's rules-four test (copies, captures and taken points, each
//! crossed or not), as entries of one leader's term.

use openraft::entry::RaftEntry;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;

use super::*;
use crate::apply::apply_to;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

/// The changes of the generated log, in order.
pub(super) fn generated() -> Vec<proto::Change> {
    let bytes = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/rules-four/log"),
    )
    .expect("the generated log");
    let mut rest = bytes.as_slice();
    let mut changes = Vec::new();
    while !rest.is_empty() {
        changes.push(proto::Change::decode_length_delimited(&mut rest).expect("a change"));
    }
    changes
}

/// The change that raises the cluster's rules to `to`.
pub(super) fn raise(to: u32) -> proto::Change {
    proto::Change {
        change: Some(Kind::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to,
            judged: Vec::new(),
        })),
    }
}

/// `changes` as entries, the first at index 1.
pub(super) fn entries(changes: &[proto::Change]) -> Vec<EntryOf<Types>> {
    changes
        .iter()
        .enumerate()
        .map(|(at, change)| {
            EntryOf::<Types>::new_normal(
                id(at as u64 + 1),
                Proposal {
                    from: String::from("ctl-0"),
                    change: change.encode_to_vec(),
                    trace: None,
                },
            )
        })
        .collect()
}

/// What `changes` come to, applied in order to a new cluster's state.
pub(super) fn applied(changes: &[proto::Change]) -> State {
    let mut state = State::default();
    for change in changes {
        apply_to(&mut state, change.clone());
    }
    state
}

use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;

use super::*;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;

fn id(index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index)
}

fn joined(index: u64) -> EntryOf<Types> {
    let change = proto::Change {
        change: Some(Kind::Join(proto::JoinNode {
            name: format!("w{index}"),
            at: format!("10.0.0.{index}"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    };
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("ctl-0"),
            change: change.encode_to_vec(),
            trace: None,
        },
    )
}

async fn applied(log: &mut Log, machine: &mut Machine, from: u64, to: u64) {
    log.append((from..=to).map(joined), IOFlushed::noop())
        .await
        .expect("appended");
    log.save_committed(Some(id(to))).await.expect("committed");
    let entries = (from..=to).map(|index| Ok((joined(index), None)));
    machine
        .apply(tokio_stream::iter(entries))
        .await
        .expect("applied");
}

fn names(state: &State) -> Vec<String> {
    let mut names: Vec<String> = state
        .table::<crate::state::Members>()
        .in_order()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            proto::learner::Kind::Worker(worker) => Some(worker.name.clone()),
            proto::learner::Kind::Ingress(_) => None,
        })
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn the_published_state_is_the_new_one_and_a_reader_of_the_old_one_reads_it_whole() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open_raised(&directory.path().join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    applied(&mut log, &mut machine, 1, 3).await;
    let held = machine.shared().current();
    let before = held.state.as_ref().clone();
    applied(&mut log, &mut machine, 4, 6).await;
    applied(&mut log, &mut machine, 7, 9).await;
    let now = machine.shared().current();
    assert_eq!(now.at, Position(9));
    assert!(*now.state == *machine.kept.state);
    assert_eq!(names(&now.state).len(), 9);
    assert_eq!(held.at, Position(3));
    assert!(*held.state == before, "the old state is read whole");
    assert_eq!(names(&held.state), ["w1", "w2", "w3"]);
}

#[test]
fn replaced_states_are_dropped_off_the_path_that_replaced_them() {
    let dropper = Dropper::start();
    let replaced = Arc::new(State::default());
    dropper.hand(Arc::clone(&replaced));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Arc::strong_count(&replaced) > 1 {
        assert!(
            Instant::now() < deadline,
            "the dropper drops what it is handed"
        );
        std::thread::yield_now();
    }
}

#[test]
fn a_dropper_that_falls_behind_holds_no_more_than_its_bound() {
    let (hand, waiting) = mpsc::sync_channel(DROPPING_AT_MOST);
    let dropper = Dropper(Some(hand));
    let replaced: Vec<Arc<State>> = (0..DROPPING_AT_MOST + 3)
        .map(|_| Arc::new(State::default()))
        .collect();
    for state in &replaced {
        dropper.hand(Arc::clone(state));
    }
    let held = replaced
        .iter()
        .filter(|state| Arc::strong_count(state) > 1)
        .count();
    assert_eq!(held, DROPPING_AT_MOST);
    drop(waiting);
}

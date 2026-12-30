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

fn entry(index: u64, change: Vec<u8>) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        id(index),
        Proposal {
            from: String::from("ctl-0"),
            change,
            trace: None,
        },
    )
}

fn joined(index: u64) -> EntryOf<Types> {
    entry(
        index,
        proto::Change {
            change: Some(Kind::Join(proto::JoinNode {
                name: format!("w{index}"),
                at: format!("10.0.0.{index}"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(proto::Applies { from: 5, to: 6 }),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        }
        .encode_to_vec(),
    )
}

fn raised(index: u64, to: u32) -> EntryOf<Types> {
    entry(
        index,
        proto::Change {
            change: Some(Kind::RaiseRules(proto::RaiseRules {
                controls: Vec::new(),
                to,
                judged: Vec::new(),
            })),
        }
        .encode_to_vec(),
    )
}

fn told(index: u64, node: &str) -> EntryOf<Types> {
    entry(
        index,
        proto::Change {
            change: Some(Kind::Built(proto::Built {
                node: String::from(node),
                build: String::from("b"),
                applies: Some(proto::Applies { from: 5, to: 6 }),
                size: None,
                of_itself: false,
            })),
        }
        .encode_to_vec(),
    )
}

/// A change of a kind no build knows yet: field 999 of the change's oneof.
fn unknown(index: u64) -> EntryOf<Types> {
    let mut bytes = Vec::new();
    prost::encoding::encode_key(999, prost::encoding::WireType::Varint, &mut bytes);
    prost::encoding::encode_varint(1, &mut bytes);
    entry(index, bytes)
}

fn names(state: &State) -> Vec<String> {
    state
        .table::<crate::state::Members>()
        .in_order()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            proto::learner::Kind::Worker(worker) => Some(worker.name.clone()),
            proto::learner::Kind::Ingress(_) => None,
        })
        .collect()
}

const FIRST: proto::Applies = proto::Applies { from: 5, to: 5 };
const NEWER: proto::Applies = proto::Applies { from: 5, to: 6 };

async fn written(log: &mut Log, entries: Vec<EntryOf<Types>>) {
    let last = entries.last().map(|entry| entry.log_id).expect("entries");
    log.append(entries, IOFlushed::noop())
        .await
        .expect("appended");
    log.save_committed(Some(last)).await.expect("committed");
}

#[tokio::test]
async fn a_node_whose_build_cannot_follow_a_raise_applies_nothing_from_it_on_and_catches_up_with_a_build_that_can()
 {
    let directory = tempfile::tempdir().expect("a directory");
    let state = directory.path().join("state.sqlite");
    let entries = || vec![joined(1), told(2, "w1"), raised(3, 6), joined(4)];
    {
        let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
        let mut machine = Machine::open_raised_applying(&state, &mut log, FIRST)
            .await
            .expect("the state opens");
        written(&mut log, entries()).await;
        machine
            .apply(tokio_stream::iter(
                entries().into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied, as far as it can");
        assert_eq!(
            names(&machine.kept.state),
            ["w1"],
            "nothing from the raise on"
        );
        assert_eq!(crate::rules_of(&machine.kept.state), 5);
        assert!(
            machine
                .shared()
                .held()
                .is_some_and(|why| why.contains("rules 6"))
        );
        assert_eq!(machine.shared().current().at, Position(2));
        assert!(
            machine.kept_at.load(Ordering::Acquire) <= 3,
            "the log is kept from the raise on"
        );
    }
    {
        let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
        let machine = Machine::open_raised_applying(&state, &mut log, FIRST)
            .await
            .expect("the state opens");
        assert_eq!(
            names(&machine.kept.state),
            ["w1"],
            "started again on the same build, it is held at the same change"
        );
        assert!(machine.shared().held().is_some());
    }
    {
        let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
        let machine = Machine::open_raised_applying(&state, &mut log, NEWER)
            .await
            .expect("the state opens");
        assert_eq!(
            names(&machine.kept.state),
            ["w1", "w4"],
            "a build that can catches up from where it stopped"
        );
        assert_eq!(crate::rules_of(&machine.kept.state), 6);
        assert_eq!(machine.shared().held(), None);
    }
    {
        let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
        let machine = Machine::open_raised_applying(&state, &mut log, FIRST)
            .await
            .expect("the state opens");
        assert!(
            machine
                .shared()
                .held()
                .is_some_and(|why| why.contains("rules 6")),
            "an older build again is held from the start: the state is at rules it cannot apply"
        );
    }
}

#[tokio::test]
async fn a_change_of_a_kind_the_build_does_not_know_holds_the_node_at_it() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine =
        Machine::open_raised_applying(&directory.path().join("state.sqlite"), &mut log, FIRST)
            .await
            .expect("the state opens");
    let entries = || vec![joined(1), unknown(2), joined(3)];
    written(&mut log, entries()).await;
    machine
        .apply(tokio_stream::iter(
            entries().into_iter().map(|entry| Ok((entry, None))),
        ))
        .await
        .expect("applied, as far as it can");
    assert_eq!(names(&machine.kept.state), ["w1"]);
    assert!(
        machine
            .shared()
            .held()
            .is_some_and(|why| why.contains("does not know"))
    );
}

#[tokio::test]
async fn a_control_node_whose_build_cannot_apply_the_agreed_rules_takes_no_part() {
    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().join("ctl-0");
    std::fs::create_dir_all(&keep).expect("its keep");
    let mut newer = State::default();
    crate::rules::fifth::raised(&mut newer);
    newer.set_rules(crate::APPLIES.to + 1);
    drop(
        Keeper::fill(
            &store_place(&keep.join("state.sqlite")),
            &KeptAt::default(),
            &newer,
        )
        .expect("kept as a newer build left it"),
    );
    let common: crate::Common = toml::from_str(
        "controls = [{ name = \"ctl-0\", at = \"127.0.0.1\" }]\nkek = \"kek\"\nnode_key = \"node\"",
    )
    .expect("the configuration reads");
    let control = common.controls[0].clone();
    match crate::Cluster::start(crate::Node::Control(control), common, &keep).await {
        Err(crate::Unstarted::Held(why)) => assert!(
            why.contains(&format!("rules {}", crate::APPLIES.to + 1)),
            "{why}"
        ),
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => panic!("a control node of an older build started on rules it cannot apply"),
    }
}

fn snapshot_at(index: u64, rules: u32) -> (SnapshotMetaOf<Types>, Snapshot) {
    let mut state = crate::state::State::from(proto::State {
        rules,
        ..Default::default()
    });
    let Ok(_) = state.put::<crate::state::Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from("w9"),
                ..Default::default()
            })),
        }),
        ..Default::default()
    });
    (
        SnapshotMetaOf::<Types> {
            last_log_id: Some(id(index)),
            last_membership: StoredMembershipOf::<Types>::default(),
        },
        Snapshot::Version(Arc::new(state)),
    )
}

#[tokio::test]
async fn a_snapshot_a_held_node_cannot_follow_is_set_aside_told_as_applied_and_installed_by_a_build_that_can()
 {
    let directory = tempfile::tempdir().expect("a directory");
    let state = directory.path().join("state.sqlite");
    let log = || Log::open(&directory.path().join("log")).expect("the log opens");
    {
        let mut log = log();
        let mut machine = Machine::open_raised_applying(&state, &mut log, FIRST)
            .await
            .expect("the state opens");
        written(&mut log, vec![joined(1)]).await;
        machine
            .apply(tokio_stream::iter([Ok((joined(1), None))]))
            .await
            .expect("applied");
        let (meta, bytes) = snapshot_at(10, 6);
        machine
            .install_snapshot(&meta, bytes)
            .await
            .expect("a snapshot it cannot follow is taken, set aside");
        assert!(
            machine
                .shared()
                .held()
                .is_some_and(|why| why.contains("rules 6"))
        );
        assert_eq!(
            names(&machine.kept.state),
            ["w1"],
            "its own state stays as it was"
        );
        let (applied, _) = machine.applied_state().await.expect("applied state");
        assert_eq!(
            applied,
            Some(id(10)),
            "told as applied up to the snapshot, so that the log purged up to it is never missed"
        );
    }
    {
        let mut log = log();
        let mut machine = Machine::open_raised_applying(&state, &mut log, FIRST)
            .await
            .expect("the held build starts again");
        assert!(machine.shared().held().is_some());
        assert_eq!(names(&machine.kept.state), ["w1"]);
        let (applied, _) = machine.applied_state().await.expect("applied state");
        assert_eq!(
            applied,
            Some(id(10)),
            "still told as applied up to the snapshot"
        );
    }
    {
        let mut log = log();
        let mut machine = Machine::open_raised_applying(&state, &mut log, NEWER)
            .await
            .expect("a build that can follow starts");
        assert_eq!(machine.shared().held(), None);
        assert_eq!(
            names(&machine.kept.state),
            ["w9"],
            "the snapshot set aside is installed"
        );
        assert_eq!(crate::rules_of(&machine.kept.state), 6);
        let (applied, _) = machine.applied_state().await.expect("applied state");
        assert_eq!(applied, Some(id(10)));
    }
    {
        let mut log = log();
        let machine = Machine::open_raised_applying(&state, &mut log, NEWER)
            .await
            .expect("and starts again");
        assert_eq!(
            names(&machine.kept.state),
            ["w9"],
            "kept as installed, nothing set aside any more"
        );
        assert!(machine.set_aside.is_none());
    }
}

#[tokio::test]
async fn a_wait_for_a_change_this_node_will_never_show_ends_with_what_holds_it_up() {
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine =
        Machine::open_raised_applying(&directory.path().join("state.sqlite"), &mut log, FIRST)
            .await
            .expect("the state opens");
    let repository = crate::Repository::new(Some(machine.shared()), "w1");
    let waiting = tokio::spawn(async move { repository.reached(Position(3)).await });
    let entries = || vec![joined(1), raised(2, 6), joined(3)];
    written(&mut log, entries()).await;
    machine
        .apply(tokio_stream::iter(
            entries().into_iter().map(|entry| Ok((entry, None))),
        ))
        .await
        .expect("applied, as far as it can");
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("the wait ends")
        .expect("the waiting task");
    assert!(
        matches!(&ended, Err(crate::Held(why)) if why.contains("rules 6")),
        "{ended:?}"
    );
    let again = crate::Repository::new(Some(machine.shared()), "w1");
    assert!(
        again.reached(Position(1)).await.is_ok(),
        "what it does show is reached"
    );
    assert!(
        again.reached(Position(2)).await.is_err(),
        "a wait begun while held ends at once"
    );
}

/// What openraft does to a node it sends a snapshot: the state machine takes
/// it, then the log is purged up to it. A real raft node must start again on
/// that keep, held up on the build that could not follow, and caught up on
/// one that can.
#[tokio::test]
async fn a_raft_node_whose_snapshot_was_set_aside_and_its_log_purged_starts_again() {
    use openraft::storage::RaftLogStorage;

    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().join("w1");
    std::fs::create_dir_all(&keep).expect("its keep");
    {
        let mut log = Log::open(&keep.join("log")).expect("the log opens");
        let mut machine =
            Machine::open_raised_applying(&keep.join("state.sqlite"), &mut log, FIRST)
                .await
                .expect("the state opens");
        let entries = |last: u64| {
            std::iter::once(EntryOf::<Types>::new_blank(id(0)))
                .chain((1..=last).map(joined))
                .collect::<Vec<_>>()
        };
        written(&mut log, entries(10)).await;
        machine
            .apply(tokio_stream::iter(
                entries(5).into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied up to 5: the snapshot at 10 comes from ahead of it");
        let (meta, bytes) = snapshot_at(10, 6);
        machine
            .install_snapshot(&meta, bytes)
            .await
            .expect("set aside");
        log.purge(id(10))
            .await
            .expect("the log purged up to the snapshot");
    }
    let name = crate::node::NodeName::from(String::from("w1"));
    let network = || {
        super::super::Network::new(
            crate::proof::NodeProof::new(None).expect("a key a call can carry"),
        )
    };
    let (raft, shared) = super::super::start_applying(&name, &keep, network(), FIRST)
        .await
        .expect("a raft node on the build that could not follow starts again");
    assert!(shared.held().is_some_and(|why| why.contains("rules 6")));
    raft.shutdown().await.expect("it stops");
    drop(raft);
    let (raft, shared) = super::super::start_applying(&name, &keep, network(), NEWER)
        .await
        .expect("a raft node on a build that can follow starts");
    assert_eq!(shared.held(), None);
    assert_eq!(
        names(&shared.current().state),
        ["w9"],
        "it holds the snapshot's state"
    );
    raft.shutdown().await.expect("it stops");
}

#[tokio::test]
async fn a_replay_refuses_a_log_purged_past_the_kept_state_and_replays_from_the_store() {
    use openraft::storage::RaftLogStorage;

    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().join("copy");
    std::fs::create_dir_all(&keep).expect("the copy");
    {
        let mut log = Log::open(&keep.join("log")).expect("the log opens");
        let mut machine =
            Machine::open_raised_applying(&keep.join("state.sqlite"), &mut log, FIRST)
                .await
                .expect("the state opens");
        let entries = |last: u64| (1..=last).map(joined).collect::<Vec<_>>();
        written(&mut log, entries(6)).await;
        machine
            .apply(tokio_stream::iter(
                entries(3).into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied up to 3");
        machine.keep().expect("kept at 3");
        machine
            .apply(tokio_stream::iter(
                entries(5)[3..]
                    .iter()
                    .cloned()
                    .map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied up to 5");
        machine.keep().expect("kept at 5");
    }
    let super::super::Replayed {
        from, at, state, ..
    } = super::super::replay(&keep, None)
        .await
        .expect("a whole log replays");
    assert_eq!(
        from,
        Some(5),
        "it starts from the store, where it was last kept"
    );
    assert_eq!(at, 6);
    assert_eq!(names(&state), ["w1", "w2", "w3", "w4", "w5", "w6"]);
    {
        let mut log = Log::open(&keep.join("log")).expect("the log opens");
        written(&mut log, (7..=12).map(joined).collect()).await;
    }
    let broken = directory.path().join("broken");
    std::fs::create_dir_all(&broken).expect("another copy");
    {
        let mut log = Log::open(&broken.join("log")).expect("the log opens");
        let mut machine =
            Machine::open_raised_applying(&broken.join("state.sqlite"), &mut log, FIRST)
                .await
                .expect("the state opens");
        written(&mut log, (1..=12).map(joined).collect()).await;
        machine
            .apply(tokio_stream::iter(
                (1..=3).map(|index| Ok((joined(index), None))),
            ))
            .await
            .expect("applied up to 3");
        machine.keep().expect("kept at 3");
    }
    {
        let mut log = Log::open(&broken.join("log")).expect("the log opens");
        log.kept().store(100, Ordering::Release);
        log.purge(id(8))
            .await
            .expect("purged past the kept state, as only a broken copy can be");
    }
    let refused = super::super::replay(&broken, None).await;
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("past the kept state")),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_replay_of_a_copy_with_a_snapshot_set_aside_says_it_starts_from_that_snapshot() {
    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().to_path_buf();
    {
        let mut log = Log::open(&keep.join("log")).expect("the log opens");
        let mut machine =
            Machine::open_raised_applying(&keep.join("state.sqlite"), &mut log, FIRST)
                .await
                .expect("the state opens");
        written(&mut log, vec![joined(1)]).await;
        machine
            .apply(tokio_stream::iter([Ok((joined(1), None))]))
            .await
            .expect("applied");
        machine.keep().expect("kept at 1");
        let (meta, bytes) = snapshot_at(10, 6);
        machine
            .install_snapshot(&meta, bytes)
            .await
            .expect("set aside by a build that cannot follow it");
        assert!(machine.set_aside.is_some());
        written(&mut log, (11..=12).map(joined).collect()).await;
    }
    let super::super::Replayed {
        from, at, state, ..
    } = super::super::replay_applying(&keep, None, NEWER)
        .await
        .expect("a build that can follow the snapshot replays from it");
    assert_eq!(from, Some(10), "where open started, not the store at 1");
    assert_eq!(at, 12);
    assert_eq!(
        names(&state),
        ["w11", "w12", "w9"],
        "every kind stands in the order of its keys"
    );
}

/// What `start_applying` says of `keep` when it does not start, and the
/// files of `keep` before and after: a keep a node refuses is left as it
/// was, its log not even made.
async fn refused_and_left(keep: &std::path::Path) -> String {
    let before = files(keep);
    let name = crate::node::NodeName::from(String::from("w1"));
    let network = super::super::Network::new(
        crate::proof::NodeProof::new(None).expect("a key a call can carry"),
    );
    let refused = match super::super::start_applying(&name, keep, network, FIRST).await {
        Err(super::super::Unstarted::State(why)) => why.to_string(),
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => panic!("a node started on a keep it cannot read"),
    };
    assert_eq!(files(keep), before, "the keep is left as it was");
    assert!(!keep.join("log").exists(), "no log is made");
    refused
}

fn files(keep: &std::path::Path) -> Vec<(std::path::PathBuf, u64)> {
    let mut found = Vec::new();
    let mut under = vec![keep.to_path_buf()];
    while let Some(directory) = under.pop() {
        for entry in std::fs::read_dir(&directory).expect("read") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                under.push(path);
            } else {
                let size = std::fs::metadata(&path).expect("its size").len();
                found.push((path, size));
            }
        }
    }
    found.sort();
    found
}

#[tokio::test]
async fn a_keep_of_state_sqlite_alone_is_refused_in_words_and_left_as_it_was() {
    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().join("w1");
    std::fs::create_dir_all(&keep).expect("its keep");
    std::fs::write(keep.join("state.sqlite"), b"a whole copy").expect("written");
    let refused = refused_and_left(&keep).await;
    assert!(refused.contains("rules older than 5"), "{refused}");
    assert!(refused.contains("lost its state.rows"), "{refused}");
    assert!(refused.contains("does not start"), "{refused}");
}

#[tokio::test]
async fn a_store_of_rows_with_no_position_is_refused_in_words_and_left_as_it_was() {
    let directory = tempfile::tempdir().expect("a directory");
    let keep = directory.path().join("w1");
    let place = store_place(&keep.join("state.sqlite"));
    drop(Keeper::open(&place).expect("made"));
    {
        let database = fjall::Database::builder(&place).open().expect("opens");
        database
            .keyspace("accounts", fjall::KeyspaceCreateOptions::default)
            .expect("a keyspace")
            .insert(b"k", b"v")
            .expect("written");
        database
            .persist(fjall::PersistMode::SyncAll)
            .expect("persisted");
    }
    let refused = refused_and_left(&keep).await;
    assert!(refused.contains("cannot be read"), "{refused}");
    assert!(refused.contains("does not start"), "{refused}");
}

/// A whole state written out with two accounts of one issuer at rules 6:
/// only bytes can say that, as no table holds it.
fn twice() -> Vec<u8> {
    let mut whole = State::from(proto::State {
        rules: 6,
        ..Default::default()
    })
    .encode();
    for credential in [1u8, 2] {
        prost::encoding::message::encode(
            24,
            &proto::AcmeAccount {
                issuer: String::from("le"),
                directory: String::from("https://x.example/d"),
                credentials: vec![credential],
            },
            &mut whole,
        );
    }
    whole
}

#[tokio::test]
async fn a_snapshot_set_aside_with_two_rows_of_one_key_is_not_opened_and_says_why() {
    let directory = tempfile::tempdir().expect("a directory");
    let at = directory.path().join("state.sqlite");
    {
        let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
        drop(
            Machine::open_raised_applying(&at, &mut log, FIRST)
                .await
                .expect("made"),
        );
    }
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: Some(id(10)),
        last_membership: StoredMembershipOf::<Types>::default(),
    };
    Keeper::open(&store_place(&at))
        .expect("opens")
        .set_aside(&serde_json::to_vec(&meta).expect("written"), &twice())
        .expect("set aside");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let Err(refused) = Machine::open_applying(&at, &mut log, FIRST).await else {
        panic!("opened");
    };
    let refused = refused.to_string();
    assert!(refused.contains("two rows of key"), "{refused}");
    assert!(refused.contains("a person must look at it"), "{refused}");
}

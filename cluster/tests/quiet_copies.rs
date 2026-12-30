//! A node applies agreed batches and brings its spare copies of the state up
//! to date by applying the same batches again: each line a change says is
//! logged once, by the first apply, and the process's level hint stays where
//! the node's logging set it. Alone in its binary, since both the subscriber
//! and the level hint are the process's.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf};
use openraft::vote::RaftLeaderId;
use prost::Message;
use tracing::level_filters::LevelFilter;
use virtax_cluster::proto::{self, change::Change as Kind};
use virtax_cluster::raft::{Log, Machine, Proposal, Types};

/// Counts the events logged, by their message, and says it wants DEBUG.
#[derive(Default)]
struct Counting(Arc<Mutex<BTreeMap<String, usize>>>);

struct Text(String);

impl tracing::field::Visit for Text {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Counting {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::DEBUG
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::DEBUG)
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        *self
            .0
            .lock()
            .expect("the counts are not poisoned")
            .entry(text.0)
            .or_default() += 1;
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

fn entry(index: u64, change: Kind) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), index),
        Proposal {
            from: String::from("ctl-0"),
            change: proto::Change {
                change: Some(change),
            }
            .encode_to_vec(),
            trace: None,
        },
    )
}

/// A worker's word that it took a point no machine hibernates for: applying
/// it says so in one line.
fn taken(index: u64) -> Kind {
    Kind::Reported(proto::Reported {
        reported: Some(proto::reported::Reported::Taken(proto::TakenHere {
            point: format!("m{index}.p"),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        })),
        ..Default::default()
    })
}

const TIED_TO_NOTHING: &str = "a hidden point is tied to no hibernating machine";
const BROUGHT_UP: &str = "a copy of the state is brought up to date";

#[tokio::test(flavor = "current_thread")]
async fn a_batch_applied_with_spare_copies_logs_each_line_once_and_leaves_the_level_hint() {
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    tracing::subscriber::set_global_default(Counting(Arc::clone(&counts)))
        .expect("the test's subscriber is the process's");
    let hint = LevelFilter::current();
    assert_eq!(hint, LevelFilter::DEBUG);
    let directory = tempfile::tempdir().expect("a directory");
    let mut log = Log::open(&directory.path().join("log")).expect("the log opens");
    let mut machine = Machine::open(&directory.path().join("state.sqlite"), &mut log)
        .await
        .expect("the state opens");
    const BATCHES: u64 = 12;
    for batch in 0..BATCHES {
        let mut entries = Vec::new();
        if batch == 0 {
            entries.push(entry(
                1,
                Kind::RaiseRules(proto::RaiseRules {
                    controls: Vec::new(),
                    to: virtax_cluster::APPLIES.to,
                    judged: Vec::new(),
                }),
            ));
        }
        entries.push(entry(batch + 2, taken(batch)));
        let last = entries.last().map(|entry| entry.log_id).expect("entries");
        log.append(entries.clone(), IOFlushed::noop())
            .await
            .expect("appended");
        log.save_committed(Some(last)).await.expect("committed");
        machine
            .apply(tokio_stream::iter(
                entries.into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
            .expect("applied");
    }
    let counts = counts.lock().expect("the counts are not poisoned").clone();
    let said = |message: &str| counts.get(message).copied().unwrap_or(0);
    assert!(
        said(BROUGHT_UP) > 0,
        "spare copies were brought up to date: {counts:?}"
    );
    assert_eq!(
        said(TIED_TO_NOTHING),
        usize::try_from(BATCHES).unwrap(),
        "each change's line is logged once, not again for each copy: {counts:?}"
    );
    assert_eq!(
        LevelFilter::current(),
        hint,
        "the level hint stays where the node's logging set it"
    );
}

//! A line of applying a change that a node first reaches while it applies
//! its own pending changes to a view, where nothing is logged, is logged all
//! the same when the agreed change reaches it: the silenced view does not
//! leave the line taken for one nobody wants. Alone in its binary, since the
//! subscriber and what each callsite is wanted for are the process's, and
//! with no node running that registers anything first.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tracing::level_filters::LevelFilter;
use virtax_cluster::apply::{Outcome, apply_to as apply};
use virtax_cluster::proto::{self, Change, change::Change as Kind, reported::Reported};
use virtax_cluster::{Cluster, Common, Node};
const FREE_NAMED: &str = "a whole or kept report names a place the cluster has as free: it is sealed for the layer, and the report frees nothing";

/// Counts the events logged at INFO and above, by their message.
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
        *metadata.level() <= tracing::Level::INFO
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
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

fn layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

fn reported(reported: Reported, by: &str) -> Kind {
    Kind::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        ..Default::default()
    })
}

/// The whole of d1's base layer, naming a place the cluster has as free.
fn misfit(by: &str) -> Kind {
    Kind::Reported(proto::Reported {
        reported: Some(Reported::Whole(layer("d1-base"))),
        by: String::from(by),
        made_of: Some(proto::Places {
            places: vec![proto::SegmentAt {
                on: String::from("pool"),
                at: 99 << 26,
            }],
        }),
        ..Default::default()
    })
}

fn change(change: Kind) -> Change {
    Change {
        change: Some(change),
    }
}

/// Rules 4, disk d1, and a place granted to its base layer.
fn before() -> Vec<Kind> {
    vec![
        Kind::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 4,
            judged: Vec::new(),
        }),
        Kind::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
        }),
        reported(
            Reported::Granted(proto::reported::Granted {
                runs: Vec::new(),
                granted: Some(proto::Segment {
                    on: String::from("pool"),
                    at: 7 << 26,
                    r#use: None,
                }),
                to: Some(layer("d1-base")),
                by: String::from("ctl-0"),
                also: Vec::new(),
            }),
            "",
        ),
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn a_line_first_reached_in_a_view_is_logged_when_the_agreed_change_reaches_it() {
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    tracing::subscriber::set_global_default(Counting(Arc::clone(&counts)))
        .expect("the test's subscriber is the process's");
    let said = |message: &str| {
        counts
            .lock()
            .expect("the counts are not poisoned")
            .get(message)
            .copied()
            .unwrap_or(0)
    };
    let common: Common = toml::from_str(
        "controls = [{ name = \"ctl-0\", at = \"127.0.0.1\" }]\nkek = \"kek\"\nnode_key = \"node\"",
    )
    .expect("the configuration reads");
    let node =
        Cluster::new(Node::Control(common.controls[0].clone()), common).expect("the node is made");
    for pending in before() {
        node.repository().register(change(pending));
    }
    node.repository().register(change(misfit("")));
    node.repository().merged();
    assert_eq!(said(FREE_NAMED), 0, "a view logs nothing");

    let mut agreed = virtax_cluster::state::State::default();
    for one in before() {
        let applied = apply(&mut agreed, change(one));
        assert!(matches!(applied, Outcome::Done(_)), "{applied:?}");
    }
    let applied = apply(&mut agreed, change(misfit("ctl-0")));
    assert!(matches!(applied, Outcome::Done(_)), "{applied:?}");
    assert_eq!(
        said(FREE_NAMED),
        1,
        "the agreed apply logs the line the view reached first"
    );
}

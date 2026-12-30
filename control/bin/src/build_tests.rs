use std::time::{Duration, Instant, SystemTime};

use super::{Watch, Watched, looked, looked_after};

const AFTER: Duration = Duration::from_secs(3600);

struct Leader {
    watched: Option<Watched>,
    began: Instant,
    wall: SystemTime,
    raised: bool,
}

impl Leader {
    fn new() -> Self {
        Self {
            watched: None,
            began: Instant::now(),
            wall: SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000),
            raised: false,
        }
    }

    /// One look, `at` seconds into the test.
    fn look(&mut self, at: u64, leading: bool, to: Option<u32>, after: Duration) -> bool {
        let (watched, now) = looked(
            self.watched,
            leading,
            to,
            self.began + Duration::from_secs(at),
            self.wall + Duration::from_secs(at),
            after,
        );
        self.watched = watched;
        self.raised |= now;
        now
    }
}

#[test]
fn rules_all_nodes_could_apply_for_less_than_the_time_are_not_raised() {
    let mut leader = Leader::new();
    for at in (0..3600).step_by(60) {
        assert!(
            !leader.look(at, true, Some(2), AFTER),
            "raised after {at} s"
        );
    }
    assert!(!leader.raised);
}

#[test]
fn rules_all_nodes_could_apply_for_the_whole_time_are_raised() {
    let mut leader = Leader::new();
    assert!(!leader.look(0, true, Some(2), AFTER));
    assert!(!leader.look(3599, true, Some(2), AFTER));
    assert!(leader.look(3600, true, Some(2), AFTER));
}

#[test]
fn a_node_that_says_it_applies_less_in_between_starts_the_time_again() {
    let mut leader = Leader::new();
    leader.look(0, true, Some(2), AFTER);
    leader.look(3000, true, None, AFTER);
    assert!(!leader.look(3001, true, Some(2), AFTER));
    assert!(
        !leader.look(3600, true, Some(2), AFTER),
        "the hour counts from when all could again"
    );
    assert!(leader.look(3001 + 3600, true, Some(2), AFTER));
}

#[test]
fn newer_rules_all_can_apply_start_the_time_again() {
    let mut leader = Leader::new();
    leader.look(0, true, Some(2), AFTER);
    assert!(!leader.look(3600, true, Some(3), AFTER));
    assert!(leader.look(7200, true, Some(3), AFTER));
}

#[test]
fn a_control_node_that_becomes_the_leader_starts_the_time_again() {
    let mut leader = Leader::new();
    leader.look(0, false, Some(2), AFTER);
    leader.look(3000, false, Some(2), AFTER);
    assert!(!leader.look(3001, true, Some(2), AFTER));
    assert!(
        !leader.look(3600, true, Some(2), AFTER),
        "it did not watch before it led"
    );
    assert!(leader.look(3001 + 3600, true, Some(2), AFTER));
}

#[test]
fn a_leader_that_stops_leading_for_a_while_starts_the_time_again() {
    let mut leader = Leader::new();
    leader.look(0, true, Some(2), AFTER);
    leader.look(1800, false, Some(2), AFTER);
    assert!(!leader.look(3600, true, Some(2), AFTER));
    assert!(leader.look(7200, true, Some(2), AFTER));
}

#[test]
fn with_no_time_given_to_wait_the_rules_are_raised_at_once() {
    let mut leader = Leader::new();
    assert!(leader.look(0, true, Some(2), Duration::ZERO));
}

#[test]
fn the_leader_answers_the_due_time_it_keeps_starting_its_watch_when_it_watches_nothing_yet() {
    let watch = Watch::default();
    let mut leader = Leader::new();
    let mut said = Vec::new();
    let asked = leader.began + Duration::from_millis(5);
    let answered = watch.due_or_begin(2, AFTER, asked, leader.wall, |to, due| {
        said.push((to, due));
    });
    assert_eq!(
        answered,
        leader.wall + AFTER,
        "asked before its first look, the leader starts its watch then"
    );
    leader.watched = *watch.0.lock().unwrap();
    leader.look(1, true, Some(2), AFTER);
    assert_eq!(
        leader.watched.map(|watched| watched.wall + AFTER),
        Some(answered),
        "its first look keeps the watch the answer began: the time does not move"
    );
    *watch.0.lock().unwrap() = leader.watched;
    let again = watch.due_or_begin(
        2,
        AFTER,
        leader.began + Duration::from_secs(2),
        leader.wall + Duration::from_secs(2),
        |to, due| said.push((to, due)),
    );
    assert_eq!(again, answered, "asked again, the same time");
    assert_eq!(
        said,
        [(2, answered), (2, answered)],
        "and so another control node is told"
    );
    let other = watch.due_or_begin(
        3,
        AFTER,
        leader.began + Duration::from_secs(3),
        leader.wall + Duration::from_secs(3),
        |_, _| {},
    );
    assert_eq!(
        other,
        leader.wall + Duration::from_secs(3) + AFTER,
        "newer rules all can apply start the time again"
    );
}

#[test]
fn a_watch_a_question_began_after_the_look_read_is_kept_by_that_look() {
    let watch = Watch::default();
    let leader = Leader::new();
    let read = leader.began;
    let asked = leader.began + Duration::from_millis(3);
    let answered = watch.due_or_begin(2, AFTER, asked, leader.wall, |_, _| {});
    let begun = *watch.0.lock().unwrap();
    let (kept, now) = looked_after(
        begun,
        read,
        true,
        None,
        leader.began + Duration::from_millis(5),
        leader.wall,
        AFTER,
    );
    assert_eq!(
        (kept, now),
        (begun, false),
        "a reading taken before the question cannot clear the watch it began"
    );
    let (next, _) = looked_after(
        kept,
        leader.began + Duration::from_secs(1),
        true,
        Some(2),
        leader.began + Duration::from_secs(1),
        leader.wall + Duration::from_secs(1),
        AFTER,
    );
    assert_eq!(
        next.map(|next| next.wall + AFTER),
        Some(answered),
        "and the next look keeps it"
    );
    let (cleared, _) = looked_after(
        next,
        leader.began + Duration::from_secs(2),
        true,
        None,
        leader.began + Duration::from_secs(2),
        leader.wall + Duration::from_secs(2),
        AFTER,
    );
    assert_eq!(cleared, None, "a reading newer than the watch judges it");
}

/// Counts the lines that say the leader watches newer rules.
struct Begun(std::sync::Arc<std::sync::atomic::AtomicUsize>);

struct Said(bool);

impl tracing::field::Visit for Said {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}").starts_with("every node can apply newer rules");
        }
    }
}

impl tracing::Subscriber for Begun {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut said = Said(false);
        event.record(&mut said);
        if said.0 {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Whether the test `name` runs here: it does in a process of its own, run
/// again here alone. A line's callsite is given its interest once for the
/// process, by the first thread to reach it; the tests beside this one
/// reach the same lines with no subscriber, and one of them can leave the
/// line counted here as of interest to none while this test runs.
fn in_a_process_of_its_own(name: &str) -> bool {
    if std::env::var_os("VIRTAX_TEST_ALONE").is_some() {
        return true;
    }
    let status = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([name, "--exact", "--test-threads=1"])
        .env("VIRTAX_TEST_ALONE", "1")
        .status()
        .expect("the test in a process of its own");
    assert!(status.success(), "{name} failed in a process of its own");
    false
}

#[test]
fn a_watch_a_question_begins_is_said_once_as_one_the_look_begins_is() {
    if !in_a_process_of_its_own(
        "build::tests::a_watch_a_question_begins_is_said_once_as_one_the_look_begins_is",
    ) {
        return;
    }
    let begun = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let watch = Watch::default();
    let leader = Leader::new();
    let count = || begun.load(std::sync::atomic::Ordering::SeqCst);
    tracing::subscriber::with_default(Begun(std::sync::Arc::clone(&begun)), || {
        watch.due_or_begin(2, AFTER, leader.began, leader.wall, |_, _| {});
        assert_eq!(count(), 1, "the question that begins the watch says so");
        watch.due_or_begin(
            2,
            AFTER,
            leader.began + Duration::from_secs(1),
            leader.wall,
            |_, _| {},
        );
        assert_eq!(count(), 1, "one that finds it begun says nothing");
        watch.due_or_begin(
            3,
            AFTER,
            leader.began + Duration::from_secs(2),
            leader.wall,
            |_, _| {},
        );
        assert_eq!(count(), 2, "newer rules begin it again, and say so");
    });
}

/// A state at `rules` in which "ingress-7" holds 203.0.113.9 and is no
/// member, "ingress-0" holds 203.0.113.1 and is one, and "ctl-0", a control
/// node the cluster knows, holds 203.0.113.2.
fn holding(rules: u32) -> virtax_cluster::state::State {
    use virtax_cluster::proto;
    let mut state = virtax_cluster::state::State::from(proto::State {
        rules,
        ..Default::default()
    });
    let held = |address: &str, by: &str| proto::range::Held {
        address: String::from(address),
        by: String::from(by),
    };
    let Ok(_) = state.put::<virtax_cluster::state::Ranges>(proto::Range {
        name: String::from("web"),
        r#use: proto::RangeUse::Hosts as i32,
        blocks: vec![String::from("203.0.113.0/28")],
        held: vec![
            held("203.0.113.1", "ingress-0"),
            held("203.0.113.2", "ctl-0"),
            held("203.0.113.9", "ingress-7"),
        ],
        only: Vec::new(),
    });
    let Ok(_) = state.put::<virtax_cluster::state::Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Ingress(proto::Ingress {
                name: String::from("ingress-0"),
                at: String::from("10.0.0.1"),
            })),
        }),
        ..Default::default()
    });
    let Ok(_) =
        state.put::<virtax_cluster::state::ControlBuilds>(virtax_cluster::state::ControlBuild {
            node: String::from("ctl-0"),
            build: String::from("build"),
            ..Default::default()
        });
    state
}

/// The leader does not raise into the fourteenth rules while a node that
/// holds an address, and is neither a member nor a known control node, said
/// `here` within the window; one not heard within it does not hold the raise
/// back, nor does any holder a raise that stays below the fourteenth.
#[test]
fn a_raise_into_the_fourteenth_waits_while_a_live_node_that_is_no_member_holds_an_address() {
    let now = Instant::now();
    let within = Duration::from_secs(60);
    let state = holding(13);
    let seen = |ago: u64| {
        ["ingress-0", "ctl-0", "ingress-7"]
            .into_iter()
            .map(|node| (String::from(node), now - Duration::from_secs(ago)))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let live = super::live_holders(&state, &seen(5), now, within);
    assert_eq!(
        live,
        std::collections::BTreeMap::from([(
            String::from("ingress-7"),
            vec![String::from("203.0.113.9")]
        )]),
        "only the one that is no member"
    );
    assert_eq!(super::raise_to(&state, Some(14), &live), None, "held back");
    assert_eq!(
        super::raise_to(&holding(12), Some(13), &live),
        Some(13),
        "a raise below the fourteenth is not held back"
    );
    let silent = super::live_holders(&state, &seen(120), now, within);
    assert!(silent.is_empty(), "{silent:?}");
    assert_eq!(
        super::raise_to(&state, Some(14), &silent),
        Some(14),
        "a silent holder does not hold the raise back: the raise frees it"
    );
    assert_eq!(
        super::raise_to(&holding(14), Some(15), &live),
        Some(15),
        "past the fourteenth, nothing is freed by a raise"
    );
    assert_eq!(
        super::raise_to(&holding(12), Some(15), &live),
        None,
        "a raise from below the fourteenth to past it is held back too"
    );
    let mut listening = holding(13);
    let Ok(_) =
        listening.put::<virtax_cluster::state::Listeners>(virtax_cluster::proto::Listener {
            node: String::from("ingress-8"),
            dns: Some(virtax_cluster::proto::Dns {
                address: String::from("198.51.100.53"),
                name: String::from("ns1.example.org"),
            }),
        });
    let heard_both = [("ingress-7", now), ("ingress-8", now)]
        .into_iter()
        .map(|(node, at)| (String::from(node), at))
        .collect::<std::collections::BTreeMap<_, _>>();
    let live_listener = super::live_holders(&listening, &heard_both, now, within);
    assert_eq!(
        live_listener.get("ingress-8"),
        Some(&vec![String::from("198.51.100.53")]),
        "a node that answers DNS at an address no range has holds it too"
    );
    assert_eq!(super::raise_to(&listening, Some(14), &live_listener), None);
    assert_eq!(
        super::holders_no_member(&state),
        std::collections::BTreeMap::from([(
            String::from("ingress-7"),
            vec![String::from("203.0.113.9")]
        )]),
        "what the raise frees, heard of late or not"
    );
}

/// The leader's look at a raise into the fourteenth rules: with no time to
/// wait asked, a leader that has just begun to watch does not raise until it
/// has heard every node for the window; a live node that is no member and
/// holds an address holds the raise back, and the watch begins again once it
/// holds none.
#[test]
fn a_raise_into_the_fourteenth_waits_to_hear_every_node_and_starts_again_once_held() {
    let begun = Instant::now();
    let wall = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let at = |seconds: u64| {
        (
            begun + Duration::from_secs(seconds),
            wall + Duration::from_secs(seconds),
        )
    };
    let heard = super::heard_within(Duration::from_secs(10));
    assert_eq!(
        heard,
        Duration::from_secs(30),
        "never less than three reports"
    );
    let state = holding(13);
    let none = std::collections::BTreeMap::new();
    let live = std::collections::BTreeMap::from([(
        String::from("ingress-7"),
        vec![String::from("203.0.113.9")],
    )]);
    let look = |before, now: (Instant, SystemTime), holders| {
        super::look(
            before,
            now.0,
            true,
            &state,
            Some(14),
            holders,
            now,
            Duration::ZERO,
            heard,
        )
    };
    let (watched, raised) = look(None, at(0), &none);
    assert_eq!(
        raised, None,
        "a leader that has just begun to watch has heard no one yet"
    );
    let (watched, raised) = look(watched, at(29), &none);
    assert_eq!(raised, None);
    let (held, raised) = look(watched, at(31), &live);
    assert_eq!((held, raised), (None, None), "a live holder holds it back");
    let (watched, raised) = look(held, at(40), &none);
    assert_eq!(raised, None, "the watch begins again once none holds");
    assert_eq!(watched.map(|watched| watched.since), Some(at(40).0));
    let (_, raised) = look(watched, at(71), &none);
    assert_eq!(raised, Some(14));
    let below = holding(12);
    let (_, raised) = super::look(
        None,
        at(0).0,
        true,
        &below,
        Some(13),
        &live,
        at(0),
        Duration::ZERO,
        heard,
    );
    assert_eq!(
        raised,
        Some(13),
        "a raise below the fourteenth waits as before"
    );
}

/// The leader names a build the record keeps as a control node's under a
/// name that is no member and no control node it is configured with, and
/// only such a one: a configured control node's row is no phantom, nor is a
/// member's name, whatever rows it has.
#[test]
fn a_build_kept_for_a_name_that_is_no_member_and_no_control_node_is_a_phantom() {
    use virtax_cluster::proto;
    let mut state = virtax_cluster::state::State::default();
    let Ok(_) = state.put::<virtax_cluster::state::Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Ingress(proto::Ingress {
                name: String::from("ingress-0"),
                at: String::from("10.0.0.1"),
            })),
        }),
        ..Default::default()
    });
    for (node, build) in [("ctl-0", "b15"), ("ingress-0", "b14"), ("ingress-1", "b13")] {
        let Ok(_) = state.put::<virtax_cluster::state::ControlBuilds>(
            virtax_cluster::state::ControlBuild {
                node: String::from(node),
                build: String::from(build),
                ..Default::default()
            },
        );
    }
    assert_eq!(
        super::phantoms(&state, &[String::from("ctl-0")]),
        std::collections::BTreeMap::from([(String::from("ingress-1"), String::from("b13"))])
    );
}

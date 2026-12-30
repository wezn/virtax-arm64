use std::path::Path;

use super::*;
use crate::apply::{Outcome, apply_to};
use crate::proto::{self, change::Change};
use crate::state::members::with_members;

fn raise(to: u32) -> proto::Change {
    proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to,
            judged: Vec::new(),
        })),
    }
}

fn worker(name: &str, applies: proto::Applies) -> proto::Member {
    let mut member = proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from(name),
                ..Default::default()
            })),
        }),
        applies: Some(applies),
        ..Default::default()
    };
    member.set_health(proto::Health::Alive);
    member
}

/// A cluster at `rules` of one control node and two workers, every one of
/// which has said its build applies `applies`.
fn cluster(rules: u32, applies: proto::Applies) -> State {
    let mut state = with_members(
        proto::State {
            rules,
            ..Default::default()
        },
        [worker("w1", applies), worker("w2", applies)],
    );
    let _ = state.put::<crate::state::ControlBuilds>(crate::state::ControlBuild::new(
        String::from("ctl-0"),
        String::from("b"),
    ));
    let _ = state.put::<crate::state::ControlApplies>(crate::state::ControlApplied::new(
        String::from("ctl-0"),
        applies,
    ));
    state
}

const FIFTH: proto::Applies = proto::Applies { from: 1, to: 5 };

/// What a build of the fourth rules, the build before the flip, applies.
const FOURTH: proto::Applies = proto::Applies { from: 1, to: 4 };

#[test]
fn the_fifth_rules_are_asked_by_one_predicate() {
    for (rules, fifth) in [(0, false), (1, false), (4, false), (5, true), (6, true)] {
        let state = crate::state::State::from(proto::State {
            rules,
            ..Default::default()
        });
        assert_eq!(super::super::fifth(&state), fifth, "rules {rules}");
    }
}

/// The one raise to the fifth rules this build makes: a new cluster's, from
/// no rules named.
#[test]
fn the_raise_to_the_fifth_rules_by_its_change_does_what_the_tests_raise_does() {
    {
        let rules = 0;
        let mut by_change = cluster(rules, FIFTH);
        let mut by_test = by_change.clone();
        let outcome = apply_to(&mut by_change, raise(RULES));
        assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
        raised(&mut by_test);
        assert!(crate::rules::fifth(&by_change));
        assert!(by_change == by_test, "from rules {rules}");
    }
}

/// A record that every node applies the fifth rules (left, say, by builds
/// rolled back since) does not make a leader of this build propose them:
/// it proposes no rules past its own, and so is never held at its own
/// proposal.
#[test]
fn a_leader_proposes_no_rules_its_own_build_does_not_apply() {
    let controls = [String::from("ctl-0")];
    {
        let rules = crate::APPLIES.to;
        let past = proto::Applies {
            from: 1,
            to: crate::APPLIES.to + 1,
        };
        let state = cluster(rules, past);
        assert_eq!(
            crate::rules::raisable(&state, &controls),
            (rules < crate::APPLIES.to).then_some(crate::APPLIES.to),
            "agreed {rules}, every node said it applies rules past this build's"
        );
    }
}

#[test]
fn the_tests_raise_never_lowers_the_rules() {
    let mut state = cluster(7, FIFTH);
    raised(&mut state);
    assert_eq!(state.rules(), 7);
}

const COMPARED: [&str; 16] = [
    ">=5", ">4", "==5", "!=5", "<5", "<=4", "5<=", "4<", "5==", "5!=", "5>", "4>=", "5=>", "5..",
    "..5", "..=4",
];

const OPERATORS: [&str; 6] = [">=", "<=", "==", "!=", ">", "<"];

/// The constants that are compared on lines that name rules and that stand
/// for no number of the fifth rules: the compact rules, what this build
/// applies, and the most rules of a machine's network.
const OTHER_RULES: [&str; 3] = ["COMPACT_RULES", "APPLIES", "MOST_RULES"];

/// Whether `line` compares
/// something with a constant (an upper-case name, a path's last part) that
/// is none of [`OTHER_RULES`]: a number of rules hidden behind a name.
fn compared_with_a_constant(line: &str) -> bool {
    let named = |side: &str, after: bool| -> bool {
        let name: String = match after {
            true => side
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == ':')
                .collect(),
            false => side
                .chars()
                .rev()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == ':')
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect(),
        };
        let last = name.rsplit("::").next().unwrap_or_default();
        last.len() > 1
            && last.starts_with(|c: char| c.is_ascii_uppercase())
            && last
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
            && !OTHER_RULES.contains(&last)
    };
    OPERATORS.iter().any(|operator| {
        line.match_indices(operator).any(|(at, _)| {
            let before = line[..at].trim_end();
            let after = line[at + operator.len()..].trim_start();
            let joined = line[..at].ends_with(['<', '>', '=', '!', '-'])
                || line[at + operator.len()..].starts_with(['<', '>', '='])
                || operator.len() == 1 && after.starts_with('=');
            !joined && (named(after, true) || named(before, false))
        })
    })
}

/// The name a `let` binds on `line`, if it binds one name.
fn bound(line: &str) -> Option<String> {
    let rest = line.trim_start().strip_prefix("let ")?;
    let rest = rest.strip_prefix("mut ").unwrap_or(rest);
    let name: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    (!name.is_empty() && name != "_").then_some(name)
}

/// Whether `line` reads the agreed rules whole: `rules_of(..)`, or a
/// `rules` field read as it is (not indexed, not walked).
fn agreed_rules(line: &str) -> bool {
    line.contains("rules_of(")
        || line.match_indices(".rules").any(|(at, _)| {
            !line[at + ".rules".len()..]
                .starts_with(|c: char| c.is_ascii_alphanumeric() || "_[.(".contains(c))
        })
}

/// Whether `lower` holds `name` as a word of its own.
fn word_in(lower: &str, name: &str) -> bool {
    lower
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|word| word == name)
}

/// The lines of `text` that compare rules with the fifth: whitespace taken
/// out, a line naming rules beside one of [`COMPARED`], beside a
/// comparison with a constant ([`compared_with_a_constant`]) (`RULES + 1`
/// among them), or naming
/// the fifth rules' own number, `fifth::RULES`. A name a `let` binds from
/// a line naming rules names rules on the lines after it, and an arm of a
/// `match` on rules (`5 =>`, `5..`) is read as naming rules. Comment lines
/// are not read.
fn compared_with_the_fifth(text: &str) -> Vec<String> {
    let mut bindings: Vec<String> = Vec::new();
    let mut depth: i64 = 0;
    let mut matched: Option<i64> = None;
    let mut found = Vec::new();
    for line in text.lines() {
        if line.trim_start().starts_with("//") {
            continue;
        }
        let squeezed: String = line.chars().filter(|c| !c.is_whitespace()).collect();
        let lower = squeezed.to_lowercase();
        let spaced = line.to_lowercase();
        let names_rules =
            lower.contains("rules") || bindings.iter().any(|name| word_in(&spaced, name));
        let by_number = COMPARED.iter().any(|compared| {
            lower.match_indices(compared).any(|(at, _)| {
                let after = lower[at + compared.len()..].chars().next();
                let before = lower[..at].chars().next_back();
                !after.is_some_and(|c| c.is_ascii_digit())
                    && !before.is_some_and(|c| c.is_ascii_digit())
            })
        });
        if squeezed.contains("fifth::RULES")
            || (names_rules || matched.is_some()) && (by_number || compared_with_a_constant(line))
        {
            found.push(line.trim().to_owned());
        }
        if let Some(name) = bound(line)
            && agreed_rules(line)
        {
            bindings.push(name.to_lowercase());
        }
        if names_rules && matched.is_none() && word_in(&spaced, "match") {
            matched = Some(depth);
        }
        depth += i64::try_from(line.matches('{').count()).unwrap_or(0)
            - i64::try_from(line.matches('}').count()).unwrap_or(0);
        if matched.is_some_and(|at| depth <= at) {
            matched = None;
        }
    }
    found
}

/// Product code and tests ask whether the fifth rules are agreed through
/// [`super::super::fifth`] alone; the rules module and this test are the
/// only places that compare rules with the fifth by number.
#[test]
fn no_code_but_the_predicate_compares_rules_with_the_fifth() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the workspace");
    let own = [
        Path::new("cluster/src/rules.rs"),
        Path::new("cluster/src/rules/fifth.rs"),
        Path::new("cluster/src/rules/fifth/tests.rs"),
    ];
    let allowed: [(&Path, &str); 1] = [(
        Path::new("cluster/src/raft/machine/held_tests.rs"),
        "a node started on rules one past what its build applies is held: it names those rules, not the fifth",
    )];
    let found: Vec<String> = crate::state::tests::sources(workspace)
        .iter()
        .filter_map(|file| {
            let relative = file.strip_prefix(workspace).expect("under it");
            if own.contains(&relative) || allowed.iter().any(|(path, _)| *path == relative) {
                return None;
            }
            let text = std::fs::read_to_string(file).expect("read");
            let lines = compared_with_the_fifth(&text);
            (!lines.is_empty()).then(|| format!("{}: {lines:?}", relative.display()))
        })
        .collect();
    assert!(
        found.is_empty(),
        "ask crate::rules::fifth(state) instead: {found:#?}"
    );
}

#[test]
fn a_comparison_of_rules_with_the_fifth_is_found_however_it_is_written() {
    for line in [
        "if crate::rules_of(state) >= 5 {",
        "if state.rules > 4 {",
        "let five = rules == 5;",
        "    5 <= virtax_cluster::rules_of(&state)",
        "match RULES_AGREED < 5 {",
        "if crate::rules_of(state) >= FIVE {",
        "let raised = state.rules >= crate::rules::fifth::RULES;",
        "if NEWEST_RULES <= rules_of(&state) {",
        "use crate::rules::fifth::RULES;",
        "if (5..).contains(&state.rules) {",
        "let newer = rules_of(state) >= RULES + 1;",
    ] {
        assert_eq!(compared_with_the_fifth(line).len(), 1, "not found: {line}");
    }
    for (text, line) in [
        (
            "match crate::rules_of(state) {\n    5 => true,\n    _ => false,\n}",
            "5 => true,",
        ),
        (
            "match state.rules {\n    5.. => keyed(),\n    _ => placed(),\n}",
            "5.. => keyed(),",
        ),
        (
            "let agreed = crate::rules_of(state);\nlet keyed = agreed >= 5;",
            "let keyed = agreed >= 5;",
        ),
    ] {
        assert_eq!(
            compared_with_the_fifth(text),
            [line],
            "not found in: {text}"
        );
    }
    for line in [
        "if crate::rules_of(state) >= 4 {",
        "// rules >= 5",
        "let rules = 15;",
        "rules >= 50",
        "rules > 45",
        "let at = changes.len() > 4;",
        "let compact = self.rules.load(Ordering::Acquire) >= super::entry::COMPACT_RULES;",
        "fn rules(state: &State) -> Vec<Rule> {",
        "let rules: Vec<u32> = RULES.to_vec();",
        "machine.kept.state.set_rules(crate::APPLIES.to + 1);",
        "let agreed = crate::rules_of(state);\nlet keyed = agreed >= 4;",
        "match kind {\n    5 => one(),\n    _ => other(),\n}\nlet older = rules_of(state) < 4;",
        "let rule = &egress.rules[at];\nif rule.first == 0 && rule.last == u16::MAX {",
        "match crate::rules_of(state) {\n    4 => old(),\n    _ => new(),\n}\nlet x = 5..9;",
    ] {
        assert_eq!(
            compared_with_the_fifth(line),
            Vec::<String>::new(),
            "{line}"
        );
    }
}

/// The lists and maps of the agreed state that are not held as tables:
/// each still stands in the rest in the order it was first put, and a
/// raise to the fifth rules would leave it there.
fn lists_in_the_rest() -> Vec<String> {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = protox::compile(
        ["virtax/cluster/cluster.proto"],
        [here.join("proto"), here.join("../machine/proto")],
    )
    .expect("the protocol compiles");
    let pool = prost_reflect::DescriptorPool::from_file_descriptor_set(files)
        .expect("the protocol's descriptors");
    let state = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the agreed state");
    state
        .fields()
        .filter(|field| field.is_list() || field.is_map())
        .map(|field| field.name().to_owned())
        .filter(|name| !crate::state::Tables::FIELDS.contains(&name.as_str()))
        .collect()
}

/// The fifth rules are offered only once every list and map of the agreed
/// state is held as a table, so that the raise puts every one in the order
/// of its keys; until then this names what is left.
#[test]
fn the_fifth_rules_are_offered_only_once_every_list_of_the_state_is_held() {
    let left = lists_in_the_rest();
    let mut listed: Vec<&str> = crate::proto::LISTS_IN_THE_REST.to_vec();
    let mut described: Vec<&str> = left.iter().map(String::as_str).collect();
    listed.sort_unstable();
    described.sort_unstable();
    assert_eq!(
        described, listed,
        "the protocol's list, which the flip's const assert reads, is the descriptor's"
    );
    assert!(
        crate::APPLIES.to < RULES || left.is_empty(),
        "a build offers the fifth rules while these stand in the rest: {left:?}"
    );
    assert!(left.is_empty(), "{left:?}");
}

/// A node whose build applies up to the fourth rules asks to join a
/// cluster at the fifth: it is not let in, and the refusal names what it
/// applies and the rules agreed.
#[test]
fn a_node_of_the_fourth_rules_cannot_join_a_cluster_at_the_fifth() {
    let mut state = cluster(RULES, FIFTH);
    let join = |applies: proto::Applies| proto::Change {
        change: Some(Change::Join(proto::JoinNode {
            name: String::from("w3"),
            at: String::from("10.0.0.3"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(applies),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    };
    let before = state.clone();
    let outcome = apply_to(&mut state, join(FOURTH));
    let Outcome::Refused(refusal) = outcome else {
        panic!("refused: {outcome:?}");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.CannotFollow");
    let detail = <proto::CannotFollow as prost::Message>::decode(refusal.detail.as_slice())
        .expect("a CannotFollow");
    assert_eq!(detail.agreed, RULES);
    assert_eq!(detail.applies, Some(FOURTH));
    assert!(state == before, "and nothing changed");
    assert!(matches!(
        apply_to(&mut state, join(FIFTH)),
        Outcome::Done(_)
    ));
}

fn making(disk: &str, digest: &str) -> proto::Making {
    proto::Making {
        disk: String::from(disk),
        digest: String::from(digest),
        ..Default::default()
    }
}

/// A cluster at the fifth rules whose members joined w1 and w2 then w0,
/// whose makings were made d-z then d-a (one digest) and whose accounts
/// were put b then a.
fn put_out_of_key_order() -> State {
    let mut state = cluster(RULES, FIFTH);
    for key in ["d-z", "d-a"] {
        let Ok(_) = state.put::<crate::state::Makings>(making(key, "sha256:aa"));
    }
    for issuer in ["https://b", "https://a"] {
        let Ok(_) = state.put::<crate::state::Accounts>(proto::AcmeAccount {
            issuer: String::from(issuer),
            ..Default::default()
        });
    }
    let Ok(_) = state.put::<crate::state::Members>(worker("w0", FIFTH));
    let _ = state.take_touched();
    state
}

fn keys_of<K: crate::state::Held>(state: &State) -> Vec<K::Key> {
    state.table::<K>().in_order().map(K::key).collect()
}

#[test]
fn the_raise_puts_every_table_in_key_order_but_those_whose_order_waits_for_a_carrier() {
    use crate::state::{Accounts, Makings, Members, Order};
    let mut state = put_out_of_key_order();
    let members = ["w1", "w2", "w0"];
    assert_eq!(keys_of::<Makings>(&state), ["d-a", "d-z"]);
    assert_eq!(keys_of::<Accounts>(&state), ["https://a", "https://b"]);
    assert_eq!(state.table::<Makings>().stands(), Order::Keys);
    assert!(!waits("members"));
    assert_eq!(state.table::<Members>().stands(), Order::Keys);
    assert_eq!(keys_of::<Members>(&state), ["w0", "w1", "w2"]);
    let taken: Vec<String> = state
        .taken_order::<Members>()
        .map(<Members as crate::state::Kind>::key)
        .collect();
    assert_eq!(
        taken, members,
        "the members keep the order they joined in beside them"
    );
    assert!(!waits("images"));
    assert_eq!(state.table::<crate::state::Images>().stands(), Order::Keys);
    let Ok(_) = state.put::<Makings>(making("d-0", "sha256:aa"));
    let Ok(_) = state.put::<Makings>(making("d-m", "sha256:bb"));
    assert_eq!(
        keys_of::<Makings>(&state),
        ["d-0", "d-a", "d-m", "d-z"],
        "a row put after the raise stands at its key"
    );
    let _ = state.delete::<Makings>(&String::from("d-a"));
    assert_eq!(keys_of::<Makings>(&state), ["d-0", "d-m", "d-z"]);
}

#[test]
fn a_state_at_the_fifth_rules_is_taken_in_and_written_in_key_order() {
    use crate::state::{Makings, Order};
    let state = put_out_of_key_order();
    let again = State::decode(&state.encode()).expect("it reads back");
    assert!(again == state, "read back as it was, order and all");
    assert_eq!(again.table::<Makings>().stands(), Order::Keys);
    assert_eq!(keys_of::<Makings>(&again), ["d-a", "d-z"]);
}

/// Which making of one image makes it once its maker's disk goes: the
/// first by disk.
#[test]
fn the_next_maker_of_an_image_is_the_first_disk_by_key_from_the_fifth_rules() {
    use crate::state::Makings;
    let next = |state: &State| -> Vec<String> {
        state
            .table::<Makings>()
            .of_digest("sha256:aa")
            .map(|making| making.disk.clone())
            .collect()
    };
    let state = put_out_of_key_order();
    assert_eq!(next(&state), ["d-a", "d-z"]);
}

/// The raise's steps and its key order happen once: a state already at the
/// fifth rules raised again is left as it is.
#[test]
fn a_raise_past_the_fifth_rules_changes_no_order() {
    use crate::state::Makings;
    let mut state = put_out_of_key_order();
    let raised_once = state.clone();
    super::raised_to(&mut state, RULES + 1);
    assert_eq!(state.rules(), RULES + 1);
    assert_eq!(keys_of::<Makings>(&state), keys_of::<Makings>(&raised_once));
}

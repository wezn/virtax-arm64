use openraft::entry::RaftEntry;
use openraft::type_config::alias::CommittedLeaderIdOf;
use openraft::vote::RaftLeaderId;

use super::*;
use crate::proto::{self, change::Change as Kind};
use crate::raft::Proposal;

#[derive(Clone, PartialEq, prost::Message)]
struct BuiltBefore {
    #[prost(string, tag = "1")]
    node: String,
    #[prost(string, tag = "2")]
    build: String,
    #[prost(message, optional, tag = "3")]
    applies: Option<proto::Applies>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ChangeBefore {
    #[prost(oneof = "KindBefore", tags = "106, 116, 117")]
    change: Option<KindBefore>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum KindBefore {
    #[prost(message, tag = "106")]
    Built(BuiltBefore),
    #[prost(message, tag = "116")]
    RaiseRules(proto::RaiseRules),
    #[prost(message, tag = "117")]
    BringBack(proto::BringBack),
}

#[derive(Clone, PartialEq, prost::Message)]
struct ChangeAfter {
    #[prost(message, optional, tag = "200")]
    unknown: Option<proto::Noted>,
}

fn bytes(change: Kind) -> Vec<u8> {
    proto::Change {
        change: Some(change),
    }
    .encode_to_vec()
}

fn entry(change: Vec<u8>) -> EntryOf<Types> {
    EntryOf::<Types>::new_normal(
        LogIdOf::<Types>::new(CommittedLeaderIdOf::<Types>::new(1, 7), 3),
        Proposal {
            from: String::from("ctl-0"),
            change,
            trace: None,
        },
    )
}

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

#[test]
fn the_build_before_reads_a_size_said_with_a_build_as_the_build_alone() {
    let applies = Some(proto::Applies { from: 5, to: 6 });
    let said = bytes(Kind::Built(proto::Built {
        node: String::from("ctl-0"),
        build: String::from("b"),
        applies,
        size: Some(proto::Sized {
            cpus: 8,
            memory_total: 32 << 30,
        }),
        of_itself: false,
    }));
    let read = ChangeBefore::decode(said.as_slice()).expect("it reads");
    assert_eq!(
        read.change,
        Some(KindBefore::Built(BuiltBefore {
            node: String::from("ctl-0"),
            build: String::from("b"),
            applies,
        }))
    );
}

#[test]
fn the_build_before_reads_the_changes_of_the_sixth_rules_as_none_it_knows_and_is_held() {
    let sixth = [
        bytes(Kind::Identify(proto::Identify { id: vec![1; 16] })),
        bytes(Kind::SetLicense(proto::SetLicense {
            text: Some(String::from("virtax-lic1_t")),
        })),
        bytes(Kind::SetLicense(proto::SetLicense { text: None })),
    ];
    for change in sixth {
        assert!(!change.is_empty());
        let read = ChangeBefore::decode(change.as_slice()).expect("it reads");
        assert_eq!(read.change, None, "no change it knows");
    }
    let unknown = ChangeAfter {
        unknown: Some(proto::Noted {}),
    }
    .encode_to_vec();
    assert_eq!(
        proto::Change::decode(unknown.as_slice())
            .expect("it reads")
            .change,
        None,
        "this build reads a change of a kind it does not know as the build before reads one of the sixth rules"
    );
    let held = unappliable(crate::APPLIES, &at(5), &entry(unknown));
    assert!(
        held.is_some_and(|why| why.contains("a change of a kind its build does not know")),
        "a node is held, and applies nothing more"
    );
}

#[test]
fn this_build_holds_no_node_on_a_change_of_the_sixth_rules() {
    for rules in [5, 6] {
        let change = bytes(Kind::Identify(proto::Identify { id: vec![1; 16] }));
        assert_eq!(
            unappliable(crate::APPLIES, &at(rules), &entry(change)),
            None
        );
    }
}

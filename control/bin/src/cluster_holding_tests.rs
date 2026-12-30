//! What Node and Nodes answer of a member: from the fourteenth rules a
//! draining worker says what it still holds.

use virtax_cluster::proto::{Learner, Member, Membership, Volume, Worker, learner};
use virtax_cluster::state::{Members, State, Volumes};

fn draining(rules: u32) -> State {
    let mut state = State::from(virtax_cluster::proto::State {
        rules,
        ..Default::default()
    });
    let mut member = Member {
        node: Some(Learner {
            kind: Some(learner::Kind::Worker(Worker {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
            })),
        }),
        ..Default::default()
    };
    member.set_membership(Membership::Draining);
    let Ok(_) = state.put::<Members>(member);
    let Ok(_) = state.put::<Volumes>(Volume {
        name: String::from("dsk-a"),
        held: Some(String::from("w1")),
        ..Default::default()
    });
    state
}

#[test]
fn from_the_fourteenth_rules_a_draining_worker_is_answered_with_what_it_still_holds() {
    for rules in [13, 14] {
        let state = draining(rules);
        let member = state
            .table::<Members>()
            .in_order()
            .next()
            .cloned()
            .expect("w1");
        let answered = super::answered(&state, Some(String::from("held")), member);
        assert_eq!(answered.held.as_deref(), Some("held"));
        match rules {
            13 => assert_eq!(answered.holding, None, "below the fourteenth, nothing"),
            _ => assert_eq!(
                answered.holding,
                Some(virtax_cluster::proto::Holding {
                    disks: vec![String::from("dsk-a")],
                    arriving: Vec::new(),
                }),
                "what its drain waits for"
            ),
        }
    }
}

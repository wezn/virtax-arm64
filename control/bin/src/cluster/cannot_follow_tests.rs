use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::{self, Applies, JoinNode, NodeKind, change::Change};
use virtax_cluster::state::State;

use super::cannot_follow;
use crate::failure;

#[test]
fn a_node_refused_for_its_build_is_told_so_under_the_one_name_applying_its_join_gives() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let applies = Applies { from: 1, to: 1 };
    let Outcome::Refused(applied) = apply_to(
        &mut state,
        proto::Change {
            change: Some(Change::Join(JoinNode {
                name: "w1".to_owned(),
                at: "10.0.0.9".to_owned(),
                kind: NodeKind::Worker as i32,
                applies: Some(applies),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    ) else {
        panic!("applying the join refuses the node");
    };
    let handler = cannot_follow(applies, 5);
    let from_apply = failure::of_refusal(applied);
    assert_eq!(
        failure::detail_name(&handler).as_deref(),
        Some("virtax.cluster.CannotFollow")
    );
    assert_eq!(
        failure::detail_name(&handler),
        failure::detail_name(&from_apply)
    );
    assert_eq!(handler.code(), from_apply.code());
    assert_eq!(handler.message(), from_apply.message());
    assert_eq!(handler.details(), from_apply.details());
}

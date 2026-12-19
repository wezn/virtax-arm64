use virtax_cluster::proto::{Ingress, Learner, Member, Worker, learner};
use virtax_machine::proto::{Architecture, Has, InterruptController};

use super::gives_said;

fn member(kind: learner::Kind, architecture: Architecture, said: Vec<i32>) -> Member {
    Member {
        node: Some(Learner { kind: Some(kind) }),
        has: Some(Has {
            architecture: architecture as i32,
            interrupt_controllers: said,
        }),
        ..Default::default()
    }
}

fn worker() -> learner::Kind {
    learner::Kind::Worker(Worker {
        name: String::from("w"),
        ..Default::default()
    })
}

fn answered(mut member: Member) -> Vec<i32> {
    gives_said(&mut member);
    member
        .has
        .map(|has| has.interrupt_controllers)
        .unwrap_or_default()
}

const V3: i32 = InterruptController::GicV3 as i32;
const V2: i32 = InterruptController::GicV2 as i32;

#[test]
fn an_arm64_worker_that_says_none_is_answered_as_giving_a_gicv3() {
    assert_eq!(
        answered(member(worker(), Architecture::Arm64, Vec::new())),
        vec![V3]
    );
}

#[test]
fn an_arm64_worker_that_says_its_controllers_is_answered_as_it_says() {
    assert_eq!(
        answered(member(worker(), Architecture::Arm64, vec![V2])),
        vec![V2]
    );
    assert_eq!(
        answered(member(worker(), Architecture::Arm64, vec![V3, V2])),
        vec![V3, V2]
    );
}

#[test]
fn an_x86_64_worker_and_an_ingress_node_are_answered_with_none() {
    assert!(answered(member(worker(), Architecture::X8664, Vec::new())).is_empty());
    let ingress = learner::Kind::Ingress(Ingress {
        name: String::from("i"),
        ..Default::default()
    });
    assert!(answered(member(ingress, Architecture::Arm64, Vec::new())).is_empty());
}

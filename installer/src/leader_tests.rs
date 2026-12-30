use std::cell::RefCell;
use std::time::{Duration, Instant};

use crate::control_api::{Asked, leader_among};

fn names() -> Vec<String> {
    ["ctl-0", "ctl-1", "ctl-2"].map(String::from).to_vec()
}

/// Node `i`'s answers in turn, its last again once they run out.
struct Answers(RefCell<Vec<Vec<Asked>>>, RefCell<Vec<usize>>);

impl Answers {
    fn of(answers: Vec<Vec<Asked>>) -> Self {
        Self(RefCell::new(answers), RefCell::new(Vec::new()))
    }

    fn next(&self, at: usize) -> Asked {
        self.1.borrow_mut().push(at);
        let mut answers = self.0.borrow_mut();
        let mine = &mut answers[at];
        if mine.len() > 1 {
            mine.remove(0)
        } else {
            mine[0].clone()
        }
    }

    fn asked(&self) -> Vec<usize> {
        self.1.borrow().clone()
    }
}

/// A leader reached at once, as its name.
async fn reached(leader: String) -> Result<String, String> {
    Ok(leader)
}

#[tokio::test]
async fn a_first_control_node_that_cannot_be_reached_is_passed_over_for_the_next() {
    let answers = Answers::of(vec![
        vec![Asked::Unreached(String::from(
            "ssh: connect to host: timed out",
        ))],
        vec![Asked::Leader(String::from("ctl-2"))],
        vec![Asked::Leader(String::from("ctl-2"))],
    ]);
    let found = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        reached,
        Duration::from_secs(5),
        Duration::from_millis(1),
    )
    .await
    .expect("ctl-1 names the leader");
    assert_eq!(found, (String::from("ctl-2"), String::from("ctl-2")));
    assert_eq!(
        answers.asked(),
        [0, 1],
        "asked once each, in the file's order"
    );
}

#[tokio::test]
async fn a_key_one_node_refuses_is_asked_of_the_next() {
    let answers = Answers::of(vec![
        vec![Asked::Refused(String::from(
            "Unauthenticated: the key is not known",
        ))],
        vec![Asked::Leader(String::from("ctl-1"))],
        vec![Asked::Leader(String::from("ctl-1"))],
    ]);
    let found = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        reached,
        Duration::from_secs(60),
        Duration::from_millis(1),
    )
    .await
    .expect("a node still catching up refuses a key the cluster has");
    assert_eq!(found.1, "ctl-1");
}

#[tokio::test]
async fn a_key_two_nodes_refuse_fails_at_once_naming_both() {
    let answers = Answers::of(vec![
        vec![Asked::Refused(String::from(
            "Unauthenticated: the key is not known",
        ))],
        vec![Asked::Refused(String::from(
            "PermissionDenied: not an operator's",
        ))],
        vec![Asked::Leader(String::from("ctl-2"))],
    ]);
    let began = Instant::now();
    let refused = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        reached,
        Duration::from_secs(60),
        Duration::from_millis(1),
    )
    .await
    .expect_err("a key two nodes refuse is never waited out");
    let refused = format!("{refused:#}");
    assert!(
        refused.contains("control nodes 'ctl-0' (Unauthenticated: the key is not known) and 'ctl-1' (PermissionDenied: not an operator's) both refused the installer's API key"),
        "{refused}"
    );
    assert_eq!(answers.asked(), [0, 1], "no third node is asked");
    assert!(began.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_key_the_only_control_node_refuses_fails_at_once() {
    let refused = leader_among(
        &[String::from("ctl-0")],
        |_| async { Asked::Refused(String::from("Unauthenticated: the key is not known")) },
        reached,
        Duration::from_secs(60),
        Duration::from_millis(1),
    )
    .await
    .expect_err("there is no other node to ask");
    let refused = format!("{refused:#}");
    assert!(
        refused.contains("control node 'ctl-0' refused the installer's API key (Unauthenticated: the key is not known), and the cluster file names no other control node to ask"),
        "{refused}"
    );
}

#[tokio::test]
async fn no_leader_named_within_the_bound_says_what_each_node_answered() {
    let answers = Answers::of(vec![
        vec![Asked::Unreached(String::from("ssh: no route to host"))],
        vec![Asked::NoLeaderYet],
        vec![Asked::Unreached(String::from(
            "Cluster/Nodes RPC failed: deadline",
        ))],
    ]);
    let timed_out = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        reached,
        Duration::from_millis(30),
        Duration::from_millis(5),
    )
    .await
    .expect_err("no node names a leader");
    let timed_out = format!("{timed_out:#}");
    assert!(
        timed_out.contains("no control node named a leader that could be reached within 0s")
            && timed_out.contains("ctl-0: ssh: no route to host")
            && timed_out.contains("ctl-1: it answers and names no leader yet")
            && timed_out.contains("ctl-2: Cluster/Nodes RPC failed: deadline"),
        "{timed_out}"
    );
}

#[tokio::test]
async fn a_node_that_names_no_leader_yet_is_asked_again_in_the_next_round() {
    let answers = Answers::of(vec![
        vec![Asked::NoLeaderYet, Asked::Leader(String::from("ctl-0"))],
        vec![Asked::NoLeaderYet],
        vec![Asked::NoLeaderYet],
    ]);
    let found = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        reached,
        Duration::from_secs(5),
        Duration::from_millis(1),
    )
    .await
    .expect("a leader is elected meanwhile");
    assert_eq!(found.1, "ctl-0");
    assert_eq!(answers.asked(), [0, 1, 2, 0]);
}

#[tokio::test]
async fn an_ask_that_does_not_answer_has_only_the_time_left() {
    let began = Instant::now();
    let timed_out = leader_among(
        &names(),
        |_| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Asked::NoLeaderYet
        },
        reached,
        Duration::from_millis(100),
        Duration::from_millis(5),
    )
    .await
    .expect_err("no node answers");
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "the minute is kept, not a round after it: {:?}",
        began.elapsed()
    );
    assert!(
        format!("{timed_out:#}").contains("ctl-0: no answer within the time left"),
        "{timed_out:#}"
    );
}

#[tokio::test]
async fn a_leader_named_that_cannot_be_reached_is_passed_over_within_the_bound() {
    let answers = Answers::of(vec![
        vec![Asked::Leader(String::from("ctl-2"))],
        vec![Asked::Leader(String::from("ctl-2"))],
        vec![Asked::Leader(String::from("ctl-2"))],
    ]);
    let tries = RefCell::new(0);
    let found = leader_among(
        &names(),
        |at| {
            let said = answers.next(at);
            async move { said }
        },
        |leader| {
            *tries.borrow_mut() += 1;
            let first = *tries.borrow() == 1;
            async move {
                match first {
                    true => Err(String::from("ssh: connect to host ctl-2: refused")),
                    false => Ok(leader),
                }
            }
        },
        Duration::from_secs(5),
        Duration::from_millis(1),
    )
    .await
    .expect("the leader is reached at the second try");
    assert_eq!(found.1, "ctl-2");
    assert_eq!(
        answers.asked(),
        [0, 1],
        "the next node is asked after the first try"
    );
    let never = leader_among(
        &names(),
        |_| async { Asked::Leader(String::from("ctl-2")) },
        |_| async { Err::<String, _>(String::from("ssh: connect to host ctl-2: refused")) },
        Duration::from_millis(30),
        Duration::from_millis(5),
    )
    .await
    .expect_err("a leader never reached");
    assert!(
        format!("{never:#}").contains("ctl-0: it names ctl-2 as the leader, which cannot be reached: ssh: connect to host ctl-2: refused"),
        "{never:#}"
    );
}

#[test]
fn a_refused_key_is_told_apart_from_a_node_that_cannot_be_asked() {
    use anyhow::Context as _;
    use tonic::Status;
    use virtax_control_api::cluster::NodesAnswer;

    use crate::control_api::classified;
    let failed = |status: Status| -> anyhow::Result<NodesAnswer> {
        Err(status).context("Cluster/Nodes RPC failed")
    };
    for status in [
        Status::unauthenticated("the key is not known"),
        Status::permission_denied("the key may not ask this"),
    ] {
        assert!(matches!(classified(failed(status)), Asked::Refused(_)));
    }
    assert!(matches!(
        classified(failed(Status::unavailable("no leader to forward to"))),
        Asked::Unreached(_)
    ));
    assert!(matches!(
        classified(Err(anyhow::anyhow!("connection refused"))),
        Asked::Unreached(_)
    ));
    let answer = |leader: Option<&str>| NodesAnswer {
        leader: leader.map(String::from),
        ..Default::default()
    };
    assert_eq!(
        classified(Ok(answer(Some("ctl-1")))),
        Asked::Leader(String::from("ctl-1"))
    );
    assert_eq!(classified(Ok(answer(Some("")))), Asked::NoLeaderYet);
    assert_eq!(classified(Ok(answer(None))), Asked::NoLeaderYet);
}

#[test]
fn a_draining_worker_s_holding_is_said_in_the_spec_s_words_each_half_only_when_it_has_any() {
    use virtax_cluster::proto::Holding;

    use crate::control_api::held_said;
    let holding = |disks: &[&str], arriving: &[&str]| Holding {
        disks: disks.iter().map(|disk| (*disk).to_owned()).collect(),
        arriving: arriving
            .iter()
            .map(|machine| (*machine).to_owned())
            .collect(),
    };
    assert_eq!(
        format!(
            "waiting for worker 'w1' to let go of {}...",
            held_said(&holding(&["dsk-a", "dsk-b"], &["mch-1"]))
        ),
        "waiting for worker 'w1' to let go of 2 disk(s) (dsk-a, dsk-b) and 1 machine(s) arriving from it (mch-1)..."
    );
    assert_eq!(held_said(&holding(&["dsk-a"], &[])), "1 disk(s) (dsk-a)");
    assert_eq!(
        held_said(&holding(&[], &["mch-1", "mch-2"])),
        "2 machine(s) arriving from it (mch-1, mch-2)"
    );
}

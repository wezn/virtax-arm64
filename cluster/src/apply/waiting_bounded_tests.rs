use super::*;
use crate::state::{Attempts, Pairings};

fn apply(state: &mut State, change: Change) -> Outcome {
    apply_to(
        state,
        proto::Change {
            change: Some(change),
        },
    )
}

fn at(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 0 })
}

fn begin(id: &str, made: i64) -> Change {
    Change::BeginSignIn(proto::BeginSignIn {
        attempt: Some(proto::SignInAttempt {
            id: String::from(id),
            nonce: String::from("n"),
            until: at(made + 600),
        }),
        made: at(made),
    })
}

fn pair(id: &str, made: i64) -> Change {
    Change::Pair(proto::Pair {
        pairing: Some(proto::WaitingPairing {
            id: String::from(id),
            code: format!("C{id}"),
            what: None,
            since: at(made),
            until: at(made + 600),
            approved: None,
        }),
        made: at(made),
    })
}

fn answered(outcome: Outcome) -> Result<(), String> {
    match outcome {
        Outcome::Done(_) => Ok(()),
        Outcome::Refused(refusal) => Err(refusal.detail_type),
    }
}

/// A cluster at `rules` with as many sign-ins begun and pairings asked for in
/// progress as the bound lets be.
fn full(rules: u32) -> State {
    let mut state = State::default();
    state.set_rules(rules);
    for n in 0..waiting::WAITING_AT_MOST {
        answered(apply(&mut state, begin(&format!("a{n}"), 100))).unwrap();
        answered(apply(&mut state, pair(&format!("p{n}"), 100))).unwrap();
    }
    state
}

/// At the tenth rules the change takes one more than the bound, as every
/// build before did: only control's own look refused it.
#[test]
fn at_the_tenth_one_more_than_the_bound_is_taken() {
    let mut state = full(10);
    assert_eq!(answered(apply(&mut state, begin("more", 101))), Ok(()));
    assert_eq!(answered(apply(&mut state, pair("more", 101))), Ok(()));
    assert_eq!(
        state.table::<Attempts>().len(),
        waiting::WAITING_AT_MOST + 1
    );
    assert_eq!(
        state.table::<Pairings>().len(),
        waiting::WAITING_AT_MOST + 1
    );
}

/// From the eleventh rules one more than the bound is refused at the change,
/// as control refuses it, and nothing in progress gives way to it; a sign-in
/// begun again under its own id is no more, and one goes through once one
/// in progress has lasted its time.
#[test]
fn from_the_eleventh_one_more_than_the_bound_is_refused() {
    let mut state = full(11);
    let refused = Err(String::from("virtax.control.access.TooManyWaiting"));
    assert_eq!(answered(apply(&mut state, begin("more", 101))), refused);
    assert_eq!(answered(apply(&mut state, pair("more", 101))), refused);
    assert_eq!(state.table::<Attempts>().len(), waiting::WAITING_AT_MOST);
    assert_eq!(state.table::<Pairings>().len(), waiting::WAITING_AT_MOST);
    assert!(
        state
            .table::<Attempts>()
            .get(&String::from("more"))
            .is_none()
    );
    assert_eq!(answered(apply(&mut state, begin("a0", 101))), Ok(()));
    assert_eq!(answered(apply(&mut state, begin("more", 700))), Ok(()));
    assert_eq!(answered(apply(&mut state, pair("more", 700))), Ok(()));
}

/// What is in progress at the raise beyond a bound is left to end as it
/// would: the raise takes none of it away, and a new one waits for room.
#[test]
fn what_is_beyond_a_bound_at_the_raise_is_left() {
    let mut state = full(10);
    answered(apply(&mut state, begin("more", 101))).unwrap();
    answered(apply(
        &mut state,
        Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        }),
    ))
    .unwrap();
    assert_eq!(
        state.table::<Attempts>().len(),
        waiting::WAITING_AT_MOST + 1
    );
    assert_eq!(
        answered(apply(&mut state, begin("again", 102))),
        Err(String::from("virtax.control.access.TooManyWaiting"))
    );
}

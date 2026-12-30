use super::{Answer, Applied, given, malformed, proto, start_session};
use crate::state::{
    AttemptByUntil, Attempts, PairingByCode, PairingByUntil, Pairings, SessionByUntil, Sessions,
    State, Until,
};

fn prune(state: &mut State, made: Option<&prost_types::Timestamp>) {
    let up_to = Until::of(made);
    let gone: Vec<String> = state
        .table::<Attempts>()
        .by::<AttemptByUntil>(..=up_to)
        .map(|attempt| attempt.id.clone())
        .collect();
    for id in &gone {
        state.delete::<Attempts>(id);
    }
    let gone: Vec<String> = state
        .table::<Pairings>()
        .by::<PairingByUntil>(..=up_to)
        .map(|pairing| pairing.id.clone())
        .collect();
    for id in &gone {
        state.delete::<Pairings>(id);
    }
    let ended: Vec<Vec<u8>> = state
        .table::<Sessions>()
        .by::<SessionByUntil>(..=up_to)
        .map(|session| session.hash.clone())
        .collect();
    for hash in &ended {
        state.delete::<Sessions>(hash);
    }
}

fn taken_pairing() -> super::Refusal {
    malformed("a pairing id and code that no waiting pairing has")
}

fn not_waiting() -> Applied {
    Err(proto::NotWaiting {}.into())
}

/// How many sign-ins begun, and how many pairings asked for, are in
/// progress at once, each of them: control refuses one more before it
/// proposes, and from the eleventh rules the change does too.
pub const WAITING_AT_MOST: usize = 1000;

/// How long a sign-in begun waits to be finished: its `until` is this past
/// its beginning, and it is let go then. The console keeps a browser's
/// attempt no longer.
pub const ATTEMPT_LASTS: std::time::Duration = std::time::Duration::from_secs(600);

/// From the eleventh rules, one more of `T` than [`WAITING_AT_MOST`] is
/// refused at the change, whichever control node took it, so that calls on
/// several at once never take more; `id`, which the change replaces, is not
/// counted. Those already in progress beyond it are left to end as they
/// would. Below them the change takes it, as every build before did.
fn room_to_wait<T: crate::state::Held<Key = String>>(
    state: &State,
    id: &String,
) -> Result<(), super::Refusal> {
    if !crate::rules::eleventh(state) {
        return Ok(());
    }
    let table = state.table::<T>();
    let waiting = table.len() - usize::from(table.get(id).is_some());
    match waiting < WAITING_AT_MOST {
        true => Ok(()),
        false => Err(proto::TooManyWaiting {}.into()),
    }
}

pub fn begin_sign_in(state: &mut State, change: proto::BeginSignIn) -> Applied {
    prune(state, change.made.as_ref());
    let attempt = change
        .attempt
        .ok_or_else(|| malformed("the sign-in that begins"))?;
    given(&attempt.id, "the sign-in's id")?;
    given(&attempt.nonce, "the sign-in's nonce")?;
    if attempt.until.is_none() {
        return Err(malformed("when the sign-in is forgotten"));
    }
    room_to_wait::<Attempts>(state, &attempt.id)?;
    state.delete::<Attempts>(&attempt.id);
    let Ok(_) = state.put::<Attempts>(attempt.clone());
    Ok(Answer::of(&attempt))
}

pub fn take_sign_in(state: &mut State, change: proto::TakeSignIn) -> Applied {
    prune(state, change.made.as_ref());
    let Some(attempt) = state.delete::<Attempts>(&change.attempt) else {
        return not_waiting();
    };
    Ok(Answer::of(&attempt))
}

pub fn pair(state: &mut State, change: proto::Pair) -> Applied {
    prune(state, change.made.as_ref());
    let pairing = change.pairing.ok_or_else(|| malformed("the pairing"))?;
    given(&pairing.id, "the pairing's id")?;
    given(&pairing.code, "the pairing's code")?;
    if pairing.until.is_none() || pairing.approved.is_some() {
        return Err(malformed("a pairing that waits, and when it is forgotten"));
    }
    let pairings = state.table::<Pairings>();
    if pairings.get(&pairing.id).is_some()
        || pairings.on::<PairingByCode>(&pairing.code).next().is_some()
    {
        return Err(taken_pairing());
    }
    room_to_wait::<Pairings>(state, &pairing.id)?;
    state
        .put::<Pairings>(pairing.clone())
        .map_err(|_| taken_pairing())?;
    Ok(Answer::of(&pairing))
}

pub fn approve_pairing(state: &mut State, change: proto::ApprovePairing) -> Applied {
    prune(state, change.made.as_ref());
    let Some(id) = state
        .table::<Pairings>()
        .on::<PairingByCode>(&change.code)
        .find(|pairing| pairing.approved.is_none())
        .map(|pairing| pairing.id.clone())
    else {
        return not_waiting();
    };
    if change.token.is_empty() {
        return Err(malformed("the session's sealed token"));
    }
    let session = change
        .session
        .ok_or_else(|| malformed("the session the program gets"))?;
    let (person, until) = (session.person.clone(), session.until);
    let answer = start_session(state, session)?;
    let approved = Some(proto::ApprovedPairing {
        person,
        until,
        token: change.token,
    });
    match state.update::<Pairings, _>(&id, |pairing| pairing.approved = approved) {
        Some(Ok(())) => Ok(answer),
        Some(Err(_)) => Err(taken_pairing()),
        None => not_waiting(),
    }
}

pub fn take_pairing(state: &mut State, change: proto::TakePairing) -> Applied {
    prune(state, change.made.as_ref());
    if !state
        .table::<Pairings>()
        .get(&change.pairing)
        .is_some_and(|pairing| pairing.approved.is_some())
    {
        return not_waiting();
    }
    let Some(pairing) = state.delete::<Pairings>(&change.pairing) else {
        return not_waiting();
    };
    Ok(Answer::of(&pairing))
}

#[cfg(test)]
mod tests {
    use super::super::{Outcome, apply_to};
    use super::*;
    use crate::state::State;
    use proto::change::Change;

    fn apply(state: &mut State, change: proto::Change) -> Outcome {
        apply_to(state, change)
    }

    fn at(seconds: i64) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp { seconds, nanos: 0 })
    }

    fn run(state: &mut State, change: Change) -> Outcome {
        apply(
            state,
            proto::Change {
                change: Some(change),
            },
        )
    }

    fn refused_with(outcome: Outcome) -> String {
        match outcome {
            Outcome::Refused(refusal) => refusal.detail_type,
            Outcome::Done(answer) => panic!("done: {answer:?}"),
        }
    }

    fn done<M: prost::Message + Default>(outcome: Outcome) -> M {
        match outcome {
            Outcome::Done(answer) => answer.decode().unwrap(),
            Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
        }
    }

    #[test]
    fn a_sign_in_is_taken_once_and_forgotten_when_its_time_is_up() {
        let mut state = State::default();
        let begin = |id: &str, until| {
            Change::BeginSignIn(proto::BeginSignIn {
                attempt: Some(proto::SignInAttempt {
                    id: String::from(id),
                    nonce: String::from("n"),
                    until,
                }),
                made: at(100),
            })
        };
        done::<proto::SignInAttempt>(run(&mut state, begin("a-1", at(700))));
        done::<proto::SignInAttempt>(run(&mut state, begin("a-2", at(700))));
        let take = |id: &str, made| {
            Change::TakeSignIn(proto::TakeSignIn {
                attempt: String::from(id),
                made,
            })
        };
        let taken: proto::SignInAttempt = done(run(&mut state, take("a-1", at(200))));
        assert_eq!(taken.nonce, "n");
        assert_eq!(
            refused_with(run(&mut state, take("a-1", at(200)))),
            "virtax.cluster.NotWaiting"
        );
        assert_eq!(
            refused_with(run(&mut state, take("a-2", at(700)))),
            "virtax.cluster.NotWaiting"
        );
        assert!(state.table::<Attempts>().is_empty());
    }

    #[test]
    fn a_pairing_is_approved_with_a_session_and_taken_once() {
        let mut state = State::default();
        done::<proto::WaitingPairing>(run(
            &mut state,
            Change::Pair(proto::Pair {
                pairing: Some(proto::WaitingPairing {
                    id: String::from("p-1"),
                    code: String::from("AB12CD34"),
                    what: Some(String::from("vx on build-7")),
                    since: at(100),
                    until: at(700),
                    approved: None,
                }),
                made: at(100),
            }),
        ));
        let take = Change::TakePairing(proto::TakePairing {
            pairing: String::from("p-1"),
            made: at(150),
        });
        assert_eq!(
            refused_with(run(&mut state, take.clone())),
            "virtax.cluster.NotWaiting"
        );
        let approve = |code: &str| {
            Change::ApprovePairing(proto::ApprovePairing {
                code: String::from(code),
                session: Some(proto::StartSession {
                    person: Some(proto::Person {
                        id: String::from("ada"),
                        ..Default::default()
                    }),
                    hash: vec![1, 2, 3],
                    until: at(9_000),
                }),
                token: vec![9, 9],
                made: at(200),
            })
        };
        assert_eq!(
            refused_with(run(&mut state, approve("ZZZZ"))),
            "virtax.cluster.NotWaiting"
        );
        let started: proto::Started = done(run(&mut state, approve("AB12CD34")));
        assert_eq!(started.person.unwrap().id, "ada");
        assert_eq!(state.table::<crate::state::Sessions>().len(), 1);
        assert_eq!(
            refused_with(run(&mut state, approve("AB12CD34"))),
            "virtax.cluster.NotWaiting"
        );
        let taken: proto::WaitingPairing = done(run(&mut state, take.clone()));
        assert_eq!(taken.approved.unwrap().token, [9, 9]);
        assert_eq!(
            refused_with(run(&mut state, take)),
            "virtax.cluster.NotWaiting"
        );
        assert!(state.table::<Pairings>().is_empty());
    }

    fn person(id: &str, email: &str) -> proto::Person {
        proto::Person {
            id: String::from(id),
            email: String::from(email),
            name: None,
        }
    }

    fn start(hash: u8, who: proto::Person, until: Option<prost_types::Timestamp>) -> Change {
        Change::StartSession(proto::StartSession {
            person: Some(who),
            hash: vec![hash; 32],
            until,
        })
    }

    fn take_nobody(made: i64) -> Change {
        Change::TakeSignIn(proto::TakeSignIn {
            attempt: String::from("nobody"),
            made: at(made),
        })
    }

    #[test]
    fn from_the_fifth_rules_a_waiting_change_removes_the_sessions_that_ended() {
        use crate::state::Sessions;
        let mut state = State::default();
        crate::rules::fifth::raised(&mut state);
        done::<proto::Started>(run(&mut state, start(1, person("ann", "a@x"), at(100))));
        done::<proto::Started>(run(&mut state, start(2, person("ann", "a@x"), at(300))));
        done::<proto::Started>(run(&mut state, start(3, person("bob", "b@x"), None)));
        let _ = run(&mut state, take_nobody(100));
        assert!(
            state.table::<Sessions>().get(&vec![1; 32]).is_none(),
            "ends at the change"
        );
        assert!(state.table::<Sessions>().get(&vec![2; 32]).is_some());
        let _ = run(&mut state, take_nobody(10_000));
        assert!(state.table::<Sessions>().get(&vec![2; 32]).is_none());
        assert!(
            state.table::<Sessions>().get(&vec![3; 32]).is_some(),
            "a session that names no end never ends"
        );
    }

    #[test]
    fn from_the_fifth_rules_each_sign_in_keeps_the_person_as_it_names_them() {
        use crate::state::People;
        let mut state = State::default();
        crate::rules::fifth::raised(&mut state);
        done::<proto::Started>(run(&mut state, start(1, person("ann", "old@x"), at(100))));
        done::<proto::Started>(run(&mut state, start(2, person("ann", "new@x"), at(100))));
        let _ = run(&mut state, take_nobody(1_000));
        assert_eq!(
            state.table::<People>().get(&String::from("ann")),
            Some(&person("ann", "new@x")),
            "the latest sign-in's, kept after its session ended"
        );
    }
}

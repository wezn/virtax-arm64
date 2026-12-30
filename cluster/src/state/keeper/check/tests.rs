use openraft::type_config::alias::{CommittedLeaderIdOf, LogIdOf};
use openraft::vote::RaftLeaderId;

use super::super::super::keys::{KEPT, KeptRows, key_bytes, record};
use super::super::super::table::{Field, cost_of};
use super::super::super::{Accounts, State};
use super::super::{Keeper, KeptAt};
use super::{Checked, Part};
use crate::proto;
use crate::raft::Types;

fn at(index: u64) -> KeptAt {
    KeptAt {
        applied: Some(LogIdOf::<Types>::new(
            CommittedLeaderIdOf::<Types>::new(2, 5),
            index,
        )),
        membership: Default::default(),
    }
}

fn account(issuer: &str, directory: &str, credential: u8) -> proto::AcmeAccount {
    proto::AcmeAccount {
        issuer: issuer.into(),
        directory: directory.into(),
        credentials: vec![credential],
    }
}

/// A state of `accounts` accounts kept at position 1 in a store of its own.
fn kept(accounts: usize) -> (tempfile::TempDir, Keeper, State) {
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    for n in 0..accounts {
        let Ok(_) = state.put::<Accounts>(account(&format!("i{n:03}"), &format!("d{n}"), 1));
    }
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    (dir, keeper, state)
}

/// The accounts the store holds, by key bytes, and its position.
fn accounts_kept(keeper: &Keeper) -> (KeptAt, Vec<(Vec<u8>, proto::AcmeAccount)>) {
    let (position, state) = keeper.read().expect("reads").expect("holds a state");
    let accounts = state
        .holding::<Accounts>()
        .keyed()
        .map(|(key, row)| (key_bytes(&key), row.clone()))
        .collect();
    (position, accounts)
}

fn accounts_of(state: &State) -> Vec<(Vec<u8>, proto::AcmeAccount)> {
    state
        .holding::<Accounts>()
        .keyed()
        .map(|(key, row)| (key_bytes(&key), row.clone()))
        .collect()
}

/// Steps of the check at `rows` rows a part until a part of the accounts.
fn to_the_accounts(keeper: &Keeper, state: &State, rows: usize) -> Part {
    for _ in 0..KEPT.len() + 1 {
        if let Checked::Part(part) = keeper.check_rows(&at(1), state, rows).expect("checked")
            && part.field == Accounts::FIELD
        {
            return part;
        }
    }
    panic!("no part of the accounts in a cycle of kinds");
}

/// The steps of one cycle of the check at `rows` rows a part, over a
/// state whose kinds hold at most `most` rows each: a part a step, and one
/// more for each kind's end.
fn cycle(rows: usize, most: usize) -> usize {
    KEPT.len() * (most / rows + 2)
}

/// One row written straight into the store, past every keep, is found
/// within one cycle of the check, said, and written again from the version
/// with the same position; the version is not changed, and the next cycle
/// finds nothing.
#[test]
fn a_wrong_row_written_straight_into_the_store_is_found_and_written_again() {
    let (_dir, keeper, state) = kept(40);
    let before = state.clone();
    let key = key_bytes(&String::from("i017"));
    keeper
        .spoil(
            Accounts::FIELD,
            &key,
            Some(&record(&account("i017", "x", 9))),
        )
        .expect("spoiled");
    let found: Vec<Part> = (0..cycle(8, 40))
        .filter_map(
            |_| match keeper.check_rows(&at(1), &state, 8).expect("checked") {
                Checked::Part(part) if !part.differing.is_empty() => Some(part),
                _ => None,
            },
        )
        .collect();
    assert_eq!(found.len(), 1, "found once in a cycle: {found:?}");
    assert_eq!(found[0].differing, std::slice::from_ref(&key));
    assert!(state == before, "the version is as it was");
    let (position, accounts) = accounts_kept(&keeper);
    assert_eq!(position, at(1), "the same position");
    assert_eq!(accounts, accounts_of(&state), "written again");
    for _ in 0..cycle(8, 40) {
        match keeper.check_rows(&at(1), &state, 8).expect("checked") {
            Checked::Part(part) => assert!(part.differing.is_empty(), "{part:?}"),
            other => panic!("{other:?}"),
        }
    }
}

/// A row taken out of the store, and one put there that the version does
/// not have, are each found and the part written again.
#[test]
fn a_row_missing_from_the_store_or_one_too_many_is_found_and_the_part_written_again() {
    let (_dir, keeper, state) = kept(30);
    let gone = key_bytes(&String::from("i004"));
    let more = key_bytes(&String::from("i0045"));
    keeper.spoil(Accounts::FIELD, &gone, None).expect("spoiled");
    keeper
        .spoil(
            Accounts::FIELD,
            &more,
            Some(&record(&account("i0045", "y", 1))),
        )
        .expect("spoiled");
    let mut differing = Vec::new();
    for _ in 0..cycle(8, 31) {
        if let Checked::Part(part) = keeper.check_rows(&at(1), &state, 8).expect("checked") {
            differing.extend(part.differing);
        }
    }
    differing.sort();
    assert_eq!(differing, [gone, more]);
    assert_eq!(accounts_kept(&keeper).1, accounts_of(&state));
}

/// Every step reads at most its part's rows of the version and of the
/// store, and walks no kind.
#[test]
fn every_step_of_the_check_fits_its_rows_and_walks_no_kind() {
    let (_dir, keeper, state) = kept(100);
    for _ in 0..cycle(16, 100) * 2 {
        let mut checked = None;
        let cost = cost_of(|| {
            checked = Some(keeper.check_rows(&at(1), &state, 16).expect("checked"));
        });
        assert!(cost.fits(16, 0), "{cost:?}");
        match checked.expect("a step") {
            Checked::Part(part) => {
                assert!(part.stored <= 16 && part.held <= 16, "{part:?}");
                assert!(part.differing.is_empty(), "{part:?}");
            }
            other => panic!("{other:?}"),
        }
    }
}

/// A step given the version of another position than the store's compares
/// nothing and leaves the check where it was.
#[test]
fn a_step_against_another_position_compares_nothing_and_goes_on_where_it_was() {
    let (_dir, keeper, state) = kept(20);
    let first = to_the_accounts(&keeper, &state, 8);
    assert_eq!(
        keeper.check_rows(&at(2), &state, 8).expect("checked"),
        Checked::Elsewhere
    );
    let Checked::Part(next) = keeper.check_rows(&at(1), &state, 8).expect("checked") else {
        panic!("a part");
    };
    assert_eq!(next.after, first.end, "goes on after the part before");
}

/// The check goes on after a restart where it was, not over.
#[test]
fn the_check_goes_on_after_a_restart_where_it_was() {
    let (dir, keeper, state) = kept(20);
    let first = to_the_accounts(&keeper, &state, 8);
    assert!(first.end.is_some(), "a part short of the kind's end");
    drop(keeper);
    let keeper = Keeper::open(&dir.path().join("state")).expect("opens again");
    let Checked::Part(next) = keeper.check_rows(&at(1), &state, 8).expect("checked") else {
        panic!("a part");
    };
    assert_eq!(next.after, first.end);
}

/// A store that holds nothing yet is not checked.
#[test]
fn a_store_that_holds_nothing_is_not_checked() {
    let dir = tempfile::tempdir().expect("a directory");
    let keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let state = State::from(proto::State::default());
    assert_eq!(
        keeper.check(&at(1), &state).expect("checked"),
        Checked::Empty
    );
}

/// A machine of two memory regions, as one whose memory was grown while it
/// ran: the second region's record leaves its ordinal to its key, and the
/// check reads it back as a load does, so three whole cycles find nothing
/// different and write nothing again.
#[test]
fn a_machine_s_second_region_is_found_as_it_was_kept() {
    use super::super::super::{Region, Regions};
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let Ok(()) = state.put_many::<Regions>([0u64, 1].map(|ordinal| Region {
        ordinal,
        region: proto::MachineRegion {
            machine: String::from("m1"),
            at: ordinal << 30,
            size: 1 << 30,
            layers: Vec::new(),
        },
    }));
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let mut regions = 0;
    for _ in 0..3 * cycle(8, 2) {
        match keeper.check_rows(&at(1), &state, 8).expect("checked") {
            Checked::Part(part) => {
                assert!(part.differing.is_empty(), "nothing differs: {part:?}");
                if part.field == Regions::FIELD {
                    regions += part.stored;
                }
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(
        regions >= 3 * 2,
        "the regions are checked each cycle: {regions}"
    );
}

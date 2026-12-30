use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use fjall::{Database, KeyspaceCreateOptions};
use openraft::BasicNode;
use openraft::type_config::alias::{
    CommittedLeaderIdOf, LogIdOf, MembershipOf, StoredMembershipOf,
};
use openraft::vote::RaftLeaderId;

use super::super::keeper::{
    JOURNAL, Keeper, KeptAt, META, POSITION_FORM, REST_FORM, StoreUnreadable,
};
use super::super::keys::Kept;
use super::super::keys::{EachKept, KEPT, KeptRows, NotHeld, each_kept, key_bytes, record};
use super::super::{Accounts, Placed, Rows, State, Touched, Wrote as Noted};
use super::account;
use super::holdings::{Clashing, Numbered, append, set};
use super::keys::Seeded;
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

fn start() -> State {
    State::from(proto::State {
        rules: 5,
        ..Default::default()
    })
}

/// One write of a kind kept row by row, drawn from `seeded`: a put, a put
/// of a key held, a delete, a delete then a put back of the same row, or a
/// row of the list set anew or put on at its end.
fn write(state: &mut State, seeded: &mut Seeded) {
    let issuer = format!("i{}", seeded.below(6));
    let directory = format!("d{}", seeded.below(4));
    let credential = u8::try_from(seeded.below(3)).expect("a byte");
    match seeded.below(9) {
        0 | 1 => {
            let Ok(_) = state.put::<Accounts>(account(&issuer, &directory, credential));
        }
        2 => {
            state.delete::<Accounts>(&issuer);
        }
        3 => {
            if let Some(row) = state.delete::<Accounts>(&issuer) {
                let Ok(_) = state.put::<Accounts>(row);
            }
        }
        4 => {
            let _ = state.put::<Clashing>(account(&issuer, &directory, credential));
        }
        5 => {
            state.delete::<Clashing>(&issuer);
        }
        6 => append(state, &directory),
        _ => {
            let listed = state.holding::<Numbered>().keyed().count() as u64;
            if listed > 0 {
                set(state, seeded.below(listed), &directory);
            }
        }
    }
}

/// The kinds kept row by row whose rows differ between two states, each
/// row compared decoded, by key, whatever order its holding has.
struct Differing<'a> {
    one: &'a State,
    two: &'a State,
    fields: Vec<&'static str>,
}

impl EachKept for Differing<'_> {
    type Error = std::convert::Infallible;

    fn kind<K: Kept>(&mut self) -> Result<(), Self::Error> {
        let rows = |state: &State| -> BTreeMap<Vec<u8>, K::Row> {
            state
                .holding::<K>()
                .keyed()
                .map(|(key, row)| (key_bytes(&key), row.clone()))
                .collect()
        };
        if rows(self.one) != rows(self.two) {
            self.fields.push(K::FIELD);
        }
        Ok(())
    }
}

fn differing(one: &State, two: &State) -> Vec<&'static str> {
    let mut differing = Differing {
        one,
        two,
        fields: Vec::new(),
    };
    let Ok(()) = each_kept(&mut differing);
    if one.rest() != two.rest() {
        differing.fields.push("the rest");
    }
    differing.fields
}

/// How many rows `touched` names for the kinds kept row by row.
struct Counting<'a> {
    touched: &'a Touched,
    rows: u64,
}

impl EachKept for Counting<'_> {
    type Error = std::convert::Infallible;

    fn kind<K: Kept>(&mut self) -> Result<(), Self::Error> {
        if let Some(Rows::Changed(written)) = self.touched.of::<K>() {
            self.rows += written.len() as u64;
        }
        Ok(())
    }
}

fn touched_rows(touched: &Touched) -> u64 {
    let mut counting = Counting { touched, rows: 0 };
    let Ok(()) = each_kept(&mut counting);
    counting.rows
}

/// Whether two notes of what was touched are the same for every kind kept
/// row by row.
struct Alike<'a> {
    one: &'a Touched,
    two: &'a Touched,
    alike: bool,
}

impl EachKept for Alike<'_> {
    type Error = std::convert::Infallible;

    fn kind<K: Kept>(&mut self) -> Result<(), Self::Error> {
        self.alike &= self.one.of::<K>() == self.two.of::<K>();
        Ok(())
    }
}

fn alike(one: &Touched, two: &Touched) -> bool {
    let mut alike = Alike {
        one,
        two,
        alike: true,
    };
    let Ok(()) = each_kept(&mut alike);
    alike.alike
}

fn read(keeper: &Keeper) -> (KeptAt, State) {
    match keeper.read_in_key_order() {
        Ok(Some(read)) => read,
        Ok(None) => panic!("the store holds nothing"),
        Err(unread) => panic!("the store is not read: {unread}"),
    }
}

/// Writes drawn from each seed, taken after every write and laid over one
/// another in runs of every length, are what one take over each run notes.
#[test]
fn touched_laid_over_one_another_is_what_one_take_notes() {
    for seed in 1..=40 {
        let mut seeded = Seeded(seed);
        let mut each = start();
        let mut once = start();
        let _ = (each.take_touched(), once.take_touched());
        for _ in 0..30 {
            let writes = seeded.below(12);
            let mut same = seeded.clone();
            let mut laid = Touched::default();
            for _ in 0..writes {
                write(&mut each, &mut seeded);
                laid.then(each.take_touched());
            }
            for _ in 0..writes {
                write(&mut once, &mut same);
            }
            let taken = once.take_touched();
            assert!(
                alike(&laid, &taken),
                "seed {seed}: laid over {laid:?}, taken once {taken:?}"
            );
            assert!(differing(&each, &once).is_empty());
        }
    }
}

fn changed<K: Kept>(touched: &Touched) -> BTreeMap<K::Key, Noted<K::Row>> {
    match touched.of::<K>() {
        Some(Rows::Changed(changed)) => changed.clone(),
        Some(Rows::Whole) => panic!("taken in whole"),
        None => BTreeMap::new(),
    }
}

fn placed(at: u64, issuer: &str, credential: u8) -> Placed<proto::AcmeAccount> {
    Placed {
        at,
        row: account(issuer, "d", credential),
    }
}

/// Each way two notes meet, kind by kind and key by key.
#[test]
fn touched_laid_over_keeps_the_first_before_and_the_last_after() {
    let notes = |writes: &[&dyn Fn(&mut State)]| -> Vec<Touched> {
        let mut state = start();
        let Ok(_) = state.put::<Accounts>(account("held", "d", 0));
        let _ = state.take_touched();
        writes
            .iter()
            .map(|write| {
                write(&mut state);
                state.take_touched()
            })
            .collect()
    };
    let laid_over = |writes: &[&dyn Fn(&mut State)]| -> Touched {
        let mut laid = Touched::default();
        for touched in notes(writes) {
            laid.then(touched);
        }
        laid
    };
    let note = |write: &dyn Fn(&mut State)| -> Touched { notes(&[write]).pop().expect("a note") };
    let mut laid = Touched::default();
    laid.then(Touched::default());
    assert!(laid.is_empty(), "nothing over nothing");

    let mut laid = Touched::default();
    laid.then(note(&|state| {
        let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    }));
    assert_eq!(
        changed::<Accounts>(&laid),
        BTreeMap::from([(
            String::from("a"),
            Noted {
                before: None,
                after: Some(placed(0, "a", 1)),
            }
        )]),
        "something over nothing"
    );
    laid.then(Touched::default());
    assert_eq!(
        changed::<Accounts>(&laid).len(),
        1,
        "nothing over something"
    );

    laid.then(note(&|state| {
        let Ok(_) = state.put::<Accounts>(account("b", "d", 2));
    }));
    assert_eq!(
        changed::<Accounts>(&laid).keys().collect::<Vec<_>>(),
        ["a", "b"],
        "keys of both"
    );

    let laid = laid_over(&[
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 1));
        },
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 2));
        },
    ]);
    assert_eq!(
        changed::<Accounts>(&laid),
        BTreeMap::from([(
            String::from("held"),
            Noted {
                before: Some(placed(0, "held", 0)),
                after: Some(placed(0, "held", 2)),
            }
        )]),
        "the first before, the last after"
    );

    let laid = laid_over(&[
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 1));
        },
        &|state: &mut State| {
            state.delete::<Accounts>(&String::from("held"));
        },
    ]);
    assert_eq!(
        changed::<Accounts>(&laid)[&String::from("held")],
        Noted {
            before: Some(placed(0, "held", 0)),
            after: None,
        },
        "a row put then taken out"
    );

    let laid = laid_over(&[
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 1));
        },
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 0));
        },
    ]);
    assert!(laid.is_empty(), "a row back to what it was: {laid:?}");
    assert!(laid.of::<Accounts>().is_none());

    let laid = laid_over(&[
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("new", "d", 1));
        },
        &|state: &mut State| {
            state.delete::<Accounts>(&String::from("new"));
        },
    ]);
    assert!(laid.is_empty(), "a row made and taken out: {laid:?}");

    let laid = laid_over(&[
        &|state: &mut State| {
            state.delete::<Accounts>(&String::from("held"));
        },
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("held", "d", 0));
        },
    ]);
    assert!(
        laid.is_empty(),
        "a row taken out and put back stands at its key, as it was: {laid:?}"
    );

    let whole = || {
        State::decode(&start().encode())
            .expect("reads")
            .take_touched()
    };
    let mut laid = whole();
    laid.then(note(&|state| {
        let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    }));
    assert_eq!(
        laid.of::<Accounts>(),
        Some(&Rows::Whole),
        "something over whole"
    );
    let mut laid = note(&|state| {
        let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    });
    laid.then(whole());
    assert_eq!(
        laid.of::<Accounts>(),
        Some(&Rows::Whole),
        "whole over something"
    );
    let mut laid = Touched::default();
    laid.then(whole());
    assert_eq!(
        laid.of::<Accounts>(),
        Some(&Rows::Whole),
        "whole over nothing"
    );
    let mut laid = whole();
    laid.then(Touched::default());
    assert_eq!(
        laid.of::<Accounts>(),
        Some(&Rows::Whole),
        "nothing over whole"
    );

    let laid = laid_over(&[
        &|state: &mut State| {
            let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
        },
        &|state: &mut State| {
            let _ = state.put::<Clashing>(account("c", "e", 1));
        },
    ]);
    assert_eq!(laid.kinds().collect::<Vec<_>>(), ["accounts", "clashing"]);
}

/// A keep after any run of writes leaves a store that reads back as the
/// state, row for row (each row compared decoded, by key), and opens again
/// as it; it writes the rows the run touched and no other, and the rest
/// whole.
#[test]
fn every_keep_reads_back_as_the_state_and_writes_what_was_touched() {
    for seed in 1..=12 {
        let dir = tempfile::tempdir().expect("a directory");
        let place = dir.path().join("state");
        let mut keeper = Keeper::open(&place).expect("a store");
        assert!(
            keeper.read_in_key_order().expect("reads").is_none(),
            "an empty store"
        );
        assert_eq!(keeper.position().expect("reads"), None);
        let mut seeded = Seeded(seed);
        let mut state = start();
        let mut pending = state.take_touched();
        for index in 1..=60 {
            for _ in 0..seeded.below(6) {
                write(&mut state, &mut seeded);
                pending.then(state.take_touched());
            }
            let touched = std::mem::take(&mut pending);
            let wrote = keeper.keep(&at(index), &touched, &state).expect("kept");
            let rows = touched_rows(&touched);
            if index > 1 {
                assert_eq!(wrote.put + wrote.removed, rows, "seed {seed}, keep {index}");
            }
            assert_eq!(
                wrote.rest,
                state.encode_but(&super::super::keeper::apart()).len() as u64
            );
            let (kept_at, kept) = read(&keeper);
            assert_eq!(kept_at, at(index));
            assert_eq!(keeper.position().expect("reads"), Some(at(index)));
            assert!(
                differing(&kept, &state).is_empty(),
                "seed {seed}, keep {index}: {:?}",
                differing(&kept, &state)
            );
            assert_eq!(*kept.derived(), state.test_tables(&super::ONLY).derived());
            if index % 20 == 0 {
                drop(keeper);
                keeper = Keeper::open(&place).expect("opens again");
                let (kept_at, kept) = read(&keeper);
                assert_eq!(kept_at, at(index));
                assert!(
                    differing(&kept, &state).is_empty(),
                    "seed {seed}, opened again"
                );
            }
        }
    }
}

/// A store holding nothing, and a state with one row of the test list to
/// set, not yet kept.
fn spread_start(place: &Path) -> (Keeper, State) {
    let keeper = Keeper::open(place).expect("a store");
    let mut state = start();
    append(&mut state, "first");
    (keeper, state)
}

/// Keeps from position `from` on, `keeps` of them, each of 384 KiB of rows
/// that do not compress spread over three kinds, about a third each: no
/// kind's memtable reaches what makes fjall flush it before the journal
/// passes [`JOURNAL`]. The last position kept.
fn spread(
    keeper: &mut Keeper,
    state: &mut State,
    seeded: &mut Seeded,
    from: u64,
    keeps: u64,
) -> u64 {
    let mut pending = state.take_touched();
    for index in from..from + keeps {
        let padding: String = (0..128 << 10)
            .map(|_| char::from(b'a' + u8::try_from(seeded.below(26)).expect("a letter")))
            .collect();
        let issuer = format!("i{}", index % 4);
        let directory = format!("{index}-{padding}");
        let Ok(_) = state.put::<Accounts>(account(&issuer, &directory, 1));
        let _ = state.put::<Clashing>(account(&issuer, &directory, 2));
        set(state, 0, &directory);
        pending.then(state.take_touched());
        let touched = std::mem::take(&mut pending);
        keeper.keep(&at(index), &touched, state).expect("kept");
    }
    from + keeps - 1
}

/// The journal files of the store at `place`: how many and their bytes.
fn journals(place: &Path) -> (usize, u64) {
    std::fs::read_dir(place)
        .expect("the store's files")
        .map(|entry| entry.expect("a file").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "jnl"))
        .fold((0, 0), |(count, bytes), path| {
            (
                count + 1,
                bytes + std::fs::metadata(path).expect("its size").len(),
            )
        })
}

/// Keeps small writes of one kind, Clashing, from position `from` on, a
/// tenth of a second apart,
/// until the store at `place` holds one journal file of at most
/// [`JOURNAL`], or 30 seconds pass. The last position kept and the journal
/// files then.
fn keep_until_one_journal(
    keeper: &mut Keeper,
    state: &mut State,
    place: &Path,
    from: u64,
) -> (u64, (usize, u64)) {
    let mut index = from;
    for _ in 0..300 {
        let held = journals(place);
        if held.0 == 1 && held.1 <= JOURNAL {
            return (index - 1, held);
        }
        let _ = state.put::<Clashing>(account("small", &format!("small-{index}"), 3));
        let touched = state.take_touched();
        keeper.keep(&at(index), &touched, state).expect("kept");
        index += 1;
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    (index - 1, journals(place))
}

/// The store at `place`, opened again, reads back as `state` at `last`.
fn reads_back(keeper: Keeper, place: &Path, state: &State, last: u64) {
    drop(keeper);
    let keeper = Keeper::open(place).expect("opens again");
    let (kept_at, kept) = read(&keeper);
    assert_eq!(kept_at, at(last));
    assert!(
        differing(&kept, state).is_empty(),
        "{:?}",
        differing(&kept, state)
    );
}

/// Keeps whose rows are spread over kinds so that no kind's memtable ever
/// reaches what makes fjall flush it leave the journal bounded all the
/// same: past [`JOURNAL`] every kind is flushed and the journal let go of.
#[test]
fn a_journal_spread_over_every_kind_is_let_go_of() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    let keeps = 400;
    let last = spread(&mut keeper, &mut state, &mut Seeded(7), 1, keeps);
    let written = keeps * 3 * (128 << 10);
    assert!(
        written > 2 * JOURNAL,
        "the keeps write past twice the bound"
    );
    let mut held = journals(&place);
    for _ in 0..300 {
        if held.1 <= 2 * JOURNAL {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        held = journals(&place);
    }
    assert!(
        held.1 <= 2 * JOURNAL,
        "{} bytes of journal after {written} bytes of keeps",
        held.1
    );
    reads_back(keeper, &place, &state, last);
}

/// A kind left out of the flushes, as one empty then and written before
/// fjall seals the journal, holds the sealed journal until it is flushed:
/// a later keep flushes it and the journal is let go of. fjall's own bound
/// is set past reach, so that only the keep's bound can let it go.
#[test]
fn a_journal_sealed_with_a_kind_flushed_late_is_let_go_of_by_a_later_keep() {
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    keeper.flushing_late(<Accounts as crate::state::Field>::FIELD);
    let spread_to = spread(&mut keeper, &mut state, &mut Seeded(11), 1, 200);
    const {
        assert!(
            200 * 3 * (128 << 10) > JOURNAL,
            "the keeps write past the bound"
        )
    };
    assert!(
        journals(&place).0 > 1,
        "the journal is sealed while the kind is left out"
    );
    keeper.letting_go_late();
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, spread_to + 1);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after the kind flushed late",
        held.0,
        held.1
    );
    reads_back(keeper, &place, &state, last);
}

/// A store whose accounts were put and all taken out, held out of the
/// flush that seals the journal, then flushed and compacted away to no
/// table, while Clashing, also held out, holds the sealed journal. fjall's
/// own bound must be set past reach. The keeper, the state and the next
/// position to keep.
fn compacted_away(place: &Path) -> (Keeper, State, u64) {
    let (mut keeper, mut state) = spread_start(place);
    let issuers = ["a", "b", "c"];
    for issuer in issuers {
        let Ok(_) = state.put::<Accounts>(account(issuer, issuer, 1));
    }
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    for issuer in issuers {
        state.delete::<Accounts>(&issuer.to_string());
    }
    let touched = state.take_touched();
    keeper.keep(&at(2), &touched, &state).expect("kept");
    keeper.flushing_late(<Clashing as crate::state::Field>::FIELD);
    keeper.flushing_late(<Accounts as crate::state::Field>::FIELD);
    let mut seeded = Seeded(17);
    let mut index = 3;
    while journals(place).0 == 1 {
        assert!(index < 400, "the journal is sealed");
        let padding: String = (0..128 << 10)
            .map(|_| char::from(b'a' + u8::try_from(seeded.below(26)).expect("a letter")))
            .collect();
        let directory = format!("{index}-{padding}");
        let _ = state.put::<Clashing>(account(&format!("i{}", index % 4), &directory, 2));
        set(&mut state, 0, &directory);
        let touched = state.take_touched();
        keeper.keep(&at(index), &touched, &state).expect("kept");
        index += 1;
    }
    let accounts = <Accounts as crate::state::Field>::FIELD;
    keeper.rotate_one(accounts).expect("flushed");
    for _ in 0..300 {
        if keeper.tables(accounts) > 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        keeper.tables(accounts) > 0,
        "the accounts taken out are flushed"
    );
    keeper.compact(accounts).expect("compacted");
    assert_eq!(
        keeper.tables(accounts),
        0,
        "the accounts' tables are compacted away"
    );
    held_alone(&mut keeper, "the accounts compacted away");
    (keeper, state, index)
}

/// Every keyspace flushed and waited for, and fjall's journal maintenance
/// run once they are all in: a journal is still sealed and held, so what
/// holds it is the keyspace with nothing to flush, `what`, alone. Then the
/// keeps' flushes leave nothing out again.
fn held_alone(keeper: &mut Keeper, what: &str) {
    assert!(
        keeper.settled_journals().expect("settled") > 1,
        "the sealed journal is held by {what} alone"
    );
    keeper.letting_go_late();
}

/// A kind whose rows were put and all taken out, flushed and then compacted
/// away to no table, holds no table as late as its writes in the sealed
/// journal, and nothing in memory: a later keep gives it one and the journal
/// is let go of. Another kind is flushed late, so that the journal is still
/// held when the first kind's tables go; fjall's own bound is set past
/// reach, so that only the keep's bound can let the journal go.
#[test]
fn a_journal_sealed_with_a_kind_compacted_away_is_let_go_of_by_a_later_keep() {
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state, index) = compacted_away(&place);
    let accounts = <Accounts as crate::state::Field>::FIELD;
    let before = keeper.rounds().clone();
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, index);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after a kind compacted away",
        held.0,
        held.1
    );
    let rounds = keeper.rounds();
    let stuck = &rounds.marked[before.marked.len()..];
    assert_eq!(
        stuck
            .iter()
            .map(|(marked, _)| marked.clone())
            .collect::<Vec<_>>(),
        [vec![accounts]],
        "one round marks the kind compacted away and it alone: {rounds:?}"
    );
    let flushed = stuck[0].1;
    assert!(
        (1..=3).contains(&flushed),
        "the round flushes {flushed} keyspaces: the kind marked, and those with something in memory"
    );
    println!("the round for the stuck journal flushed {flushed} keyspaces, one table each");
    reads_back(keeper, &place, &state, last);
}

/// Steady keeps of 384 KiB of rows that do not compress, over the kinds a
/// test writes, in a store of every kind this build keeps: fjall seals a
/// journal every 64 MB and lets it go once the kinds written in it are
/// flushed, which fjall asks itself. No round marks anything, no journal is
/// taken for stuck, and no kind left unwritten is flushed: only the kinds
/// written ever hold a table. No more than two journals are ever on disk.
/// The keeps run 10 ms apart, over many times `HELD_AGAIN`, as a node's
/// keeps under steady writes; and the journal is sealed as fjall seals it
/// when a kind's memtable fills: a flush of that kind once the journal is
/// past the 64 000 000 bytes fjall seals at, but below the 64 MiB past
/// which it asks the other kinds written in it to flush. So the sealed
/// journal is held by the other kinds until a keep flushes them.
#[test]
fn steady_keeps_let_their_journals_go_with_no_mark_and_no_flush_of_a_kind_unwritten() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    let kinds = keeper.names().len();
    assert!(kinds >= 30, "{kinds} keyspaces in the store");
    let mut seeded = Seeded(29);
    let newest = || {
        std::fs::read_dir(&place)
            .expect("the store's files")
            .filter_map(|entry| {
                let path = entry.expect("a file").path();
                (path.extension()? == "jnl").then_some(())?;
                path.file_stem()?.to_str()?.parse::<u64>().ok()
            })
            .max()
            .expect("a journal")
    };
    let first = newest();
    let mut most = 0;
    let mut last = 0;
    let mut sealed_by_fjall = 0;
    for index in 1..=800 {
        last = spread(&mut keeper, &mut state, &mut seeded, index, 1);
        let (count, bytes) = journals(&place);
        most = most.max(count);
        if count == 1 && bytes > 64_000_000 && bytes <= JOURNAL {
            keeper
                .rotate_one(<Clashing as crate::state::Field>::FIELD)
                .expect("flushed");
            sealed_by_fjall += 1;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        sealed_by_fjall >= 2,
        "{sealed_by_fjall} journals sealed by a flush of one kind"
    );
    let seals = newest() - first;
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, last + 1);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes",
        held.0,
        held.1
    );
    let tables = keeper.every_table_count().expect("counted");
    let flushed: BTreeSet<&str> = tables
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(name, _)| name.as_str())
        .collect();
    let written = [
        <Accounts as crate::state::Field>::FIELD,
        <Clashing as crate::state::Field>::FIELD,
        <Numbered as crate::state::Field>::FIELD,
        META,
        super::super::keeper::PLACES,
    ];
    let rounds = keeper.rounds().clone();
    println!(
        "{seals} journals sealed and let go of, at most {most} on disk; {} rotations, {} rounds marking {} keyspaces; {} of {kinds} keyspaces ever hold a table",
        rounds.rotated,
        rounds.marked.len(),
        rounds
            .marked
            .iter()
            .map(|(marked, _)| marked.len())
            .sum::<usize>(),
        flushed.len()
    );
    assert!(
        flushed.iter().all(|name| written.contains(name)),
        "kinds never written hold tables: {:?} of {kinds} keyspaces; rounds {rounds:?}",
        flushed
            .iter()
            .filter(|name| !written.contains(name))
            .collect::<Vec<_>>()
    );
    assert_eq!(rounds.stuck, 0, "no journal is stuck: {rounds:?}");
    assert!(rounds.marked.is_empty(), "nothing is marked: {rounds:?}");
    assert!(
        rounds.rotated <= seals * written.len() as u64,
        "{} rotations for {seals} journals of {} kinds written: only a kind with something to flush is flushed",
        rounds.rotated,
        written.len()
    );
    assert!(most <= 2, "{most} journals on disk at once");
    assert!(seals >= 2, "{seals} journals sealed over the keeps");
    reads_back(keeper, &place, &state, last);
}

/// A keyspace no keep of this build writes, as a later build's after a roll
/// back, written in the journal and then compacted away to no table, holds
/// the sealed journal with nothing in memory, and this build notes no write
/// of it: the rounds for the stuck journal find no kind, and once it has
/// survived two of them the next marks every keyspace with nothing in
/// memory, and the journal is let go of. The keyspace stays empty, so the store still opens.
#[test]
fn a_journal_stuck_by_a_keyspace_of_a_later_build_compacted_away_is_let_go_of() {
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    keeper
        .write_raw("later", b"k", Some(b"v"))
        .expect("written");
    keeper.write_raw("later", b"k", None).expect("taken out");
    keeper.flushing_late(<Clashing as crate::state::Field>::FIELD);
    keeper.flushing_late("later");
    let mut seeded = Seeded(31);
    let mut index = 1;
    while journals(&place).0 == 1 {
        assert!(index < 400, "the journal is sealed");
        let padding: String = (0..128 << 10)
            .map(|_| char::from(b'a' + u8::try_from(seeded.below(26)).expect("a letter")))
            .collect();
        let directory = format!("{index}-{padding}");
        let _ = state.put::<Clashing>(account(&format!("i{}", index % 4), &directory, 2));
        set(&mut state, 0, &directory);
        let touched = state.take_touched();
        keeper.keep(&at(index), &touched, &state).expect("kept");
        index += 1;
    }
    keeper.compact_raw("later").expect("compacted");
    assert_eq!(
        keeper.every_table_count().expect("counted")["later"],
        0,
        "the later build's keyspace is compacted away"
    );
    held_alone(&mut keeper, "the later build's keyspace compacted away");
    let before = keeper.rounds().clone();
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, index);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after a later build's keyspace compacted away",
        held.0,
        held.1
    );
    let rounds = keeper.rounds();
    let stuck = &rounds.marked[before.marked.len()..];
    assert!(
        stuck.len() >= 3 && stuck.iter().all(|(marked, _)| marked.is_empty()),
        "rounds for the stuck journal that find no kind: {rounds:?}"
    );
    let wrote = &rounds.wrote[before.wrote.len()..];
    assert!(
        wrote[..2].iter().all(|marked| *marked == 0) && wrote[2] > 0,
        "nothing is marked until the journal survived two rounds: {wrote:?}"
    );
    reads_back(keeper, &place, &state, last);
}

/// Keeps of rows of Clashing and rests of 128 KiB each, from position
/// `from` on, until the store at `place` holds `wanted` journal files or a
/// round for a stuck journal ran; the paddings come from eight drawn once,
/// so that the keeps run fast. The next position to keep.
fn keep_fast_until(
    keeper: &mut Keeper,
    state: &mut State,
    place: &Path,
    from: u64,
    wanted: usize,
) -> u64 {
    let mut seeded = Seeded(37);
    let paddings: Vec<String> = (0..8)
        .map(|_| {
            (0..128 << 10)
                .map(|_| char::from(b'a' + u8::try_from(seeded.below(26)).expect("a letter")))
                .collect()
        })
        .collect();
    let stuck = keeper.rounds().stuck;
    let mut index = from;
    while journals(place).0 < wanted && keeper.rounds().stuck == stuck {
        assert!(index < from + 2000, "{wanted} journals");
        let padding = &paddings[usize::try_from(index % 8).expect("small")];
        let directory = format!("{index}-{padding}");
        let _ = state.put::<Clashing>(account(&format!("i{}", index % 4), &directory, 2));
        set(state, 0, &directory);
        let touched = state.take_touched();
        keeper.keep(&at(index), &touched, state).expect("kept");
        index += 1;
    }
    index
}

/// A journal held by a kind compacted away while keeps go on writing: three
/// journals on disk are taken for stuck by count, the time a journal must
/// be held set past reach, and the round marks that kind alone.
#[test]
fn three_journals_are_taken_for_stuck_by_count_and_the_kind_compacted_away_is_marked() {
    use super::super::keeper::Stuck;
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state, index) = compacted_away(&place);
    keeper.stuck_after(std::time::Duration::from_secs(3600));
    let accounts = <Accounts as crate::state::Field>::FIELD;
    let before = keeper.rounds().clone();
    let index = keep_fast_until(&mut keeper, &mut state, &place, index, 4);
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, index);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes",
        held.0,
        held.1
    );
    let rounds = keeper.rounds();
    let by = &rounds.by[before.by.len()..];
    let marked = &rounds.marked[before.marked.len()..];
    assert_eq!(
        by.first(),
        Some(&Stuck::Count),
        "the first round is by count: {rounds:?}"
    );
    assert_eq!(marked[0].0, [accounts], "{rounds:?}");
    reads_back(keeper, &place, &state, last);
}

/// After a restart the keeper has noted no write of any kind, so no round
/// could find a kind compacted away. None has to: opening the store again
/// replays the held journal and flushes its kinds, and the journal is let
/// go of with no round for a stuck journal.
#[test]
fn a_journal_held_by_a_kind_compacted_away_is_let_go_of_after_a_restart() {
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (keeper, mut state, index) = compacted_away(&place);
    assert!(journals(&place).0 > 1, "the journal is held");
    drop(keeper);
    let mut keeper = Keeper::open(&place).expect("opens again");
    let opened = journals(&place);
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, index);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after a restart",
        held.0,
        held.1
    );
    let rounds = keeper.rounds();
    assert_eq!(
        rounds.stuck, 0,
        "the store opened again replays the journal and flushes its kinds: no journal is stuck after it: {rounds:?}"
    );
    println!(
        "after a restart: {} journal files on opening; {rounds:?}",
        opened.0
    );
    reads_back(keeper, &place, &state, last);
}

/// Meta, written at every keep, holds the sealed journal when it is left
/// out of the flush that sealed it: the next round for a held journal
/// flushes it, with nothing marked and no journal taken for stuck.
#[test]
fn a_journal_held_by_meta_is_let_go_of_with_nothing_marked() {
    super::super::keeper::FJALL_JOURNAL.set(1 << 40);
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    keeper.flushing_late(META);
    let index = keep_fast_until(&mut keeper, &mut state, &place, 1, 2);
    assert!(
        journals(&place).0 > 1,
        "the journal is sealed while meta is left out"
    );
    keeper.letting_go_late();
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, index);
    super::super::keeper::FJALL_JOURNAL.set(JOURNAL);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after meta held it",
        held.0,
        held.1
    );
    let rounds = keeper.rounds();
    assert_eq!(rounds.stuck, 0, "{rounds:?}");
    assert!(rounds.marked.is_empty(), "{rounds:?}");
    reads_back(keeper, &place, &state, last);
}

/// A keep whose flushes fail is kept all the same, and a later keep flushes
/// every kind and lets the journal go.
#[test]
fn a_keep_after_flushes_that_failed_lets_the_journal_go() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let (mut keeper, mut state) = spread_start(&place);
    keeper.failing_flushes();
    let spread_to = spread(&mut keeper, &mut state, &mut Seeded(13), 1, 200);
    let (last, held) = keep_until_one_journal(&mut keeper, &mut state, &place, spread_to + 1);
    assert!(
        held.0 == 1 && held.1 <= JOURNAL,
        "{} journal files of {} bytes after flushes that failed",
        held.0,
        held.1
    );
    reads_back(keeper, &place, &state, last);
}

/// A keep that fails before its write leaves the store where the keep
/// before left it: the position and the rows of one keep, never the
/// position of one and the rows of another.
#[test]
fn a_keep_cut_off_before_its_write_leaves_the_keep_before() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut keeper = Keeper::open(&place).expect("a store");
    let mut state = start();
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    append(&mut state, "x");
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let before = state.clone();
    let Ok(_) = state.put::<Accounts>(account("a", "d", 2));
    let Ok(_) = state.put::<Accounts>(account("b", "d", 3));
    set(&mut state, 0, "y");
    let touched = state.take_touched();
    keeper.failing();
    assert!(keeper.keep(&at(2), &touched, &state).is_err());
    drop(keeper);
    let keeper = Keeper::open(&place).expect("opens again");
    let (kept_at, kept) = read(&keeper);
    assert_eq!(kept_at, at(1), "the position before");
    assert!(
        differing(&kept, &before).is_empty(),
        "{:?}",
        differing(&kept, &before)
    );
}

/// A state taken in whole writes every row of every kind kept row by row,
/// and takes out what the store has beyond them.
#[test]
fn a_state_taken_in_whole_replaces_every_row_kept() {
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = start();
    for issuer in ["a", "b", "c"] {
        let Ok(_) = state.put::<Accounts>(account(issuer, "d", 1));
    }
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let mut other = start();
    for issuer in ["b", "e"] {
        let Ok(_) = other.put::<Accounts>(account(issuer, "d", 7));
    }
    let mut other = State::decode(&other.encode()).expect("reads");
    let touched = other.take_touched();
    assert_eq!(touched.of::<Accounts>(), Some(&Rows::Whole));
    let wrote = keeper.keep(&at(2), &touched, &other).expect("kept");
    assert_eq!(
        (wrote.put, wrote.removed),
        (2, 2),
        "b and e put, a and c taken out"
    );
    let (_, kept) = read(&keeper);
    assert!(
        differing(&kept, &other).is_empty(),
        "{:?}",
        differing(&kept, &other)
    );
}

/// A keep writes into the keyspace of each kind and nowhere else.
#[test]
fn each_kinds_rows_are_kept_under_its_own_name() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut keeper = Keeper::open(&place).expect("a store");
    let mut state = start();
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    assert!(state.put::<Clashing>(account("c", "e", 2)).is_ok());
    append(&mut state, "x");
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    assert_eq!(keeper.names(), names_with(META));
    drop(keeper);
    let database = Database::builder(&place).open().expect("opens");
    let held = |name: &str| -> Vec<(Vec<u8>, Vec<u8>)> {
        let keyspace = database
            .keyspace(name, KeyspaceCreateOptions::default)
            .expect("a keyspace");
        keyspace
            .iter()
            .map(|kept| {
                let (key, value) = kept.into_inner().expect("reads");
                (key.to_vec(), value.to_vec())
            })
            .collect()
    };
    assert_eq!(
        held("accounts"),
        [(key_bytes(&String::from("a")), record(&account("a", "d", 1)))]
    );
    assert_eq!(
        held("clashing"),
        [(key_bytes(&String::from("c")), record(&account("c", "e", 2)))]
    );
    let segment = state
        .holding::<Numbered>()
        .keyed()
        .next()
        .expect("a row")
        .1
        .clone();
    assert_eq!(held("numbered"), [(key_bytes(&0u64), record(&segment))]);
    let meta = held(META);
    assert_eq!(
        meta.iter()
            .map(|(key, _)| key.as_slice())
            .collect::<Vec<_>>(),
        [b"position".as_slice(), b"rest".as_slice()]
    );
    assert_eq!(meta[0].1[0], POSITION_FORM);
    assert_eq!(meta[1].1[0], REST_FORM);
    assert_eq!(
        serde_json::from_slice::<KeptAt>(&meta[0].1[1..]).expect("JSON"),
        at(1)
    );
    assert_eq!(
        meta[1].1[1..],
        state.encode_but(&super::super::keeper::apart())
    );
}

/// The names and first bytes of the store are its format: a test names
/// each, so that none changes unseen.
#[test]
fn the_stores_names_and_forms_are_the_format() {
    assert_eq!(META, "#meta");
    assert_eq!(POSITION_FORM, 1);
    assert_eq!(REST_FORM, 1);
    assert_eq!(
        KEPT,
        [
            "members",
            "machines",
            "networks",
            "disks",
            "points",
            "ranges",
            "ports",
            "gateways",
            "hosts",
            "zones",
            "certificates",
            "own_names",
            "stores",
            "keys",
            "challenges",
            "accounts",
            "volumes",
            "layers",
            "taken",
            "regions",
            "sessions",
            "people",
            "attempts",
            "pairings",
            "making",
            "images",
            "listeners",
            "control_builds",
            "reported",
            "carried",
            "point_on",
            "credentials",
            "pools",
            "pool_sizes",
            "called_off",
            "asked_on",
            "control_applies",
            "members_taken",
            "counted",
            "networks_taken",
            "ports_taken",
            "gateways_taken",
            "machines_taken",
            "hosts_taken",
            "zones_taken",
            "certificates_taken",
            "stores_taken",
            "keys_taken",
            "credentials_taken",
            "points_taken",
            "disks_taken",
            "pins_held",
            "waiting_said"
        ]
    );
    let dir = tempfile::tempdir().expect("a directory");
    let keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    assert_eq!(keeper.names(), names_with("#meta"));
}

/// Every keyspace a store of this build has, `meta` first: the name of each
/// kind kept row by row, test kinds too, in the order of their names.
fn names_with(meta: &str) -> Vec<&str> {
    let mut names = vec![
        "accounts",
        "asked_on",
        "attempts",
        "called_off",
        "carried",
        "certificates",
        "certificates_taken",
        "challenges",
        "clashing",
        "control_applies",
        "control_builds",
        "counted",
        "credentials",
        "credentials_taken",
        "disks",
        "disks_taken",
        "gateways",
        "gateways_taken",
        "hosts",
        "hosts_taken",
        "images",
        "keys",
        "keys_taken",
        "layers",
        "listeners",
        "machines",
        "machines_taken",
        "making",
        "members",
        "members_taken",
        "networks",
        "networks_taken",
        "numbered",
        "own_names",
        "pairings",
        "people",
        "pins_held",
        "point_on",
        "points",
        "points_taken",
        "pool_sizes",
        "pools",
        "ports",
        "ports_taken",
        "ranges",
        "regions",
        "reported",
        "segments",
        "sessions",
        "stores",
        "stores_taken",
        "taken",
        "volumes",
        "waiting_said",
        "zones",
        "zones_taken",
    ];
    names.sort_unstable();
    names.insert(0, meta);
    names
}

/// A store with something written in it that no keep writes.
fn spoiled(spoil: impl FnOnce(&Database)) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut keeper = Keeper::open(&place).expect("a store");
    let mut state = start();
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    append(&mut state, "x");
    append(&mut state, "y");
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    drop(keeper);
    let database = Database::builder(&place).open().expect("opens");
    spoil(&database);
    database
        .persist(fjall::PersistMode::SyncAll)
        .expect("persisted");
    drop(database);
    (dir, place)
}

fn put(database: &Database, name: &str, key: &[u8], value: &[u8]) {
    database
        .keyspace(name, KeyspaceCreateOptions::default)
        .expect("a keyspace")
        .insert(key, value)
        .expect("written");
}

fn remove(database: &Database, name: &str, key: &[u8]) {
    database
        .keyspace(name, KeyspaceCreateOptions::default)
        .expect("a keyspace")
        .remove(key)
        .expect("removed");
}

fn refused(place: &Path) -> StoreUnreadable {
    let keeper = Keeper::open(place).expect("opens");
    match keeper.read_in_key_order() {
        Err(unread) => {
            assert!(!unread.to_string().is_empty());
            let said = std::io::Error::from(unread).to_string();
            assert!(said.contains("a person must look at it"), "{said}");
            drop(keeper);
            Keeper::open(place)
                .expect("opens")
                .read_in_key_order()
                .expect_err("refused again")
        }
        Ok(read) => panic!("read: {:?}", read.map(|(at, _)| at)),
    }
}

#[test]
fn a_store_that_holds_what_no_keep_writes_is_refused_in_words() {
    let (_dir, place) = spoiled(|database| put(database, "accounts", &[0x61], b""));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Key {
            field: "accounts",
            ..
        }
    ));

    let (_dir, place) = spoiled(|database| {
        put(
            database,
            "accounts",
            &key_bytes(&String::from("b")),
            &[0x0A, 0x09, 0x61],
        );
    });
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Record {
            field: "accounts",
            ..
        }
    ));

    let (_dir, place) = spoiled(|database| {
        put(
            database,
            "accounts",
            &key_bytes(&String::from("b")),
            &record(&account("c", "d", 1)),
        );
    });
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Rows {
            field: "accounts",
            error: NotHeld::OtherKey { .. }
        }
    ));

    let (_dir, place) = spoiled(|database| {
        put(
            database,
            "clashing",
            &key_bytes(&String::from("p")),
            &record(&account("p", "z", 1)),
        );
        put(
            database,
            "clashing",
            &key_bytes(&String::from("q")),
            &record(&account("q", "z", 1)),
        );
    });
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Rows {
            field: "clashing",
            error: NotHeld::Unreadable(_)
        }
    ));

    let (_dir, place) = spoiled(|database| remove(database, "numbered", &key_bytes(&0u64)));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Rows {
            field: "numbered",
            error: NotHeld::Hole { at: 0 }
        }
    ));

    let (_dir, place) = spoiled(|database| put(database, META, b"position", &[2, b'{']));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Form {
            what: "position",
            form: Some(2)
        }
    ));

    let (_dir, place) = spoiled(|database| put(database, META, b"position", &[]));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Form {
            what: "position",
            form: None
        }
    ));

    let (_dir, place) = spoiled(|database| put(database, META, b"position", &[1, b'{']));
    assert!(matches!(refused(&place), StoreUnreadable::Position(_)));

    let (_dir, place) = spoiled(|database| put(database, META, b"rest", &[0]));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::Form {
            what: "rest",
            form: Some(0)
        }
    ));

    let (_dir, place) = spoiled(|database| put(database, META, b"rest", &[1, 0xFF]));
    assert!(matches!(refused(&place), StoreUnreadable::Rest(_)));

    let (_dir, place) = spoiled(|database| remove(database, META, b"rest"));
    assert!(matches!(refused(&place), StoreUnreadable::NoRest));

    let (_dir, place) = spoiled(|database| remove(database, META, b"position"));
    assert!(matches!(
        refused(&place),
        StoreUnreadable::NoPosition { .. }
    ));

    let (_dir, place) = spoiled(|database| {
        let mut rest = start();
        let Ok(_) = rest.put::<Accounts>(account("w", "d", 1));
        let mut value = vec![REST_FORM];
        value.extend_from_slice(&rest.encode());
        put(database, META, b"rest", &value);
    });
    assert!(matches!(
        refused(&place),
        StoreUnreadable::WholeAndRows { field: "accounts" }
    ));
}

#[test]
fn a_store_with_rows_of_a_kind_this_build_does_not_keep_is_not_opened() {
    let (_dir, place) = spoiled(|database| {
        database
            .keyspace("later", KeyspaceCreateOptions::default)
            .expect("a keyspace");
    });
    let keeper = Keeper::open(&place).expect("an empty keyspace of a later kind is let be");
    assert!(keeper.read_in_key_order().expect("reads").is_some());
    drop(keeper);
    let (_dir, place) = spoiled(|database| put(database, "later", b"k", b"v"));
    let Err(refused) = Keeper::open(&place) else {
        panic!("opened");
    };
    assert!(refused.to_string().contains("later"), "{refused}");
}

#[test]
fn a_store_with_only_rows_and_no_position_is_refused() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    drop(Keeper::open(&place).expect("a store"));
    let database = Database::builder(&place).open().expect("opens");
    put(
        &database,
        "accounts",
        &key_bytes(&String::from("a")),
        &record(&account("a", "d", 1)),
    );
    database
        .persist(fjall::PersistMode::SyncAll)
        .expect("persisted");
    drop(database);
    assert!(matches!(
        refused(&place),
        StoreUnreadable::NoPosition { .. }
    ));
}

/// A node reads a store only from rules 5: below them a state's kinds stand
/// in an order the store does not keep, and a store at rules 4 is refused.
#[test]
fn a_store_below_rules_five_is_refused_to_a_node() {
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = State::from(proto::State {
        rules: 4,
        ..Default::default()
    });
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let Err(refused) = keeper.read() else {
        panic!("a rules-4 store is read");
    };
    assert!(
        matches!(refused, StoreUnreadable::BeforeKeyOrder { rules: 4 }),
        "{refused}"
    );
    assert!(refused.to_string().contains("rules 4"), "{refused}");
    assert!(keeper.read_in_key_order().expect("reads").is_some());
}

/// From rules 5 a state read back from the store is the state itself, order
/// included: the state's own equality, which compares each kind's rows in
/// order, says so, also for rows put out of the order of their keys, which
/// stand in key order from rules 5.
#[test]
fn from_rules_five_a_store_reads_back_as_the_state_order_included() {
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    for issuer in ["a", "b", "c"] {
        let Ok(_) = state.put::<Accounts>(account(issuer, "d", 1));
    }
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let (kept_at, kept) = read(&keeper);
    assert_eq!(kept_at, at(1));
    let Some((_, by_node)) = keeper.read().expect("reads") else {
        panic!("the store holds nothing");
    };
    assert!(by_node == state, "{:?}", by_node.differing_tables(&state));
    assert!(kept == state);

    let mut other = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    for issuer in ["c", "a", "b"] {
        let Ok(_) = other.put::<Accounts>(account(issuer, "d", 1));
    }
    let touched = other.take_touched();
    keeper.keep(&at(2), &touched, &other).expect("kept");
    let Some((_, by_node)) = keeper.read().expect("reads") else {
        panic!("the store holds nothing");
    };
    assert!(
        by_node == other,
        "rows put out of key order stand in key order from rules 5, as read back: {:?}",
        by_node.differing_tables(&other)
    );
    assert!(differing(&by_node, &other).is_empty(), "the same rows");
}

/// Every file under `dir` with where `needle` stands in it.
fn holding(dir: &Path, needle: &[u8]) -> Vec<(std::path::PathBuf, usize)> {
    let mut found = Vec::new();
    let mut left = vec![dir.to_path_buf()];
    while let Some(at) = left.pop() {
        for entry in std::fs::read_dir(&at).expect("a directory") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                left.push(path);
                continue;
            }
            let bytes = std::fs::read(&path).expect("a file");
            if let Some(offset) = bytes
                .windows(needle.len())
                .position(|window| window == needle)
            {
                found.push((path, offset));
            }
        }
    }
    found.sort();
    found
}

/// What a store spoiled under the keeper reads as: refused, or an older
/// keep whole; never the position `at` with rows other than `state`'s.
fn never_wrong(place: &Path, at: &KeptAt, state: &State, before: Option<(&KeptAt, &State)>) {
    let Ok(keeper) = Keeper::open(place) else {
        return;
    };
    match keeper.read_in_key_order() {
        Err(_) => {}
        Ok(None) => assert!(before.is_none(), "a store with a keep reads as empty"),
        Ok(Some((kept_at, kept))) if kept_at == *at => {
            assert!(
                differing(&kept, state).is_empty(),
                "read wrong at its own position"
            );
        }
        Ok(Some((kept_at, kept))) => {
            let Some((before_at, before)) = before else {
                panic!("read at {kept_at:?}, a position never kept");
            };
            assert_eq!(kept_at, *before_at);
            assert!(
                differing(&kept, before).is_empty(),
                "the keep before, read wrong"
            );
        }
    }
}

fn marked(credential: u8) -> proto::AcmeAccount {
    account(
        "https://a-marked-issuer.example",
        "https://a-marked-directory.example",
        credential,
    )
}

/// A byte of a kept value flipped on disk, in the journal or in a table
/// file, is caught by the store's own checksums: the store is refused or
/// reads an older keep, never a wrong row.
#[test]
fn a_kept_value_flipped_on_disk_is_never_read_as_a_row() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().expect("a directory");
        let place = dir.path().join("state");
        let mut keeper = Keeper::open(&place).expect("a store");
        let mut state = start();
        let Ok(_) = state.put::<Accounts>(marked(1));
        let touched = state.take_touched();
        keeper.keep(&at(1), &touched, &state).expect("kept");
        if flushed {
            keeper.flush().expect("flushed");
        }
        drop(keeper);
        let kept = record(&marked(1));
        let found = holding(&place, &kept);
        let spoiled: Vec<_> = found
            .iter()
            .filter(|(path, _)| {
                let journal = path.extension().is_some_and(|extension| extension == "jnl");
                journal != flushed
            })
            .collect();
        assert!(
            !spoiled.is_empty(),
            "the record is in a {} file: {found:?}",
            if flushed { "table" } else { "journal" }
        );
        for (path, offset) in spoiled {
            let mut bytes = std::fs::read(path).expect("a file");
            bytes[offset + kept.len() / 2] ^= 0x01;
            std::fs::write(path, bytes).expect("written");
        }
        never_wrong(&place, &at(1), &state, None);
    }
}

/// The journal cut at the edge of a field of a kept record leaves the keep
/// it was in out whole: the store reads the keep before, or is refused.
#[test]
fn a_kept_value_cut_at_a_fields_edge_is_never_read_as_a_row() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut keeper = Keeper::open(&place).expect("a store");
    let mut state = start();
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    let touched = state.take_touched();
    keeper.keep(&at(1), &touched, &state).expect("kept");
    let before = state.clone();
    let Ok(_) = state.put::<Accounts>(marked(2));
    let touched = state.take_touched();
    keeper.keep(&at(2), &touched, &state).expect("kept");
    drop(keeper);
    let kept = record(&marked(2));
    let found = holding(&place, &kept);
    let (journal, offset) = found
        .iter()
        .find(|(path, _)| path.extension().is_some_and(|extension| extension == "jnl"))
        .expect("the record in the journal");
    let edge = offset + kept.len() - 3;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(journal)
        .expect("the journal");
    file.set_len(edge as u64).expect("cut");
    drop(file);
    never_wrong(&place, &at(2), &state, Some((&at(1), &before)));
}

/// What a keep writes is the store's format, kept for good: each keyspace's
/// keys and values as bytes, a key with a 0x00 in its string and a number
/// key among them, each row's record, the position as its JSON and the
/// rest, each value of `#meta` led by its form. A build of serde, prost,
/// openraft or this crate that changes one byte a store holds fails here.
#[test]
fn the_kept_bytes_are_pinned() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut keeper = Keeper::open(&place).expect("a store");
    let (position, state, touched) = pinned();
    keeper.keep(&position, &touched, &state).expect("kept");
    drop(keeper);
    let database = Database::builder(&place).open().expect("opens");
    assert_eq!(kept_rows(&database), GOLDEN);
    let position = database
        .keyspace(META, KeyspaceCreateOptions::default)
        .expect("a keyspace")
        .get(b"position")
        .expect("reads")
        .expect("a position");
    assert_eq!(
        std::str::from_utf8(&position[1..]).expect("UTF-8"),
        concat!(
            r#"{"applied":{"leader_id":{"term":2,"node_id":5},"index":9},"#,
            r#""membership":{"log_id":{"leader_id":{"term":2,"node_id":5},"index":3},"#,
            r#""membership":{"configs":[[5]],"nodes":{"5":{"addr":"n5:7000"}}}}}"#,
        )
    );
}

/// The state [`the_kept_bytes_are_pinned`] keeps, its position, and what a
/// keep of it writes: every row.
fn pinned() -> (KeptAt, State, Touched) {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let Ok(_) = state.put::<Accounts>(account("a\0b", "d", 7));
    append(&mut state, "x");
    let touched = state.take_touched();
    let position = KeptAt {
        applied: at(9).applied,
        membership: StoredMembershipOf::<Types>::new(
            at(3).applied,
            MembershipOf::<Types>::new(
                vec![BTreeSet::from([5])],
                BTreeMap::from([(5, BasicNode::new("n5:7000"))]),
            )
            .expect("a membership"),
        ),
    };
    (position, state, touched)
}

/// Every row of every keyspace of `database`, as keyspace, key and value in
/// hexadecimal, in order.
fn kept_rows(database: &Database) -> Vec<String> {
    let mut kept = Vec::new();
    for name in database.list_keyspace_names() {
        let keyspace = database
            .keyspace(&name, KeyspaceCreateOptions::default)
            .expect("a keyspace");
        for row in keyspace.iter() {
            let (key, value) = row.into_inner().expect("reads");
            kept.push(format!("{} {} {}", &*name, hex(&key), hex(&value)));
        }
    }
    kept.sort();
    kept
}

/// The stores checked in under cluster/tests/kept-golden, each named for the
/// commit whose keeper and fjall wrote it with [`write_a_golden_store`]: its
/// journal and the tables a flush wrote.
fn golden_stores() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/kept-golden")
}

fn copied(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("a directory");
    for entry in std::fs::read_dir(from).expect("a directory to copy") {
        let entry = entry.expect("an entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("a type").is_dir() {
            copied(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copied");
        }
    }
}

#[test]
#[ignore = "writes a golden store into VIRTAX_GOLDEN_OUT; run it at the commit it is named for"]
fn write_a_golden_store() {
    let out = PathBuf::from(
        std::env::var("VIRTAX_GOLDEN_OUT").expect("VIRTAX_GOLDEN_OUT names a directory"),
    );
    let mut keeper = Keeper::open(&out).expect("a store");
    let (position, state, touched) = pinned();
    keeper.keep(&position, &touched, &state).expect("kept");
    keeper.flush().expect("its tables written");
}

/// A store an earlier keeper and fjall wrote opens with this build, reads
/// back as the state it kept, position included, and holds the same bytes:
/// a fjall that can no longer read its files, or reads them otherwise,
/// fails here before a node meets such a store.
#[test]
fn every_golden_store_reads_back_as_it_was_kept() {
    let mut stores: Vec<PathBuf> = std::fs::read_dir(golden_stores())
        .expect("tests/kept-golden is there")
        .map(|entry| entry.expect("an entry").path())
        .filter(|path| path.is_dir())
        .collect();
    stores.sort();
    assert!(!stores.is_empty(), "at least one golden store");
    let (position, state, _) = pinned();
    for golden in stores {
        let dir = tempfile::tempdir().expect("a directory");
        let place = dir.path().join("state");
        copied(&golden, &place);
        let keeper = Keeper::open(&place)
            .unwrap_or_else(|error| panic!("{}: opens: {error}", golden.display()));
        let (kept_at, kept) = keeper
            .read()
            .unwrap_or_else(|error| panic!("{}: reads: {error}", golden.display()))
            .unwrap_or_else(|| panic!("{}: holds a state", golden.display()));
        assert_eq!(kept_at, position, "{}", golden.display());
        assert!(kept == state, "{}: the state kept", golden.display());
        drop(keeper);
        let database = Database::builder(&place).open().expect("opens");
        assert_eq!(kept_rows(&database), GOLDEN, "{}", golden.display());
    }
}

/// The store [`the_kept_bytes_are_pinned`] writes, one line a row:
/// keyspace, key and value, the bytes in hexadecimal.
const GOLDEN: &[&str] = &[
    "#meta 706f736974696f6e 017b226170706c696564223a7b226c65616465725f6964223a7b227465726d223a322c226e6f64655f6964223a357d2c22696e646578223a397d2c226d656d62657273686970223a7b226c6f675f6964223a7b226c65616465725f6964223a7b227465726d223a322c226e6f64655f6964223a357d2c22696e646578223a337d2c226d656d62657273686970223a7b22636f6e66696773223a5b5b355d5d2c226e6f646573223a7b2235223a7b2261646472223a226e353a37303030227d7d7d7d7d",
    "#meta 72657374 01b80205",
    "accounts 6100ff620000 0a036100621201641a0107",
    "numbered 0000000000000000 0a0178",
];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A store received whole takes the place of the one kept: the node reads
/// the received state from the place. A stop after the kept store was moved
/// aside and before the received one was put in is put right at the next
/// start: the kept store is put back, and nothing beside the place is left.
#[test]
fn a_store_received_takes_the_place_of_the_kept_one_and_a_stop_between_is_put_right() {
    let dir = tempfile::tempdir().expect("a directory");
    let place = dir.path().join("state");
    let mut kept = start();
    let Ok(_) = kept.put::<Accounts>(account("a", "d", 1));
    let mut keeper = Keeper::open(&place).expect("a store");
    keeper
        .keep(&at(1), &kept.take_touched(), &kept)
        .expect("kept");
    drop(keeper);

    let received = dir.path().join("state.receiving");
    let mut sent = start();
    let Ok(_) = sent.put::<Accounts>(account("b", "e", 2));
    let mut receiving = Keeper::open(&received).expect("a store received");
    receiving
        .keep(&at(9), &sent.take_touched(), &sent)
        .expect("written");
    drop(receiving);
    let installed = Keeper::installed_from(&place, &received).expect("installed");
    let (position, state) = read(&installed);
    assert_eq!(position, at(9));
    assert!(differing(&state, &sent).is_empty(), "the state received");
    assert!(
        !received.try_exists().expect("looked"),
        "nothing left where it came"
    );
    let old = dir.path().join("state.old");
    assert!(!old.try_exists().expect("looked"), "nothing left beside");
    drop(installed);

    std::fs::rename(&place, &old).expect("the kept store moved aside, as a stop leaves it");
    Keeper::recovered(&place).expect("put right");
    let keeper = Keeper::open(&place).expect("opens");
    let (position, _) = read(&keeper);
    assert_eq!(position, at(9), "the store moved aside is put back");
    assert!(!old.try_exists().expect("looked"));
}

/// Every kind held as a table is kept apart from the rest: as rows of its
/// own, or as the places' runs.
#[test]
fn every_kind_held_as_a_table_is_kept_apart_from_the_rest() {
    let apart: BTreeSet<&str> = super::super::keeper::apart().into_iter().collect();
    let held: BTreeSet<&str> = proto::HELD_FIELDS.iter().copied().collect();
    assert_eq!(
        held.difference(&apart).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "kinds held as tables that a keep writes whole with the rest"
    );
    assert_eq!(
        apart.difference(&held).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "kinds kept apart that are no table"
    );
}

/// The field numbers of the agreed state a message's bytes hold.
fn fields_in(mut bytes: &[u8]) -> BTreeSet<u32> {
    let mut found = BTreeSet::new();
    while !bytes.is_empty() {
        let (number, wire) = prost::encoding::decode_key(&mut bytes).expect("a key");
        found.insert(number);
        prost::encoding::skip_field(
            wire,
            number,
            &mut bytes,
            prost::encoding::DecodeContext::default(),
        )
        .expect("a field");
    }
    found
}

/// From the fifth rules, a keep of a state with a thing of each ordered kind
/// writes every row it touched as a row, counts them, and writes no field
/// of a kind held as a table in the rest.
#[test]
fn the_rest_a_keep_writes_holds_no_kind_held_as_a_table() {
    use virtax_machine::proto as model;
    let dir = tempfile::tempdir().expect("a directory");
    let mut keeper = Keeper::open(&dir.path().join("state")).expect("a store");
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let _ = state.take_touched();
    let Ok(_) = state.put::<super::super::Machines>(proto::Placed {
        id: String::from("mch_1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<super::super::Points>(model::Point {
        id: String::from("pnt_1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<super::super::Disks>(model::Disk {
        id: String::from("dsk_1"),
        ..Default::default()
    });
    let Ok(_) = state.put::<Accounts>(account("a", "d", 1));
    let touched = state.take_touched();
    let wrote = keeper.keep(&at(1), &touched, &state).expect("kept");
    assert_eq!(
        wrote.put,
        touched_rows(&touched),
        "a keep counts every row it writes: {wrote:?}"
    );
    assert!(
        wrote.put >= 4,
        "the machine, the point, the disk and the account at least: {wrote:?}"
    );
    let held: BTreeMap<u32, &str> = proto::STATE_FIELDS
        .iter()
        .filter(|(name, _)| proto::HELD_FIELDS.contains(name))
        .map(|(name, number)| (*number, *name))
        .collect();
    let rest = state.encode_but(&super::super::keeper::apart());
    let whole: Vec<&str> = fields_in(&rest)
        .into_iter()
        .filter_map(|number| held.get(&number).copied())
        .collect();
    assert_eq!(
        whole,
        Vec::<&str>::new(),
        "kinds held as tables written whole with the rest at every keep"
    );
    let Some((_, kept)) = keeper.read().expect("reads") else {
        panic!("the store holds nothing");
    };
    assert!(kept == state, "{:?}", kept.differing_tables(&state));
}

/// The cluster's id and its license are kept, and read back as they were:
/// none of either, and both given.
#[test]
fn the_cluster_s_id_and_license_are_kept_and_read_back() {
    for (id, license) in [(None, None), (Some([7; 16]), Some("virtax-lic1_text"))] {
        let dir = tempfile::tempdir().expect("a directory");
        let place = dir.path().join("state");
        let mut keeper = Keeper::open(&place).expect("a store");
        let mut state = start();
        if let Some(id) = id {
            state.set_id(id);
        }
        state.set_license(license.map(String::from));
        let touched = state.take_touched();
        keeper.keep(&at(1), &touched, &state).expect("kept");
        drop(keeper);
        let keeper = Keeper::open(&place).expect("opens again");
        let (_, kept) = read(&keeper);
        assert_eq!((kept.id(), kept.license()), (id, license));
        drop(keeper);
        let mut keeper = Keeper::open(&place).expect("opens again");
        let mut state = kept;
        state.set_license(None);
        let touched = state.take_touched();
        keeper.keep(&at(2), &touched, &state).expect("kept");
        drop(keeper);
        let keeper = Keeper::open(&place).expect("opens again");
        let (_, kept) = read(&keeper);
        assert_eq!((kept.id(), kept.license()), (id, None), "a license removed");
    }
}

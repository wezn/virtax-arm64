//! A state sent row by row from one build to another, through files: the
//! hooks `worker/try/snapshot-across` runs in this build and in an older one
//! (it adds this file to the older build's tree), so that a state sent by
//! either is taken by the other. A state at rules 5 whose pool's places are
//! held as runs: a new cluster raised to 5, then the generated log at 5. The
//! sender writes its rows and the state itself; the receiver writes the rows
//! into a store of its own, reads it as a learner installs it, and holds it
//! to the sender's state. Each hook runs only when its directory is named.

#![allow(deprecated, reason = "the harness's modules build agreed states whole")]

use std::io::{Read, Write};
use std::path::Path;

use super::same_tests::generator;
use super::*;
use crate::proto;

fn put(into: &mut impl Write, bytes: &[u8]) {
    into.write_all(&(bytes.len() as u64).to_be_bytes())
        .expect("written");
    into.write_all(bytes).expect("written");
}

fn take(from: &mut impl Read) -> Option<Vec<u8>> {
    let mut length = [0u8; 8];
    from.read_exact(&mut length).ok()?;
    let mut bytes = vec![0u8; usize::try_from(u64::from_be_bytes(length)).ok()?];
    from.read_exact(&mut bytes).expect("a whole field");
    Some(bytes)
}

/// The state the hooks send: a new cluster raised to 5 and the generated
/// log at 5 applied to it.
fn sent() -> State {
    let mut state = State::default();
    let raise = proto::Change {
        change: Some(proto::change::Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 5,
            judged: Vec::new(),
        })),
    };
    let _ = apply::apply_to(&mut state, raise);
    for change in generator::generated(7, 300, 5) {
        let _ = apply::apply_to(&mut state, change);
    }
    state
}

#[test]
#[ignore = "run by worker/try/snapshot-across"]
fn send_rows_across() {
    let Some(into) = std::env::var_os("VIRTAX_ACROSS_SEND") else {
        return;
    };
    let into = Path::new(&into);
    let state = sent();
    std::fs::write(into.join("state"), state.encode()).expect("the state written");
    let mut rows = std::fs::File::create(into.join("rows")).expect("the rows' file");
    crate::state::each_row(&state, |kind, key, record| {
        put(&mut rows, kind.as_bytes());
        put(&mut rows, &key);
        put(&mut rows, &record);
        true
    });
    println!("virtax-try: sent {} places in runs", state.segments().len());
}

#[test]
#[ignore = "run by worker/try/snapshot-across"]
fn receive_rows_across() {
    let Some(from) = std::env::var_os("VIRTAX_ACROSS_RECEIVE") else {
        return;
    };
    let from = Path::new(&from);
    let mut file = std::fs::File::open(from.join("rows")).expect("the rows' file");
    let mut rows = Vec::new();
    let mut summed = crate::state::Summed::new();
    let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    while let Some(kind) = take(&mut file) {
        let kind = String::from_utf8(kind).expect("a kind's name");
        let key = take(&mut file).expect("a key");
        let record = take(&mut file).expect("a record");
        summed.add(&kind, &key, &record);
        *counts.entry(kind.clone()).or_default() += 1;
        rows.push((kind, key, record));
    }
    let directory = tempfile::tempdir().expect("a directory");
    let at = directory.path().join("receiving");
    let mut receiving = Keeper::receive(&at).expect("receiving");
    receiving.rows(rows).expect("the rows written");
    receiving
        .finish(&KeptAt::default(), &counts, &summed.finish())
        .expect("the store finished");
    let keeper = Keeper::open(&at).expect("the store opens");
    let read = match keeper.read() {
        Ok(Some((_, read))) => read,
        Ok(None) => panic!("the store received holds no state"),
        Err(unreadable) => panic!("the store received is refused: {unreadable}"),
    };
    let state = State::decode(&std::fs::read(from.join("state")).expect("the state"))
        .expect("the sender's state reads");
    assert!(read == state, "the state received is not the sender's");
    println!("virtax-try: received and read back as the sender's state");
}

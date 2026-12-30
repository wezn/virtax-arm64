//! Who said what a machine waits for while it arrives, from the fourteenth
//! rules.

use super::kinds::Feeds;
use super::table::{Field, Kind, NoIndexes};
use crate::proto;

/// What each of a machine's two workers last said it waits for, while the
/// machine arrives, by machine: the worker it arrives from and the one it is
/// on each say their own words, and a worker that says nothing more takes
/// out its own words alone. The record's alone: no caller is shown it. A
/// machine's row goes once it arrives no more (`apply::change_machine`).
pub struct WaitingSaid;

impl Field for WaitingSaid {
    const FIELD: &'static str = "waiting_said";
    type Key = String;
    type Row = proto::WaitingSaid;
}

impl Kind for WaitingSaid {
    type Indexes = NoIndexes;

    fn key(row: &proto::WaitingSaid) -> String {
        row.machine.clone()
    }
}

impl Feeds for WaitingSaid {}

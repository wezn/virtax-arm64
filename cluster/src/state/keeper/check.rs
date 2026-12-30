//! The check of the store a part at a time, off the apply step: right
//! after a keep, a part of one kind (the rows of a key range, at most
//! [`PART`] of them) is read from one snapshot of the store and compared
//! with the same range of the version that keep wrote, the version the
//! store's position stands for. The position is read in the same snapshot
//! as the rows, so that a part is never compared with the version of
//! another position: when they differ nothing is compared. A part that
//! differs is said loudly and written again from the version in one write
//! of the store, with the same position, so that a store read back is still
//! the state at that position.
//!
//! Where the check goes on is kept in `#meta` under `check`, form 1, then
//! as JSON the kind's field and the key bytes of the last row of the last
//! part checked of it: a restart goes on, not over. The kinds are checked
//! in the order of [`kept!`](super::super::keys)'s list, each from its
//! first key to its last, then the first again.

use std::io;
use std::ops::Bound;

use fjall::{Keyspace, PersistMode, Readable, Slice};

use super::super::State;
use super::super::keys::{
    EachKept, KEPT, Kept, KeptRows, each_kept, from_key_bytes, from_record, key_bytes, record,
};
use super::{Keeper, KeptAt, POSITION, StoreUnreadable, formed, io as fjall_io, unformed};

/// The key in [`META`](super::META) of where the check goes on.
const CURSOR: &[u8] = b"check";
/// The first byte of the cursor's value: its form.
pub(crate) const CURSOR_FORM: u8 = 1;

/// The most rows of a kind a step of the check reads, of the store and of
/// the version each.
pub(crate) const PART: usize = 1_024;

/// Where the check goes on: the kind, by its field, and the key bytes of
/// the last row checked of it, none before its first.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Cursor {
    field: String,
    after: Option<Vec<u8>>,
}

impl Cursor {
    fn first() -> Self {
        Self::at_start_of(0)
    }

    fn at_start_of(kind: usize) -> Self {
        Self {
            field: KEPT[kind % KEPT.len()].to_owned(),
            after: None,
        }
    }

    /// The cursor after a part of this kind that ended at `end`: the next
    /// kind's first row when it ran to the kind's end.
    fn past(&self, end: Option<Vec<u8>>) -> Self {
        match end {
            Some(end) => Self {
                field: self.field.clone(),
                after: Some(end),
            },
            None => {
                let at = KEPT.iter().position(|field| *field == self.field);
                Self::at_start_of(at.map_or(0, |at| at + 1))
            }
        }
    }
}

/// What a step of the check did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Checked {
    /// The store holds nothing yet.
    Empty,
    /// The store stands at another position than the version given:
    /// nothing was compared, and the check goes on where it was.
    Elsewhere,
    /// A part was compared.
    Part(Part),
}

/// A part compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Part {
    /// The kind's field.
    pub(crate) field: &'static str,
    /// The key bytes after which the part starts, none from the first.
    pub(crate) after: Option<Vec<u8>>,
    /// The key bytes of its last row, none to the end of the kind.
    pub(crate) end: Option<Vec<u8>>,
    /// The rows read of the store.
    pub(crate) stored: usize,
    /// The rows read of the version.
    pub(crate) held: usize,
    /// The keys whose rows differed: each was written again from the
    /// version, or taken out where the version has none.
    pub(crate) differing: Vec<Vec<u8>>,
}

impl Keeper {
    /// One step of the check, with [`PART`] rows: `version` is the state at
    /// `at`, the version the last keep wrote.
    pub(crate) fn check(&self, at: &KeptAt, version: &State) -> io::Result<Checked> {
        self.check_rows(at, version, PART)
    }

    /// One step of the check, at most `rows` rows a part.
    pub(crate) fn check_rows(
        &self,
        at: &KeptAt,
        version: &State,
        rows: usize,
    ) -> io::Result<Checked> {
        let rows = rows.max(1);
        let snapshot = self.database.snapshot();
        let Some(position) = snapshot.get(&self.meta, POSITION).map_err(fjall_io)? else {
            return Ok(Checked::Empty);
        };
        let kept_at: KeptAt =
            serde_json::from_slice(unformed("position", super::POSITION_FORM, &position)?)
                .map_err(StoreUnreadable::from)?;
        if kept_at != *at {
            return Ok(Checked::Elsewhere);
        }
        let cursor = Self::cursor_in(&snapshot, &self.meta);
        let mut checking = Checking {
            keeper: self,
            snapshot: &snapshot,
            version,
            cursor: &cursor,
            rows,
            part: None,
        };
        each_kept(&mut checking).map_err(fjall_io)?;
        let part = checking.part.unwrap_or_else(|| Part {
            field: KEPT[0],
            after: None,
            end: None,
            stored: 0,
            held: 0,
            differing: Vec::new(),
        });
        let next = match KEPT.contains(&cursor.field.as_str()) {
            true => cursor.past(part.end.clone()),
            false => Cursor::first(),
        };
        let next = serde_json::to_vec(&next).map_err(io::Error::other)?;
        let durability = match part.differing.is_empty() {
            true => PersistMode::Buffer,
            false => PersistMode::SyncAll,
        };
        let mut batch = self.database.batch().durability(Some(durability));
        if !part.differing.is_empty() {
            tracing::error!(
                kind = part.field,
                rows = part.differing.len(),
                keys = ?part.differing,
                "the store differs from the state at its position; the part is written again"
            );
            self.written_again(&mut batch, &snapshot, version, &part)?;
            batch.insert(&self.meta, POSITION, position);
        }
        batch.insert(&self.meta, CURSOR, formed(CURSOR_FORM, &next));
        batch.commit().map_err(fjall_io)?;
        Ok(Checked::Part(part))
    }

    /// Where the check goes on, as `snapshot` holds it: from the first kind
    /// when it holds none, or one this build does not read.
    fn cursor_in(snapshot: &fjall::Snapshot, meta: &Keyspace) -> Cursor {
        snapshot
            .get(meta, CURSOR)
            .ok()
            .flatten()
            .and_then(|value| {
                let value = unformed("check", CURSOR_FORM, &value).ok()?;
                serde_json::from_slice::<Cursor>(value).ok()
            })
            .filter(|cursor| KEPT.contains(&cursor.field.as_str()))
            .unwrap_or_else(Cursor::first)
    }

    /// Puts in `batch` the part `part` written again from `version`: every
    /// row the store holds in its range taken out, every row the version
    /// holds there put.
    fn written_again(
        &self,
        batch: &mut fjall::OwnedWriteBatch,
        snapshot: &fjall::Snapshot,
        version: &State,
        part: &Part,
    ) -> io::Result<()> {
        let mut writing = Rewriting {
            keeper: self,
            snapshot,
            version,
            part,
            batch,
        };
        each_kept(&mut writing)
    }

    /// Writes `value` under `key` of the kind `field` straight into the
    /// store, past every keep: for the tests of the check, which must find
    /// it.
    #[cfg(test)]
    pub(crate) fn spoil(&self, field: &str, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        let keyspace = &self.kinds[field];
        match value {
            Some(value) => keyspace.insert(key, value).map_err(fjall_io),
            None => keyspace.remove(key).map_err(fjall_io),
        }
    }
}

/// The range of a part's keys after `after`, to `end` when there is one.
fn range(after: Option<&[u8]>, end: Option<&[u8]>) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    (
        after.map_or(Bound::Unbounded, |after| Bound::Excluded(after.to_vec())),
        end.map_or(Bound::Unbounded, |end| Bound::Included(end.to_vec())),
    )
}

/// The key bytes of the last row read when `read` is a whole part of
/// `rows` rows, none when the kind ended before.
fn last<T>(read: &[(Vec<u8>, T)], rows: usize) -> Option<Vec<u8>> {
    match read.len() == rows {
        true => read.last().map(|(key, _)| key.clone()),
        false => None,
    }
}

struct Checking<'a> {
    keeper: &'a Keeper,
    snapshot: &'a fjall::Snapshot,
    version: &'a State,
    cursor: &'a Cursor,
    rows: usize,
    part: Option<Part>,
}

impl EachKept for Checking<'_> {
    type Error = fjall::Error;

    fn kind<K: Kept>(&mut self) -> Result<(), fjall::Error> {
        if K::FIELD != self.cursor.field {
            return Ok(());
        }
        let after_key = self
            .cursor
            .after
            .as_deref()
            .and_then(|after| from_key_bytes::<K::Key>(after).ok());
        let after = after_key.as_ref().map(key_bytes);
        let keyspace = &self.keeper.kinds[K::FIELD];
        let mut stored: Vec<(Vec<u8>, Slice)> = Vec::new();
        for kept in self
            .snapshot
            .range(keyspace, range(after.as_deref(), None))
            .take(self.rows)
        {
            let (key, value) = kept.into_inner()?;
            stored.push((key.to_vec(), value));
        }
        let held: Vec<_> = self
            .version
            .holding::<K>()
            .keyed_after(after_key.as_ref())
            .take(self.rows)
            .map(|(key, row)| (key_bytes(&key), (key, row)))
            .collect();
        let end = match (last(&stored, self.rows), last(&held, self.rows)) {
            (None, None) => None,
            (Some(end), None) | (None, Some(end)) => Some(end),
            (Some(one), Some(two)) => Some(one.min(two)),
        };
        let within = |key: &Vec<u8>| end.as_ref().is_none_or(|end| key <= end);
        stored.retain(|(key, _)| within(key));
        let held: Vec<_> = held.into_iter().filter(|(key, _)| within(key)).collect();
        let mut differing = Vec::new();
        let (mut one, mut two) = (stored.iter().peekable(), held.iter().peekable());
        loop {
            match (one.peek(), two.peek()) {
                (None, None) => break,
                (Some((key, _)), None) => {
                    differing.push(key.clone());
                    one.next();
                }
                (None, Some((key, _))) => {
                    differing.push(key.clone());
                    two.next();
                }
                (Some((kept, value)), Some((key, row))) => match kept.cmp(key) {
                    std::cmp::Ordering::Less => {
                        differing.push(kept.clone());
                        one.next();
                    }
                    std::cmp::Ordering::Greater => {
                        differing.push(key.clone());
                        two.next();
                    }
                    std::cmp::Ordering::Equal => {
                        // The row as a load reads it back: what its key holds
                        // and its bytes do not (a region's ordinal) given back.
                        let (typed, row) = row;
                        let stored = from_record::<K::Row>(&value[..])
                            .ok()
                            .map(|stored| <K::Holding as KeptRows>::kept_under(typed, stored));
                        if stored.as_ref() != Some(*row) {
                            differing.push(key.clone());
                        }
                        one.next();
                        two.next();
                    }
                },
            }
        }
        self.part = Some(Part {
            field: K::FIELD,
            after,
            end,
            stored: stored.len(),
            held: held.len(),
            differing,
        });
        Ok(())
    }
}

struct Rewriting<'a> {
    keeper: &'a Keeper,
    snapshot: &'a fjall::Snapshot,
    version: &'a State,
    part: &'a Part,
    batch: &'a mut fjall::OwnedWriteBatch,
}

impl EachKept for Rewriting<'_> {
    type Error = io::Error;

    fn kind<K: Kept>(&mut self) -> io::Result<()> {
        if K::FIELD != self.part.field {
            return Ok(());
        }
        let keyspace = &self.keeper.kinds[K::FIELD];
        let range = range(self.part.after.as_deref(), self.part.end.as_deref());
        for kept in self.snapshot.range(keyspace, range) {
            self.batch.remove(keyspace, kept.key().map_err(fjall_io)?);
        }
        let after = self
            .part
            .after
            .as_deref()
            .and_then(|after| from_key_bytes::<K::Key>(after).ok());
        for (key, row) in self.version.holding::<K>().keyed_after(after.as_ref()) {
            let key = key_bytes(&key);
            if self.part.end.as_ref().is_some_and(|end| key > *end) {
                break;
            }
            let record = record(row);
            super::bounds::row(K::FIELD, &key, &record)?;
            self.batch.insert(keyspace, key, record);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

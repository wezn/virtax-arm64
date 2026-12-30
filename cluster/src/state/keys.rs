//! A kind's key as the bytes a store keeps it under, and a row as the record
//! it keeps under that key. Both are a format: from rules 5 they are on disk
//! for good, and a store written by one build is read by every build after.
//!
//! A key is written part by part: a number as its eight bytes with the
//! larger end first; a string or a run of bytes as its bytes, each 0x00 of
//! them written 0x00 0xFF, then 0x00 0x00 to end it; a key of several parts
//! as each part in turn; a key that is one of several shapes as one byte
//! that names the shape, then the shape's parts. Every part says where it
//! ends, so the bytes of a key sort as the key does, and a key is read back
//! from its bytes alone.
//!
//! A row's record is the row's message as prost encodes it, with no field
//! number and no length before it: what the whole agreed state's encode
//! writes for the row inside its kind's field, write by write (see
//! [`record`]: a record is not canonical).

use prost::Message;

use super::kinds::{Feeds, Holding, Registered};
use super::table::{Field, Kind, Table};

/// A key that is written as bytes which sort as the key does. Implemented
/// in this file alone (it is sealed): a key type of its own leaves joins
/// [`key_leaves!`]'s list, which a test holds to the property tests.
///
/// What writes every key of a kind again, since the bytes kept no longer
/// read as its keys or no longer sort as they do:
/// - a part appended to its key (old bytes are unended or short) or taken
///   from it (old bytes leave bytes trailing);
/// - its key's type changed for one of another form: a number read as a
///   string leaves bytes trailing, a string read as a number is short. A
///   string and a run of bytes share one form and one order, so between
///   them nothing is written again: a string read as bytes is the same key,
///   and bytes read as a string are refused unless every key kept is UTF-8;
/// - a number made wider or narrower: every number part is a `u64`, and
///   bytes of another width are short or leave bytes trailing;
/// - a shape's tag changed: old bytes read, with no error, as the shape that
///   now has the tag. Nothing in a read can tell; what stops it is the test
///   that names each tag as its byte, so tags are fixed for good;
/// - two parts of one type swapped: old bytes read, with no error, with the
///   two meanings swapped. Nothing in a read or in a test of the bytes can
///   tell: a key's parts keep their order for good;
/// - the key type's `Ord` changed, as by a shape declared between two others
///   (tags are given in the order of `Ord`, so a new shape is declared last
///   with the next tag): the bytes no longer sort as the keys, which the
///   key type's property test finds.
///
/// What writes nothing again: a new kind, a keyspace that starts empty, and
/// a new key type.
pub(crate) trait KeyBytes: sealed::Sealed + Ord + Sized {
    /// Appends this key's bytes to `into`.
    fn write_key(&self, into: &mut Vec<u8>);

    /// Reads one key from the front of `from`, leaving what follows it.
    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread>;
}

/// Why bytes are not a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum KeyUnread {
    #[error("a key's number needs 8 bytes and {left} are left")]
    Short { left: usize },
    #[error("a key's string or bytes are not ended by 0x00 0x00")]
    Unended,
    #[error(
        "a key's string or bytes hold 0x00 followed by {after:#04x}, which is neither 0xff nor the end"
    )]
    Escape { after: u8 },
    #[error("a key's string is not UTF-8")]
    NotUtf8,
    #[error("a key's shape {tag:#04x} is none this build knows")]
    Shape { tag: u8 },
    #[error("{left} bytes are left after the key")]
    Trailing { left: usize },
}

mod sealed {
    pub trait Sealed {}
}

/// The key types that are no tuple of others, each sealed here: a test holds
/// every one of them to a property test.
macro_rules! key_leaves {
    ($($leaf:ty),+ $(,)? $(; #[cfg(test)] tests: $($test:ty),+ $(,)?)?) => {
        $(impl sealed::Sealed for $leaf {})+
        $($(#[cfg(test)] impl sealed::Sealed for $test {})+)?

        /// Each key type of [`key_leaves!`]'s list, and its name.
        #[cfg(test)]
        pub(super) const KEY_LEAVES: &[(fn() -> std::any::TypeId, fn() -> &'static str)] = &[
            $((std::any::TypeId::of::<$leaf>, std::any::type_name::<$leaf>),)+
            $($((std::any::TypeId::of::<$test>, std::any::type_name::<$test>),)+)?
        ];
    };
}

key_leaves!(
    u64,
    String,
    Vec<u8>,
    super::LayerKey;
    #[cfg(test)] tests:
    Shaped,
);

/// Out of the list on purpose: it breaks the rule of shapes, for the test
/// that shows what that does.
#[cfg(test)]
impl sealed::Sealed for Grown {}

impl<A: sealed::Sealed, B: sealed::Sealed> sealed::Sealed for (A, B) {}
impl<A: sealed::Sealed, B: sealed::Sealed, C: sealed::Sealed> sealed::Sealed for (A, B, C) {}

/// The bytes `key` is kept under.
pub(crate) fn key_bytes<K: KeyBytes>(key: &K) -> Vec<u8> {
    let mut bytes = Vec::new();
    key.write_key(&mut bytes);
    bytes
}

/// The key kept under `bytes`, which must hold that key and nothing else.
pub(crate) fn from_key_bytes<K: KeyBytes>(bytes: &[u8]) -> Result<K, KeyUnread> {
    let mut left = bytes;
    let key = K::read_key(&mut left)?;
    match left.len() {
        0 => Ok(key),
        left => Err(KeyUnread::Trailing { left }),
    }
}

impl KeyBytes for u64 {
    fn write_key(&self, into: &mut Vec<u8>) {
        into.extend_from_slice(&self.to_be_bytes());
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        let Some((number, rest)) = from.split_first_chunk::<8>() else {
            return Err(KeyUnread::Short { left: from.len() });
        };
        *from = rest;
        Ok(u64::from_be_bytes(*number))
    }
}

const END: u8 = 0x00;
const ESCAPED: u8 = 0xFF;

fn write_run(run: &[u8], into: &mut Vec<u8>) {
    into.reserve(run.len() + 2);
    for byte in run {
        into.push(*byte);
        if *byte == END {
            into.push(ESCAPED);
        }
    }
    into.extend_from_slice(&[END, END]);
}

fn read_run(from: &mut &[u8]) -> Result<Vec<u8>, KeyUnread> {
    let mut run = Vec::new();
    let mut left = from.iter();
    loop {
        match left.next() {
            None => return Err(KeyUnread::Unended),
            Some(&END) => match left.next() {
                Some(&END) => break,
                Some(&ESCAPED) => run.push(END),
                Some(&after) => return Err(KeyUnread::Escape { after }),
                None => return Err(KeyUnread::Unended),
            },
            Some(&byte) => run.push(byte),
        }
    }
    *from = left.as_slice();
    Ok(run)
}

impl KeyBytes for Vec<u8> {
    fn write_key(&self, into: &mut Vec<u8>) {
        write_run(self, into);
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        read_run(from)
    }
}

impl KeyBytes for String {
    fn write_key(&self, into: &mut Vec<u8>) {
        write_run(self.as_bytes(), into);
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        String::from_utf8(read_run(from)?).map_err(|_| KeyUnread::NotUtf8)
    }
}

impl<A: KeyBytes, B: KeyBytes> KeyBytes for (A, B) {
    fn write_key(&self, into: &mut Vec<u8>) {
        self.0.write_key(into);
        self.1.write_key(into);
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        Ok((A::read_key(from)?, B::read_key(from)?))
    }
}

impl<A: KeyBytes, B: KeyBytes, C: KeyBytes> KeyBytes for (A, B, C) {
    fn write_key(&self, into: &mut Vec<u8>) {
        self.0.write_key(into);
        self.1.write_key(into);
        self.2.write_key(into);
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        Ok((A::read_key(from)?, B::read_key(from)?, C::read_key(from)?))
    }
}

/// The record `row` is kept as. It is not canonical: a row with a protobuf
/// map in it, at any depth (a machine's labels, a store's sealed secrets),
/// is written with the map's entries in the order of a hash map, which is
/// not the same on every node nor at every write, so records are compared as
/// the rows they decode to, never as bytes, between nodes or between writes.
///
/// Read back ([`from_record`]), a field the build does not know is dropped,
/// as the whole state's decode drops it. A record cut at the edge of a
/// field, or followed by bytes that make a whole field, reads as another
/// row, not as an error: the store's own framing and checksum must guard
/// every record it keeps, which the keeper requires of its store. An empty
/// record is a row of defaults: whether a row is there is said by its key
/// alone.
pub(crate) fn record<R: Message>(row: &R) -> Vec<u8> {
    row.encode_to_vec()
}

/// The row kept as `record`.
pub(crate) fn from_record<R: Message + Default>(record: &[u8]) -> Result<R, prost::DecodeError> {
    R::decode(record)
}

/// A kind held in [`super::Tables`] that a store keeps row by row: its key
/// is written as [`KeyBytes`], and its holding gives each row with its key
/// and is made again from rows read in key order. Only [`kept!`]'s list
/// implements it; a kind held and not listed there is kept whole with the
/// rest.
///
/// A store keeps no order of its own: a kind read back stands in the order
/// of its keys. Below rules 5 a table stands in the order its rows were
/// first put, which reaches outcomes (members are walked in the order they
/// joined, which breaks placement ties; volumes in the order the state
/// lists them) and which no store can give back, so a store is read only
/// for a state at rules 5 or above, and the keeper refuses one below. From
/// rules 5 every table stands in the order of its keys, in memory as in the
/// store, and an order that decides an outcome is carried by the rows
/// themselves: the frame of that raise is not this module's.
pub(crate) trait Kept: Registered<Holding: KeptRows> + Field<Key: KeyBytes> {}

type KeyOf<H> = <<H as Holding>::Kind as Field>::Key;
type RowOf<H> = <<H as Holding>::Kind as Field>::Row;

/// A holding whose rows a store keeps under their keys.
pub(crate) trait KeptRows: Holding {
    /// Every row with its key: a walk of the whole kind.
    fn keyed(&self) -> impl Iterator<Item = (KeyOf<Self>, &RowOf<Self>)>;

    /// The rows with their keys after `after` (from the first when none),
    /// in key order, each read as it is asked for: for the check of a store
    /// a part at a time ([`super::keeper`]), which reads no more of a kind
    /// than a part. A walk up to `after` but where a holding says better.
    fn keyed_after(
        &self,
        after: Option<&KeyOf<Self>>,
    ) -> impl Iterator<Item = (KeyOf<Self>, &RowOf<Self>)> {
        let after = after.cloned();
        self.keyed()
            .filter(move |(key, _)| after.as_ref().is_none_or(|after| key > after))
    }

    /// The holding of `rows`, each under the key a store kept it under, in
    /// key order; refused when a row is not one the holding can have under
    /// its key.
    fn from_keyed(rows: Vec<(KeyOf<Self>, RowOf<Self>)>) -> Result<Self, NotHeld>;

    /// A row a store kept under `key`, read back from its bytes as a load
    /// reads it ([`Self::from_keyed`]): given back what its key holds and its
    /// bytes do not.
    fn kept_under(key: &KeyOf<Self>, row: RowOf<Self>) -> RowOf<Self> {
        let _ = key;
        row
    }
}

/// Why rows a store kept under their keys are not a holding.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NotHeld {
    #[error("the row kept under key {key} has key {own}")]
    OtherKey { key: String, own: String },
    #[error("the row kept under key {key} has no key")]
    NoKey { key: String },
    #[error("no row is kept at place {at}, and the places of a list follow one another from 0")]
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "no kind kept by the list is listed by position but the test kinds"
        )
    )]
    Hole { at: u64 },
    #[error("{0}")]
    Unreadable(#[from] super::Unreadable),
}

impl<K: Kind + Feeds> KeptRows for Table<K> {
    fn kept_under(key: &K::Key, row: K::Row) -> K::Row {
        K::kept_under(key, row)
    }

    fn keyed(&self) -> impl Iterator<Item = (K::Key, &K::Row)> {
        self.ordered_rows().map(|row| (K::key(row), row))
    }

    fn keyed_after(&self, after: Option<&K::Key>) -> impl Iterator<Item = (K::Key, &K::Row)> {
        let from = after.map_or(std::ops::Bound::Unbounded, |after| {
            std::ops::Bound::Excluded(after.clone())
        });
        self.scan((from, std::ops::Bound::Unbounded))
            .map(|row| (K::key(row), row))
    }

    fn from_keyed(rows: Vec<(K::Key, K::Row)>) -> Result<Self, NotHeld> {
        let rows: Vec<(K::Key, K::Row)> = rows
            .into_iter()
            .map(|(key, row)| {
                let row = K::kept_under(&key, row);
                (key, row)
            })
            .collect();
        for (key, row) in &rows {
            if !K::keyed(row) {
                return Err(NotHeld::NoKey {
                    key: format!("{key:?}"),
                });
            }
            let own = K::key(row);
            if own != *key {
                return Err(NotHeld::OtherKey {
                    key: format!("{key:?}"),
                    own: format!("{own:?}"),
                });
            }
        }
        Ok(<Self as Holding>::of(
            rows.into_iter().map(|(_, row)| Ok(row)),
        )?)
    }
}

/// Each kind of [`kept!`]'s list in turn, given to `kind`.
pub(crate) trait EachKept {
    type Error;

    fn kind<K: Kept>(&mut self) -> Result<(), Self::Error>;
}

/// The one list of the kinds held that are kept row by row, one line a
/// kind, in the order the agreed state declares their fields, test kinds in
/// the order [`held!`](super::kinds)'s list has them. It asks nothing of
/// that list: a kind joins this one once its key is written as bytes, which
/// makes it kept row by row, not read from a store below rules 5 (see
/// [`Kept`]).
macro_rules! kept {
    (
        $($kind:ty),+ $(,)?
        $(; #[cfg(test)] tests: $($test:ty),+ $(,)?)?
    ) => {
        $(impl Kept for $kind {})+
        $($(#[cfg(test)] impl Kept for $test {})+)?

        /// Gives `visit` each kind kept row by row, in the order of the
        /// list, test kinds last.
        pub(crate) fn each_kept<V: EachKept>(visit: &mut V) -> Result<(), V::Error> {
            $(visit.kind::<$kind>()?;)+
            $($(#[cfg(test)] visit.kind::<$test>()?;)+)?
            Ok(())
        }

        /// The fields of the kinds kept row by row, in the order of the list.
        pub(crate) const KEPT: &[&str] = &[$(<$kind as Field>::FIELD,)+];

        /// Each kind kept row by row, test kinds too: its field, the type of
        /// its key and that type's name, for the tests that hold every kind's
        /// key to the format.
        #[cfg(test)]
        pub(super) const KEPT_KEYS: &[(&str, fn() -> std::any::TypeId, fn() -> &'static str)] = &[
            $((
                <$kind as Field>::FIELD,
                std::any::TypeId::of::<<$kind as Field>::Key>,
                std::any::type_name::<<$kind as Field>::Key>,
            ),)+
            $($((
                <$test as Field>::FIELD,
                std::any::TypeId::of::<<$test as Field>::Key>,
                std::any::type_name::<<$test as Field>::Key>,
            ),)+)?
        ];
    };
}

kept!(
    super::Members,
    super::Machines,
    super::Networks,
    super::Disks,
    super::Points,
    super::Ranges,
    super::Ports,
    super::Gateways,
    super::Hosts,
    super::Zones,
    super::Certificates,
    super::OwnNames,
    super::Stores,
    super::Keys,
    super::Challenges,
    super::Accounts,
    super::Volumes,
    super::Layers,
    super::Taken,
    super::Regions,
    super::Sessions,
    super::People,
    super::Attempts,
    super::Pairings,
    super::Makings,
    super::Images,
    super::Listeners,
    super::ControlBuilds,
    super::ReportedUpTo,
    super::Carried,
    super::PointsOn,
    super::Credentials,
    super::Pools,
    super::PoolSizes,
    super::CallsOff,
    super::AskedOn,
    super::ControlApplies,
    super::TakenOf<super::Members>,
    super::Counters,
    super::TakenOf<super::Networks>,
    super::TakenOf<super::Ports>,
    super::TakenOf<super::Gateways>,
    super::TakenOf<super::Machines>,
    super::TakenOf<super::Hosts>,
    super::TakenOf<super::Zones>,
    super::TakenOf<super::Certificates>,
    super::TakenOf<super::Stores>,
    super::TakenOf<super::Keys>,
    super::TakenOf<super::Credentials>,
    super::TakenOf<super::Points>,
    super::TakenOf<super::Disks>,
    super::PinsHeld,
    super::WaitingSaid;
    #[cfg(test)] tests:
    super::tests::holdings::Clashing,
    super::tests::holdings::Numbered,
);

/// A layer's key: one byte for its shape, fixed for good and given in the
/// order of `Ord` (absent 0, unnamed 1, disk 2, memory 3, state 4), then the
/// name of a named one.
impl KeyBytes for super::LayerKey {
    fn write_key(&self, into: &mut Vec<u8>) {
        let (tag, name) = match self {
            Self::Absent => (0, None),
            Self::Unnamed => (1, None),
            Self::Disk(name) => (2, Some(name)),
            Self::Memory(name) => (3, Some(name)),
            Self::State(name) => (4, Some(name)),
        };
        into.push(tag);
        if let Some(name) = name {
            name.write_key(into);
        }
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        let Some((tag, rest)) = from.split_first() else {
            return Err(KeyUnread::Short { left: 0 });
        };
        *from = rest;
        match tag {
            0 => Ok(Self::Absent),
            1 => Ok(Self::Unnamed),
            2 => Ok(Self::Disk(String::read_key(from)?)),
            3 => Ok(Self::Memory(String::read_key(from)?)),
            4 => Ok(Self::State(String::read_key(from)?)),
            tag => Err(KeyUnread::Shape { tag: *tag }),
        }
    }
}

/// A key of two shapes, for the tests of the rule of shapes: tags in the
/// order of `Ord`.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Shaped {
    First(String),
    Second(String),
}

#[cfg(test)]
impl KeyBytes for Shaped {
    fn write_key(&self, into: &mut Vec<u8>) {
        match self {
            Self::First(name) => {
                into.push(0);
                name.write_key(into);
            }
            Self::Second(name) => {
                into.push(1);
                name.write_key(into);
            }
        }
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        let Some((tag, rest)) = from.split_first() else {
            return Err(KeyUnread::Short { left: 0 });
        };
        *from = rest;
        match tag {
            0 => Ok(Self::First(String::read_key(from)?)),
            1 => Ok(Self::Second(String::read_key(from)?)),
            tag => Err(KeyUnread::Shape { tag: *tag }),
        }
    }
}

/// [`Shaped`] grown the wrong way: a shape declared between the two, with
/// the next tag, so that `Ord` and the bytes part.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Grown {
    First(String),
    Between(String),
    Second(String),
}

#[cfg(test)]
impl KeyBytes for Grown {
    fn write_key(&self, into: &mut Vec<u8>) {
        let (tag, name) = match self {
            Self::First(name) => (0, name),
            Self::Second(name) => (1, name),
            Self::Between(name) => (2, name),
        };
        into.push(tag);
        name.write_key(into);
    }

    fn read_key(from: &mut &[u8]) -> Result<Self, KeyUnread> {
        let Some((tag, rest)) = from.split_first() else {
            return Err(KeyUnread::Short { left: 0 });
        };
        *from = rest;
        match tag {
            0 => Ok(Self::First(String::read_key(from)?)),
            1 => Ok(Self::Second(String::read_key(from)?)),
            2 => Ok(Self::Between(String::read_key(from)?)),
            tag => Err(KeyUnread::Shape { tag: *tag }),
        }
    }
}

//! What the bucket pool asks of an S3-compatible store's client: an object's
//! bytes read into a buffer the caller owns, an object written whole on a
//! condition, an object deleted, each by a deadline. The client retries,
//! hedges and spreads its requests as it sees fit within that deadline; the
//! pool never sees how.

use std::time::Instant;

/// The ETag the store gave the last writing of an object.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ETag(pub String);

impl ETag {
    #[must_use]
    pub fn new(tag: impl Into<String>) -> Self {
        Self(tag.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a read found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    /// This many bytes were read into the front of the buffer: fewer than
    /// asked when the object ends sooner.
    Bytes(usize),
    /// No such object.
    Absent,
}

/// On what a write is made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Condition {
    Always,
    /// Only if there is no such object.
    IfAbsent,
    /// Only if the object is still the writing that gave this ETag.
    IfMatch(ETag),
}

/// Why a request did not do what it asked, once its deadline has passed or
/// at once when waiting cannot help.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error("the store refused the write's condition")]
    Refused,
    #[error("the store did not answer in time")]
    Late,
    #[error("the store kept asking to slow down")]
    Throttled,
    #[error("the store refuses the key: {0}")]
    Denied(String),
    #[error("the store cannot be reached or keeps failing: {0}")]
    Gone(String),
    /// Nothing was asked of the store (the client had no token to send):
    /// asked again as `Gone` is, but nothing of it can have landed.
    #[error("nothing was asked of the store: {0}")]
    Unsent(String),
}

pub type ReadAnswer = Box<dyn FnOnce(Result<(Vec<u8>, Read), Failure>) + Send>;
pub type WriteAnswer = Box<dyn FnOnce(Result<ETag, Failure>) + Send>;
pub type DeleteAnswer = Box<dyn FnOnce(Result<(), Failure>) + Send>;
/// An object's length and the tag of its writing, if the store gives one;
/// none when there is no such object.
/// The first page of keys under a prefix, in their order.
pub type ListAnswer = Box<dyn FnOnce(Result<Vec<String>, Failure>) + Send>;

pub type HeadAnswer = Box<dyn FnOnce(Result<Option<(u64, Option<ETag>)>, Failure>) + Send>;

/// Whether a write is asked for the first time, or again after an earlier
/// try of the same bytes was answered `Late` or `Gone` and may have been
/// taken. Asked again, a refused condition (another writing there, or an
/// append's wrong offset) is settled by reading back: taken if the object
/// holds exactly these bytes, answered with its tag; an append whose first
/// bytes are what the object holds from its offset on goes on with the rest
/// from where the object ends; refused otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tried {
    First,
    Again,
    /// Asked again on the tag there after the cluster's record said this
    /// worker holds the place, where the store refused it: a store whose
    /// writer may be displaced (a zonal bucket's open) may then take the
    /// object back. As `First` to every other store.
    Held,
}

/// What becomes of the object a write makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// Added to by appends after (a log's piece).
    Grows,
    /// Written whole (a map, memory, state, the layout's marker), growing
    /// while it is written: a store that appends writes it again over bytes
    /// it holds only in one step no reader sees half done.
    Whole,
    /// Written whole and never appended to, and written again in place, its
    /// readers checking that it reads whole (a checkpoint slot: the newer of
    /// two that decodes whole is taken): a half-written one is passed over.
    Slot,
}

pub trait Objects: Send + Sync + 'static {
    /// Reads bytes `[from, from + into.len())` of `key` into `into`, by `by`.
    fn read(&self, key: &str, from: u64, into: Vec<u8>, by: Instant, done: ReadAnswer);

    /// As [`Objects::read`], only of the writing `tag` names: `Refused`
    /// when the object is another writing, so that the bytes read and the
    /// tag a put goes on are of one writing. `Denied` where the store reads
    /// on no tag.
    fn read_if(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: ReadAnswer,
    ) {
        let _ = (key, from, into, tag, by);
        done(Err(Failure::Denied(String::from(
            "the store reads on no tag",
        ))));
    }

    /// Writes `data` as the whole object `key`, on `condition`, by `by`; an
    /// object of `shape`.
    #[expect(
        clippy::too_many_arguments,
        reason = "a write is its key, bytes, condition, try and shape, with its deadline and answer"
    )]
    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        shape: Shape,
        by: Instant,
        done: WriteAnswer,
    );

    /// Deletes `key` by `by`, only if it is still the writing `tag` names
    /// where one is given: `Refused` when it is another. An absent key
    /// counts as deleted.
    fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer);

    /// Until when a write or a delete of `key` already asked of the store,
    /// whose answer was cut, may still land; none when nothing asked of it
    /// can land any more. A place is handed on only after.
    fn settled_by(&self, key: &str) -> Option<Instant> {
        let _ = key;
        None
    }

    /// Whether the store appends to an object (S3 Express One Zone's write
    /// offset): where it does, a tail grown is written by its new bytes alone.
    fn appends(&self) -> bool {
        false
    }

    /// Whether the store writes an object that grows by appends whole again
    /// only on the word that its writer still holds it (a zonal bucket of
    /// Google Cloud Storage): where it does, what an earlier life left past a
    /// layer's end is taken as none, so that it is written over on that word.
    /// Elsewhere it is filled from and put on the fill's tag.
    fn whole_over_grows_needs_held(&self) -> bool {
        false
    }

    /// Whether the writing `etag` names may be appended to: not one the
    /// store holds finished (a zonal writing finalized), whose piece is put
    /// whole on that tag instead.
    fn appends_to(&self, etag: &ETag) -> bool {
        let _ = etag;
        true
    }

    /// The least time apart two whole writings of one name should be for the
    /// store to take them all, where it holds each name to a count of
    /// writings in a window (a zonal bucket of Google Cloud Storage: ten in
    /// ten seconds); none where it holds no such count.
    fn rewrites_apart(&self) -> Option<std::time::Duration> {
        None
    }

    /// Appends `data` to `key`, which is `offset` bytes long, on
    /// `condition`, by `by`. `Refused` when the object is not `offset` long or
    /// not the writing the condition names; `Denied` where the store does not
    /// append or the object has as many parts as it may, and the whole object
    /// is to be written instead.
    #[expect(
        clippy::too_many_arguments,
        reason = "an append is its key, offset, bytes, condition and try, with its deadline and answer"
    )]
    fn append(
        &self,
        key: &str,
        offset: u64,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        by: Instant,
        done: WriteAnswer,
    ) {
        let _ = (key, offset, data, condition, tried, by);
        done(Err(Failure::Denied(String::from(
            "the store does not append",
        ))));
    }

    /// `key`'s length and the tag of its writing, by `by`.
    fn head(&self, key: &str, by: Instant, done: HeadAnswer) {
        let _ = (key, by);
        done(Ok(None));
    }

    /// Every key under `prefix`, page after page, by `by`: answered `Late`
    /// when `by` passes before the last page, never with part of them. Asked
    /// once, at a pool's open, for its layout; never on the way of a read or
    /// a write.
    fn list(&self, prefix: &str, by: Instant, done: ListAnswer) {
        let _ = (prefix, by);
        done(Err(Failure::Denied(String::from(
            "the store does not list",
        ))));
    }

    /// What the store's client has sent and received so far, where it has a
    /// client of its own.
    fn traffic(&self) -> Option<crate::client::Traffic> {
        None
    }

    /// The tries its client asked again, by why, where it has a client of
    /// its own.
    fn retried(&self) -> Option<crate::fetch::Retried> {
        None
    }
}

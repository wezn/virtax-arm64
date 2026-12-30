//! What a bucket pool volume's store was asked and how it failed, for the
//! storage server's metrics: the client's own traffic, where the store has
//! one, and each answer that failed, by its kind.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::client::Traffic;
use crate::objects::{
    Condition, DeleteAnswer, ETag, Failure, HeadAnswer, Objects, Read, ReadAnswer, Tried,
    WriteAnswer,
};

/// How many of a store's answers failed, by kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Failures {
    pub late: u64,
    pub throttled: u64,
    pub gone: u64,
    pub refused: u64,
    pub denied: u64,
    pub unsent: u64,
}

/// What a bucket pool volume asked of its store: the client's traffic (none
/// from a store held in memory) and the answers that failed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub traffic: Option<Traffic>,
    /// The tries its client asked again, by why: none counted here fails
    /// anything; one that keeps failing comes to `failed` at its deadline.
    pub retried: Option<crate::fetch::Retried>,
    pub failed: Failures,
}

#[derive(Default)]
pub(crate) struct Failed {
    late: AtomicU64,
    throttled: AtomicU64,
    gone: AtomicU64,
    refused: AtomicU64,
    denied: AtomicU64,
    unsent: AtomicU64,
}

impl Failed {
    fn count<T>(&self, answer: &Result<T, Failure>) {
        let Err(failure) = answer else {
            return;
        };
        let counter = match failure {
            Failure::Late => &self.late,
            Failure::Throttled => &self.throttled,
            Failure::Gone(_) => &self.gone,
            Failure::Refused => &self.refused,
            Failure::Denied(_) => &self.denied,
            Failure::Unsent(_) => &self.unsent,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn failures(&self) -> Failures {
        Failures {
            late: self.late.load(Ordering::Relaxed),
            throttled: self.throttled.load(Ordering::Relaxed),
            gone: self.gone.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            denied: self.denied.load(Ordering::Relaxed),
            unsent: self.unsent.load(Ordering::Relaxed),
        }
    }
}

/// A store whose failed answers are counted on their way back.
pub(crate) struct Counted {
    pub(crate) objects: Arc<dyn Objects>,
    pub(crate) failed: Arc<Failed>,
}

impl Objects for Counted {
    fn read(&self, key: &str, from: u64, into: Vec<u8>, by: Instant, done: ReadAnswer) {
        let failed = Arc::clone(&self.failed);
        self.objects.read(
            key,
            from,
            into,
            by,
            Box::new(move |read: Result<(Vec<u8>, Read), Failure>| {
                failed.count(&read);
                done(read);
            }),
        );
    }

    fn read_if(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: ReadAnswer,
    ) {
        let failed = Arc::clone(&self.failed);
        self.objects.read_if(
            key,
            from,
            into,
            tag,
            by,
            Box::new(move |read: Result<(Vec<u8>, Read), Failure>| {
                failed.count(&read);
                done(read);
            }),
        );
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: WriteAnswer,
    ) {
        let failed = Arc::clone(&self.failed);
        self.objects.write(
            key,
            data,
            condition,
            tried,
            shape,
            by,
            Box::new(move |written: Result<ETag, Failure>| {
                failed.count(&written);
                done(written);
            }),
        );
    }

    fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer) {
        let failed = Arc::clone(&self.failed);
        self.objects.delete(
            key,
            tag,
            by,
            Box::new(move |deleted: Result<(), Failure>| {
                failed.count(&deleted);
                done(deleted);
            }),
        );
    }

    fn appends(&self) -> bool {
        self.objects.appends()
    }

    fn whole_over_grows_needs_held(&self) -> bool {
        self.objects.whole_over_grows_needs_held()
    }

    fn appends_to(&self, etag: &crate::objects::ETag) -> bool {
        self.objects.appends_to(etag)
    }

    fn rewrites_apart(&self) -> Option<std::time::Duration> {
        self.objects.rewrites_apart()
    }

    fn settled_by(&self, key: &str) -> Option<Instant> {
        self.objects.settled_by(key)
    }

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
        let failed = Arc::clone(&self.failed);
        self.objects.append(
            key,
            offset,
            data,
            condition,
            tried,
            by,
            Box::new(move |written: Result<ETag, Failure>| {
                failed.count(&written);
                done(written);
            }),
        );
    }

    fn list(&self, prefix: &str, by: Instant, done: crate::objects::ListAnswer) {
        self.objects.list(prefix, by, done);
    }

    fn head(&self, key: &str, by: Instant, done: HeadAnswer) {
        let failed = Arc::clone(&self.failed);
        self.objects.head(
            key,
            by,
            Box::new(move |head: Result<Option<(u64, Option<ETag>)>, Failure>| {
                failed.count(&head);
                done(head);
            }),
        );
    }

    fn traffic(&self) -> Option<Traffic> {
        self.objects.traffic()
    }

    fn retried(&self) -> Option<crate::fetch::Retried> {
        self.objects.retried()
    }
}

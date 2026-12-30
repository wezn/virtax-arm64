//! A log whose reopen failed is opened again once it can be: its own store,
//! the very one it had, and never a new one made in its place.

use std::time::Duration;

use super::*;

async fn write(log: &Log, key: &[u8], value: &[u8]) {
    log.written(
        "a test",
        &[Change::Insert(Space::Meta, key.to_vec(), value.to_vec())],
    )
    .await
    .expect("written");
}

async fn read(log: &Log, key: &str) -> Option<Vec<u8>> {
    log.current()
        .await
        .meta
        .get(key)
        .expect("read")
        .map(|value| value.to_vec())
}

/// A reopen that fails, as on a disk still full, leaves the log not open; a
/// write then opens it again itself once its store can be opened, and is
/// written.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_a_reopen_that_failed_opens_the_log_again_and_is_written() {
    let directory = tempfile::tempdir().expect("a directory");
    let at = directory.path().join("log");
    let aside = directory.path().join("aside");
    let log = Log::open(&at).expect("the log opens");
    std::fs::rename(&at, &aside).expect("the log moved aside");
    std::fs::write(&at, b"not a log").expect("a file in its place");
    assert!(
        log.reopen().await.is_err(),
        "a log that cannot be opened is not"
    );
    let writing = log.clone();
    let written = tokio::spawn(async move { write(&writing, b"after", b"reopened").await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !written.is_finished(),
        "nothing is written while the log cannot open"
    );
    std::fs::remove_file(&at).expect("the file taken away");
    std::fs::rename(&aside, &at).expect("the log back");
    tokio::time::timeout(Duration::from_secs(10), written)
        .await
        .expect("written once the log opens again")
        .expect("the write's task");
    assert_eq!(read(&log, "after").await.as_deref(), Some(&b"reopened"[..]));
}

/// A log whose store is gone from its place is not made anew there: a write
/// waits, nothing is made at the place, and once the store is back the
/// write goes on over what it held.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_whose_store_is_gone_from_its_place_is_never_made_anew() {
    let directory = tempfile::tempdir().expect("a directory");
    let at = directory.path().join("log");
    let aside = directory.path().join("aside");
    let log = Log::open(&at).expect("the log opens");
    write(&log, b"vote", b"kept").await;
    std::fs::rename(&at, &aside).expect("the log moved away");
    assert!(
        log.reopen().await.is_err(),
        "nothing at the place is not a log"
    );
    let writing = log.clone();
    let written = tokio::spawn(async move { write(&writing, b"after", b"reopened").await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!written.is_finished(), "the write waits for the log");
    assert!(!at.exists(), "nothing is made at the log's place");
    std::fs::rename(&aside, &at).expect("the log back");
    tokio::time::timeout(Duration::from_secs(10), written)
        .await
        .expect("written once the log is back")
        .expect("the write's task");
    assert_eq!(read(&log, "vote").await.as_deref(), Some(&b"kept"[..]));
    assert_eq!(read(&log, "after").await.as_deref(), Some(&b"reopened"[..]));
}

/// A store opened anew that holds less than the log wrote to disk is not
/// taken, and says so; once what it holds is all that was written, it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_opened_anew_that_holds_less_than_was_flushed_is_not_taken() {
    let directory = tempfile::tempdir().expect("a directory");
    let log = Log::open(&directory.path().join("log")).expect("the log opens");
    let flushed = *log.flushed.borrow();
    log.flushed.send_replace(flushed + 5);
    let refused = log
        .reopen()
        .await
        .expect_err("a store behind what was flushed");
    assert!(
        refused.contains("holds entries up to") && refused.contains("it is not taken"),
        "{refused}"
    );
    assert!(log.open_now().is_none(), "not taken");
    log.flushed.send_replace(flushed);
    log.opened_anew()
        .await
        .expect("taken once it holds what was written");
    assert!(log.open_now().is_some());
}

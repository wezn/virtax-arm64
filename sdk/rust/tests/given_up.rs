//! A call given up by its caller at any moment ends as given up, and one given up before it was sent asks nothing of
//! the cluster (client/client.ts). In the Rust SDK a call is a future, and it is given up by dropping it: a future
//! dropped before it is polled has sent nothing, and one dropped under way drops its call with it.

mod fake;

use std::future::IntoFuture;
use std::time::Duration;

use fake::Fake;
use virtax_client::api::inside as i;
use virtax_client::api::machine as m;

#[tokio::test]
async fn a_call_dropped_just_after_it_is_made_asks_nothing() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let moving = machine.move_().into_future();
    drop(moving);
    let following = machine.logs(true, None);
    drop(following);
    // Or given up in a select before it is first polled: the same.
    tokio::select! {
        biased;
        () = std::future::ready(()) => {}
        _ = machine.move_().into_future() => unreachable!("a move given up first is never polled"),
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(fake.asked::<m::MoveRequest>("Machine.Move").is_empty());
    assert!(fake.asked::<i::LogsRequest>("Inside.Logs").is_empty());
}

/// A call under way is given up by dropping what it answers with: the call goes with it, and the other end sees the
/// caller's side end, though nothing it was given ended it.
#[tokio::test]
async fn a_call_dropped_under_way_ends_then_and_there() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.hold_open("Inside.Exec");
    let answers = machine
        .exec(virtax::Exec::new(["cat"]), tokio_stream::pending())
        .await
        .expect("the exec is made");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!fake.closed("Inside.Exec"), "under way, it is open");
    drop(answers);
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        while !fake.closed("Inside.Exec") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "the exec dropped under way ends at the other end"
    );
}

/// A join is a call answered as it is sent too: dropped under way, it ends at the other end.
#[tokio::test]
async fn a_join_dropped_under_way_ends_then_and_there() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.hold_open("Inside.Join");
    let answers = machine
        .join("kept", tokio_stream::pending())
        .await
        .expect("the join is made");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!fake.closed("Inside.Join"), "under way, it is open");
    drop(answers);
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        while !fake.closed("Inside.Join") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "the join dropped under way ends at the other end"
    );
}

/// Whether the other end sees the caller's side of METHOD end within two seconds.
async fn ends_at_the_other_end(fake: &Fake, method: &str) -> bool {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fake.closed(method) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}

/// A console is answered as it is typed into: dropped under way, it ends at the other end.
#[tokio::test]
async fn a_console_dropped_under_way_ends_then_and_there() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.hold_open("Machine.Console");
    let answers = machine
        .console(tokio_stream::pending::<Vec<u8>>())
        .await
        .expect("the console is opened");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!fake.closed("Machine.Console"), "under way, it is open");
    drop(answers);
    assert!(
        ends_at_the_other_end(&fake, "Machine.Console").await,
        "the console dropped under way ends at the other end"
    );
}

/// A guest service's call is answered as it is sent: dropped under way, it ends at the other end.
#[tokio::test]
async fn a_guest_services_call_dropped_under_way_ends_then_and_there() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.hold_open("Inside.Call");
    let answers = machine
        .call(
            "metrics",
            "/metrics.Read/Read",
            tokio_stream::pending::<Vec<u8>>(),
        )
        .await
        .expect("the call is made");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!fake.closed("Inside.Call"), "under way, it is open");
    drop(answers);
    assert!(
        ends_at_the_other_end(&fake, "Inside.Call").await,
        "the guest service's call dropped under way ends at the other end"
    );
}

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, placed};
use virtax::Phase;
use virtax_client::api::cluster as c;
use virtax_machine::proto as model;

/// Longer than a wait takes to read the machine again beside the events.
const WITHIN: Duration = Duration::from_secs(10);

fn started(id: &str) -> c::event::What {
    c::event::What::MachinePhase(c::MachinePhase {
        machine: id.to_owned(),
        from: model::Phase::Stopped.into(),
        to: model::Phase::Running.into(),
    })
}

fn reads(fake: &Fake) -> usize {
    fake.methods()
        .iter()
        .filter(|method| *method == "Machine.Get")
        .count()
}

/// The event tells of the start before the read after it shows it, as a
/// node that does not lead tells of a change a moment before the leader has
/// applied it; the machine then becomes running with no event more.
async fn told_before_read(fake: &Fake, id: &str) {
    fake.seen(|fake| reads(fake) >= 1).await;
    fake.state.emit(started(id));
    fake.seen(|fake| reads(fake) >= 2).await;
    fake.state.put(placed(id, model::Phase::Running));
}

#[tokio::test]
async fn a_wait_reads_the_machine_again_beside_the_events() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Stopped));
    fake.forget_calls();
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { client.machine("mch_1").until(Phase::Running).await }
    });
    told_before_read(&fake, "mch_1").await;
    let running = tokio::time::timeout(WITHIN, waiting)
        .await
        .expect("the wait ends once a read shows the machine running")
        .unwrap()
        .unwrap();
    assert_eq!(running.phase, Phase::Running);
}

#[tokio::test]
async fn a_watch_reads_the_machine_again_beside_the_events() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Stopped));
    fake.forget_calls();
    let mut watch = client.machine("mch_1").watch();
    let first = watch.next().await.unwrap().unwrap();
    assert_eq!(first.phase, Phase::Stopped);
    told_before_read(&fake, "mch_1").await;
    let next = tokio::time::timeout(WITHIN, watch.next())
        .await
        .expect("the watch gives the machine running")
        .unwrap()
        .unwrap();
    assert_eq!(next.phase, Phase::Running);
}

/// A watch dropped reads the machine no more: its reads beside the events
/// end with it, whether or not the machine changes after.
#[tokio::test]
async fn a_watch_dropped_reads_the_machine_no_more() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Stopped));
    fake.forget_calls();
    let mut watch = client.machine("mch_1").watch();
    let first = watch.next().await.unwrap().unwrap();
    assert_eq!(first.phase, Phase::Stopped);
    drop(watch);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let then = reads(&fake);
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert_eq!(reads(&fake), then, "no read after the watch was dropped");
}

/// A wait whose events break and cannot be followed again goes on by reading
/// the machine, and follows them again once it can, as the Python and
/// TypeScript SDKs' waits do.
#[tokio::test]
async fn a_wait_goes_on_by_reads_when_its_events_cannot_be_followed_again() {
    let (fake, client) = Fake::start().await;
    fake.state.put(placed("mch_1", model::Phase::Stopped));
    fake.forget_calls();
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { client.machine("mch_1").until(Phase::Running).await }
    });
    fake.seen(|fake| reads(fake) >= 1).await;
    fake.fail_always("Cluster.Events", || {
        tonic::Status::unavailable("no control node")
    });
    *fake::lock(&fake.state.cut) = Some((fake.state.next_at(), 1));
    fake.state.emit(c::event::What::Changed(c::Changed {
        of: c::changed::Of::Machine.into(),
        id: "mch_1".to_owned(),
        gone: false,
    }));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!waiting.is_finished(), "the wait goes on");
    fake.state.put(placed("mch_1", model::Phase::Running));
    let running = tokio::time::timeout(WITHIN, waiting)
        .await
        .expect("read on")
        .unwrap()
        .unwrap();
    assert_eq!(running.phase, Phase::Running);
}

use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::Instant;

use super::*;
use crate::state::{View, Worker};

fn view(ingresses: &[&str]) -> Arc<View> {
    Arc::new(View {
        ingresses: ingresses
            .iter()
            .map(|name| Worker {
                name: (*name).to_owned().into(),
                at: "192.0.2.20".to_owned().into(),
            })
            .collect(),
        ..View::default()
    })
}

/// The report after this node's join goes the moment its view names it, not
/// at the next round; the rounds then count from that report, and a view
/// that changes otherwise sends nothing early.
#[tokio::test(start_paused = true)]
async fn the_report_after_the_join_goes_at_once() {
    let from: NodeName = "ingress-0".to_owned().into();
    let (tell, learned) = watch::channel(view(&[]));
    let mut ticks = tokio::time::interval(EVERY);
    let mut joining = Joining::new(&from, learned);
    let began = Instant::now();
    joining.next(&mut ticks).await;
    assert_eq!(began.elapsed(), Duration::ZERO, "the first at the start");
    let told = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        tell.send(view(&["ingress-1"])).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        tell.send(view(&["ingress-1", "ingress-0"])).unwrap();
        tokio::time::sleep(Duration::from_secs(30)).await;
        tell
    });
    joining.next(&mut ticks).await;
    assert_eq!(
        began.elapsed(),
        Duration::from_secs(3),
        "at the join, not at another's"
    );
    joining.next(&mut ticks).await;
    assert_eq!(
        began.elapsed(),
        Duration::from_secs(13),
        "the rounds count from the join's report"
    );
    drop(told);
}

/// A node that is a member already at its start, as after a restart, sends
/// nothing early: its rounds go as ever.
#[tokio::test(start_paused = true)]
async fn a_member_from_the_start_reports_in_rounds() {
    let from: NodeName = "ingress-0".to_owned().into();
    let (tell, learned) = watch::channel(view(&["ingress-0"]));
    let mut ticks = tokio::time::interval(EVERY);
    let mut joining = Joining::new(&from, learned);
    let began = Instant::now();
    joining.next(&mut ticks).await;
    tell.send(view(&["ingress-0"])).unwrap();
    joining.next(&mut ticks).await;
    assert_eq!(began.elapsed(), EVERY);
}

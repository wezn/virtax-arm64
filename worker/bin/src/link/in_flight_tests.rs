//! The orders a worker keeps as given to its storage server on a
//! conversation are those it waits on: an order leaves them once answered,
//! so that what an order costs does not grow with the orders given before
//! it, and a break gives again exactly those not answered.

use super::*;
use crate::cluster::Local;
use crate::state::{Saved, State};

type Sent = Vec<(Order, Option<virtax_program::TraceContext>)>;

fn worker(directory: &tempfile::TempDir) -> Local {
    Local::open("w-1".into(), directory.path().join("record.json"), || {
        State::new(64 << 20, Vec::new())
    })
    .unwrap()
}

fn unchain(volume: &str, layer: usize) -> Order {
    Order::Unchain {
        volume: VolumeName::from(volume),
        layers: vec![LayerName::from(format!("lay_{layer}"))],
    }
}

/// Orders `order` as the link does: noted as waiting, then given on the
/// conversation.
fn given(heard: &Hearing, in_flight: &mut Sent, order: Order) {
    heard.ordered(&order);
    flown(heard, in_flight, &order, &None);
}

async fn unchained(cluster: &Local, heard: &Hearing, volume: &str, layer: usize) {
    heard_for_test(
        cluster,
        heard,
        wire::told::Told::Unchained(wire::TellUnchained {
            volume: volume.to_owned(),
            layers: vec![format!("lay_{layer}")],
        }),
    )
    .await;
}

/// Gives `many` unchains, each answered as it is given.
async fn answered(cluster: &Local, heard: &Hearing, in_flight: &mut Sent, many: usize) {
    for layer in 0..many {
        given(heard, in_flight, unchain("vol_answered", layer));
        unchained(cluster, heard, "vol_answered", layer).await;
    }
}

/// What the link does when its conversation breaks: the orders not given
/// again fail, and those given again are what is left of each.
fn broken(heard: &Hearing, in_flight: &Sent) -> Vec<Order> {
    heard.fail_cut(in_flight);
    heard
        .still_unanswered(in_flight)
        .into_iter()
        .map(|(order, _)| order)
        .filter(Order::is_given_again)
        .collect()
}

#[tokio::test]
async fn after_many_answered_orders_the_orders_in_flight_are_bounded_by_those_unanswered() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = worker(&directory);
    let heard = Hearing::default();
    let mut in_flight = Sent::new();
    let mut waiting = Vec::new();
    for layer in 0..4_000 {
        given(&heard, &mut in_flight, unchain("vol_many", layer));
        match layer % 400 == 0 {
            true => waiting.push(unchain("vol_many", layer)),
            false => unchained(&cluster, &heard, "vol_many", layer).await,
        }
    }
    assert_eq!(waiting.len(), 10);
    assert!(
        in_flight.len() <= 2 * waiting.len() + FLIGHT_SLACK,
        "{} orders kept in flight for {} unanswered",
        in_flight.len(),
        waiting.len()
    );
    assert_eq!(
        heard
            .still_unanswered(&in_flight)
            .into_iter()
            .map(|(order, _)| order)
            .collect::<Vec<_>>(),
        waiting,
        "every unanswered order is still among them, in the order given"
    );
}

/// A break after many answered orders: of those given before it, the ones
/// answered are not given again, a bring answered in part is given again as
/// what is left of it, a Keep as the last Keep of its point, an unchain not
/// answered as it was given, and an order never given again fails.
#[tokio::test]
async fn a_break_after_many_answered_orders_gives_again_exactly_those_unanswered() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = worker(&directory);
    let heard = Hearing::default();
    let mut in_flight = Sent::new();
    let keep = |state: u8| Order::Keep {
        point: PointId::from("p-kept"),
        state: Saved(vec![state]),
        seen: None,
    };
    let bring = |layers: &[&str]| {
        Order::Bring(
            layers
                .iter()
                .map(|layer| MemoryLayerName::from(*layer))
                .collect(),
        )
    };
    let freeze = Order::Freeze {
        volume: VolumeName::from("vol_frozen"),
        live: LayerName::from("lay_live"),
        if_written: false,
    };
    given(&heard, &mut in_flight, unchain("vol_done", 0));
    given(&heard, &mut in_flight, unchain("vol_waits", 0));
    given(&heard, &mut in_flight, bring(&["mem_here", "mem_coming"]));
    given(&heard, &mut in_flight, keep(1));
    given(&heard, &mut in_flight, freeze.clone());
    given(&heard, &mut in_flight, keep(2));
    unchained(&cluster, &heard, "vol_done", 0).await;
    heard_for_test(
        &cluster,
        &heard,
        wire::told::Told::Here(wire::TellHere {
            layer: "mem_here".to_owned(),
        }),
    )
    .await;
    answered(&cluster, &heard, &mut in_flight, 4_000).await;
    assert_eq!(
        broken(&heard, &in_flight),
        [unchain("vol_waits", 0), bring(&["mem_coming"]), keep(2)],
        "the unanswered unchain, the rest of the bring and the last Keep are given again; the answered unchain is not"
    );
    assert_eq!(
        heard.read(|heard| heard.failed.clone()),
        [(freeze, STARTED_AGAIN.to_owned())],
        "the freeze, not given again, fails"
    );
}

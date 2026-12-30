//! A storage server takes pins from its worker: it says it keeps them, asks
//! the worker for a pinned disk layer's places, tells how far each pin is,
//! and tells every pin again on a new link until it is unpinned.

use super::*;

fn pinned_of(told: &told::Told) -> Option<(AnyLayer, bool, u64)> {
    match told {
        told::Told::Pinned(pinned) => Some((pinned.of.clone()?, pinned.whole, pinned.lacks)),
        _ => None,
    }
}

#[tokio::test]
async fn a_pin_whose_places_the_worker_does_not_say_is_told_coming_and_told_again_until_unpinned() {
    let server = Server::start().await;
    let mut worker = server.talk().await;
    worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
    worker.local().await;
    assert!(
        worker.sizes.last().is_some_and(|sizes| sizes.keeps_pins),
        "the server says it keeps pins"
    );

    worker.order(ordered::Order::Pin(virtax_storage::OrderPin {
        layers: vec![disk("v-0")],
        states: Vec::new(),
    }));
    // Answered as a worker of a build before answers: as for a layer of
    // memory with no name, which has no places.
    let mut asked_any = false;
    let mut opened = false;
    let pinned = loop {
        match worker.hear().await {
            talk_answer::Said::Asked(Asked {
                question,
                ask: Some(ask),
            }) => {
                if let asked::Ask::Layer(virtax_storage::AskLayer { layer, any, .. }) = &ask {
                    asked_any |= layer.is_empty() && any.as_ref() == Some(&disk("v-0"));
                }
                let to = worker.cluster.answer(ask, 0);
                worker.answer(question, to);
            }
            talk_answer::Said::Told(virtax_storage::Told { told: Some(told) }) => {
                opened |= matches!(told, told::Told::Local(_));
                if let Some(pinned) = pinned_of(&told) {
                    break pinned;
                }
            }
            said => panic!("{said:?}"),
        }
    };
    // The Local the storage server tells as the link opens, heard on this
    // link: told later, it would reach the next link and be taken there for
    // the answer to the Local that follows the unpin, which that link would
    // then end before the unpin is read.
    if !opened {
        let _ = worker.local().await;
    }
    assert!(
        asked_any,
        "the layer's places are asked for any kind of layer"
    );
    assert_eq!(
        pinned,
        (disk("v-0"), false, 0),
        "not whole, lacking no room"
    );
    drop(worker);

    let (mut worker, told) = told_again(&server).await;
    assert!(
        told.iter()
            .any(|told| pinned_of(told) == Some((disk("v-0"), false, 0))),
        "the pin is told on a new link: {told:?}"
    );
    worker.order(ordered::Order::Unpin(virtax_storage::OrderUnpin {
        layers: vec![disk("v-0")],
        states: Vec::new(),
    }));
    worker.order(ordered::Order::Local(virtax_storage::OrderLocal {}));
    worker.local().await;
    drop(worker);

    let (worker, told) = told_again(&server).await;
    assert!(
        !told.iter().any(|told| pinned_of(told).is_some()),
        "unpinned, it is told no more: {told:?}"
    );
    drop(worker);
    server.stop().await;
}

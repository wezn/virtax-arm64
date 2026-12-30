//! From the ninth rules, a worker gives back the places it holds for a layer
//! of memory no one finishes any more: nothing of the record names it, and
//! nothing here still writes it. A capture cut short by a reset leaves such
//! places at any start, whether or not its point is still there.

use super::*;

const LAYER: &str = "mch_lost.1";

fn layer() -> MemoryLayerName {
    MemoryLayerName::from(LAYER)
}

/// A layer of memory this worker took places for and never finished: its
/// point is gone, nothing names it.
fn held_layer(state: &mut State) {
    state.memory.insert(
        layer(),
        crate::state::MemoryLayer {
            size: 64 * MIB,
            segments: vec![crate::state::Placed {
                on: "pool".into(),
                at: 0,
                by: "worker-0".into(),
            }],
            whole: false,
            here: BTreeSet::new(),
        },
    );
}

fn given_back(bench: &Bench) -> bool {
    bench.local.registered().iter().any(|change| {
        matches!(change, Change::GivenBack { layer: crate::state::AnyLayer::Memory(name), .. } if *name == layer())
    })
}

fn look(bench: &Bench) {
    bench
        .local
        .change(|state| state.failed.insert("nudged".into(), "a look".into()))
        .unwrap();
}

async fn until_given_back(bench: &Bench) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !given_back(bench) {
            look(bench);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the layer's places are given back");
    let state = bench.local.state();
    assert!(
        state
            .memory
            .get(&layer())
            .is_none_or(|found| found.segments.is_empty()),
        "its places are free: {:?}",
        state.memory.get(&layer())
    );
}

async fn kept_held(bench: &Bench, why: &str) {
    for _ in 0..20 {
        look(bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!given_back(bench), "{why}");
    assert!(
        !bench.local.state().memory[&layer()].segments.is_empty(),
        "{why}"
    );
}

async fn told_local(bench: &Bench) {
    let since = bench.local.registered().len();
    bench.shared.parts.link.order(Order::Local);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !bench.local.registered()[since..]
            .iter()
            .any(|change| matches!(change, Change::Local { .. }))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the storage server tells what it keeps");
}

#[tokio::test]
async fn a_layer_of_memory_the_module_does_not_have_and_nothing_names_has_its_places_given_back() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    bench.local.change(held_layer).unwrap();
    told_local(&bench).await;
    until_given_back(&bench).await;
    bench.end().await;
}

#[tokio::test]
async fn a_layer_of_memory_still_being_saved_keeps_its_places() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    lock(&bench.shared.saving).insert(layer());
    bench.local.change(held_layer).unwrap();
    told_local(&bench).await;
    kept_held(
        &bench,
        "a layer still being saved has its places given back",
    )
    .await;

    lock(&bench.shared.saving).remove(&layer());
    until_given_back(&bench).await;
    bench.end().await;
}

#[tokio::test]
async fn a_layer_of_memory_the_module_has_keeps_its_places() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    bench.memory.0.lock().unwrap().layers.insert(layer());
    bench.local.change(held_layer).unwrap();
    told_local(&bench).await;
    kept_held(&bench, "a layer the module has has its places given back").await;

    bench.memory.0.lock().unwrap().layers.remove(&layer());
    until_given_back(&bench).await;
    bench.end().await;
}

#[tokio::test]
async fn a_layer_of_memory_the_storage_server_still_writes_keeps_its_places() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    bench.here.lock().unwrap().local = vec![wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::Memory(LAYER.into())),
    }];
    bench.local.change(held_layer).unwrap();
    told_local(&bench).await;
    kept_held(
        &bench,
        "a layer the storage server still writes has its places given back",
    )
    .await;

    bench.here.lock().unwrap().local = Vec::new();
    told_local(&bench).await;
    until_given_back(&bench).await;
    bench.end().await;
}

#[tokio::test]
async fn a_layer_of_memory_a_task_here_uses_keeps_its_places() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    lock(&bench.shared.using).marks.insert(layer(), 1);
    bench.local.change(held_layer).unwrap();
    told_local(&bench).await;
    kept_held(&bench, "a layer used here has its places given back").await;
    bench.end().await;
}

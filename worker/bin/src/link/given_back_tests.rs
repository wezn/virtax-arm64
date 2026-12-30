use super::*;

fn given_back(disk: &str, layer: Option<wire::any_layer::Kind>) -> wire::told::Told {
    wire::told::Told::GivenBack(wire::TellGivenBack {
        disk: String::from(disk),
        segments: vec![wire::Segment {
            on: String::from("storage-1"),
            at: 64 << 20,
            ..Default::default()
        }],
        layer: layer.map(|kind| wire::AnyLayer { kind: Some(kind) }),
    })
}

fn layer_of(change: Option<Change>) -> AnyLayer {
    match change {
        Some(Change::GivenBack { layer, .. }) => layer,
        other => panic!("a give-back: {other:?}"),
    }
}

#[test]
fn a_give_back_names_any_layer_and_an_older_storage_server_s_a_disk_layer() {
    let node = NodeName::from("worker-0");
    let memory = layer_of(change(
        given_back("", Some(wire::any_layer::Kind::Memory(String::from("m-1")))),
        &node,
    ));
    assert_eq!(memory, AnyLayer::Memory("m-1".into()));
    let state = layer_of(change(
        given_back("", Some(wire::any_layer::Kind::State(String::from("p-1")))),
        &node,
    ));
    assert_eq!(state, AnyLayer::State("p-1".into()));
    let older = layer_of(change(given_back("v-0", None), &node));
    assert_eq!(older, AnyLayer::Disk("v-0".into()));
}

/// A segment given back is kept for deleting only in a pool volume the
/// storage server said lets go of its bytes when ordered: an NVMe pool's
/// give-backs never lead to an order, and a server of a build before says
/// none.
#[tokio::test]
async fn a_give_back_is_kept_for_deleting_only_in_a_pool_volume_that_said_it_deletes() {
    let directory = tempfile::tempdir().unwrap();
    let heard = std::sync::Arc::new(Hearing::default());
    let cluster = crate::cluster::Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || crate::state::State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let both = || {
        told(wire::told::Told::GivenBack(wire::TellGivenBack {
            disk: String::from("v-0"),
            segments: ["bucket-a", "nvme-a"]
                .into_iter()
                .map(|on| wire::Segment {
                    on: String::from(on),
                    at: 64 << 20,
                    ..Default::default()
                })
                .collect(),
            layer: None,
        }))
    };
    // The view holds both places by this worker for v-0, as the record does
    // before the give-back frees them.
    let hold = || {
        cluster
            .change(|state| {
                state.layers.insert(
                    crate::names::LayerName::from("v-0"),
                    crate::state::Layer {
                        is: crate::state::LayerIs::Live { pushed: 0 },
                        segments: ["bucket-a", "nvme-a"]
                            .into_iter()
                            .map(|on| crate::state::Placed {
                                on: PoolVolumeName::from(on),
                                at: 64 << 20,
                                by: NodeName::from("worker-0"),
                            })
                            .collect(),
                    },
                );
            })
            .unwrap();
    };
    hold();
    hear(&cluster, &heard, both()).await;
    assert_eq!(heard.take_given_back(), Vec::new(), "nothing said yet");
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Sizes(wire::TellSizes {
            pools: vec![
                wire::PoolSize {
                    pool: String::from("bucket-a"),
                    size: 1 << 40,
                    deletes_given_back: true,
                },
                wire::PoolSize {
                    pool: String::from("nvme-a"),
                    size: 1 << 40,
                    deletes_given_back: false,
                },
            ],
            ..Default::default()
        })),
    )
    .await;
    hold();
    hear(&cluster, &heard, both()).await;
    assert_eq!(
        heard.take_given_back(),
        vec![(PoolVolumeName::from("bucket-a"), 64 << 20)]
    );
    assert_eq!(heard.take_given_back(), Vec::new(), "taken once");
    // Told late: the places were freed around the give-back and granted to
    // another layer, which the view has there now. Nothing is kept for a
    // delete: the give-back frees nothing.
    cluster
        .change(|state| {
            state.layers.remove(&crate::names::LayerName::from("v-0"));
            state.layers.insert(
                crate::names::LayerName::from("w-0"),
                crate::state::Layer {
                    is: crate::state::LayerIs::Live { pushed: 0 },
                    segments: vec![crate::state::Placed {
                        on: PoolVolumeName::from("bucket-a"),
                        at: 64 << 20,
                        by: NodeName::from("worker-1"),
                    }],
                },
            );
        })
        .unwrap();
    hear(&cluster, &heard, both()).await;
    assert_eq!(
        heard.take_given_back(),
        Vec::new(),
        "a give-back of a place now another layer's is not deleted"
    );
}

#[test]
fn an_order_to_delete_names_each_segment_by_its_pool_volume_and_place() {
    let order = Order::Delete(vec![
        (PoolVolumeName::from("bucket-a"), 64 << 20, None),
        (
            PoolVolumeName::from("bucket-b"),
            0,
            Some(AnyLayer::Disk("dsk_a-0".into())),
        ),
        (
            PoolVolumeName::from("bucket-b"),
            64 << 20,
            Some(AnyLayer::Memory("point-a".into())),
        ),
    ]);
    let wire = wire::Ordered::from(order.clone());
    assert_eq!(Order::try_from(wire).ok(), Some(order));
}

/// What the storage server says it is still deleting is seen without being
/// taken (so a publish of the places held keeps it), and taken once by the
/// worker's deletes.
#[tokio::test]
async fn what_is_still_being_deleted_is_seen_untaken_and_taken_once() {
    let directory = tempfile::tempdir().unwrap();
    let held = std::sync::Arc::new(std::sync::Mutex::new(crate::state::Places::default()));
    let heard = std::sync::Arc::new(Hearing::holding(std::sync::Arc::clone(&held)));
    let cluster = crate::cluster::Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || crate::state::State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let place = (PoolVolumeName::from("bucket-a"), 64 << 20);
    hear(
        &cluster,
        &heard,
        wire::talk_answer::Said::Told(wire::Told {
            told: Some(wire::told::Told::Deleting(wire::TellDeleting {
                segments: vec![wire::Segment {
                    on: place.0.0.clone(),
                    at: place.1,
                    ..Default::default()
                }],
            })),
        }),
    )
    .await;
    assert!(
        held.lock().unwrap().holds(&place.0, place.1),
        "held at once"
    );
    assert_eq!(heard.deleting_untaken(), vec![place.clone()]);
    assert_eq!(
        heard.deleting_untaken(),
        vec![place.clone()],
        "seen, not taken"
    );
    assert_eq!(heard.take_deleting(), vec![place]);
    assert_eq!(heard.deleting_untaken(), Vec::new());
}

/// The tenth rules' orders go to the storage server and come back as they
/// were: a freeze only if written, and the taking out of empty layers.
#[test]
fn a_freeze_only_if_written_and_an_unchain_cross_the_link_as_they_are() {
    for order in [
        Order::Freeze {
            volume: VolumeName::from("dsk_a"),
            live: LayerName::from("dsk_a-2"),
            if_written: true,
        },
        Order::Unchain {
            volume: VolumeName::from("dsk_a"),
            layers: vec![LayerName::from("dsk_a-0"), LayerName::from("dsk_a-1")],
        },
    ] {
        let wire = wire::Ordered::from(order.clone());
        assert_eq!(Order::try_from(wire).ok(), Some(order));
    }
}

/// A layer told to hold nothing, which the storage server tells again on
/// every conversation, is reported while a chain of the view names it, and
/// not once the record has taken it out of every chain.
#[test]
fn a_layer_said_to_hold_nothing_is_reported_while_a_chain_still_names_it() {
    let mut state = crate::state::State::new(64 << 20, Vec::new());
    let layer = LayerName::from("dsk_a-0");
    state.volumes.insert(
        VolumeName::from("dsk_a"),
        crate::state::Volume {
            size: 64 << 20,
            frozen: vec![layer.clone()],
            live: Some(LayerName::from("dsk_a-1")),
            open: None,
            held: None,
            lost: None,
            left: None,
        },
    );
    let said = Change::HoldsNothing {
        layer: layer.clone(),
    };
    assert!(!known(&state, &said), "a chain names it: it is reported");
    if let Some(volume) = state.volumes.get_mut(&VolumeName::from("dsk_a")) {
        volume.frozen.clear();
    }
    assert!(
        known(&state, &said),
        "no chain names it: it is not said again"
    );
}

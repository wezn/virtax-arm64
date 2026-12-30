//! From the ninth rules, a worker gives back the places it holds for the
//! state of a point no one finishes any more, and only once nothing of the
//! state is on its way to the pool.

use super::*;

const POINT: &str = "pnt_failed";

fn failed_point(state: &mut State) {
    state.points.insert(
        PointId::from(POINT),
        crate::state::Point {
            of: MachineId::from("gone"),
            kept: crate::state::Kept::ForTheMachineAlone,
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Firmware {
                firmware: "/firmware.fd".into(),
            },
            taken: None,
            kept_in_pool: false,
            blocks: Vec::new(),
            segments: vec![crate::state::Placed {
                on: "pool".into(),
                at: 0,
                by: "worker-0".into(),
            }],
            disks: Vec::new(),
            ready: false,
            failed: true,
        },
    );
}

fn given_back(bench: &Bench) -> bool {
    bench
        .local
        .registered()
        .iter()
        .any(|change| matches!(change, Change::GivenBack { .. }))
}

/// A look at the state: the pass that gives back runs on every change.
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
    .expect("the state's places are given back");
    let state = bench.local.state();
    assert!(state.points[&PointId::from(POINT)].segments.is_empty());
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
async fn a_failed_points_state_is_given_back_only_once_its_keep_is_answered() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    bench.here.lock().unwrap().unanswered_keeps = 1;
    bench.local.change(failed_point).unwrap();
    bench.shared.parts.link.order(Order::Keep {
        point: PointId::from(POINT),
        state: Saved(vec![1]),
        seen: None,
    });
    told_local(&bench).await;
    for _ in 0..20 {
        look(&bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !given_back(&bench),
        "a state's places are given back while its keep may still write them"
    );

    let talking = bench.here.lock().unwrap().talking.clone().unwrap();
    talking
        .send(told(wire::told::Told::Kept(wire::TellKept {
            point: POINT.into(),
            of: None,
        })))
        .await
        .unwrap();
    until_given_back(&bench).await;
    bench.end().await;
}

/// After this worker's program starts again it knows of no keep it ordered:
/// the storage server, which ran on, says whether it still writes the state.
#[tokio::test]
async fn a_failed_points_state_the_storage_server_still_writes_is_not_given_back() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    let state = wire::AnyLayer {
        kind: Some(wire::any_layer::Kind::State(POINT.into())),
    };
    bench.here.lock().unwrap().local = vec![state];
    bench.local.change(failed_point).unwrap();
    told_local(&bench).await;
    for _ in 0..20 {
        look(&bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !given_back(&bench),
        "a state's places are given back while the storage server writes it"
    );

    bench.here.lock().unwrap().local = Vec::new();
    told_local(&bench).await;
    until_given_back(&bench).await;
    bench.end().await;
}

#[tokio::test]
async fn below_the_ninth_rules_a_failed_points_state_is_not_given_back() {
    let bench = Bench::new().await;
    bench.local.change(failed_point).unwrap();
    told_local(&bench).await;
    for _ in 0..20 {
        look(&bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!given_back(&bench));
    bench.end().await;
}

/// Removes `machine` and its disk from the record at once, with a place held
/// here for the disk's live layer: what it answers.
async fn removed_with_its_disk(bench: &Bench, machine: &str) -> (VolumeName, LayerName) {
    let volume = VolumeName::from(format!("{machine}.root").as_str());
    let live = bench.local.state().volumes[&volume]
        .live
        .clone()
        .expect("a disk has a live layer");
    bench
        .local
        .change(|state| {
            state
                .layers
                .entry(live.clone())
                .or_insert(crate::state::Layer {
                    is: crate::state::LayerIs::Live { pushed: 0 },
                    segments: Vec::new(),
                })
                .segments
                .push(crate::state::Placed {
                    on: "pool".into(),
                    at: 0,
                    by: "worker-0".into(),
                });
        })
        .unwrap();
    bench
        .local
        .change(|state| {
            state.machines.remove(&MachineId::from(machine));
            state.volumes.remove(&volume);
        })
        .unwrap();
    (volume, live)
}

/// From the ninth rules, a disk served here whose record is gone is let go
/// by the storage server with nothing of it frozen or pushed, naming its
/// live layer, and the places of that layer are given back only once the
/// storage server says nothing of it is on its way to the pool.
#[tokio::test]
async fn a_removed_disks_places_are_given_back_only_once_its_storage_server_let_it_go() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    {
        let mut here = bench.here.lock().unwrap();
        here.lets_go = true;
        here.writes_on_their_way = true;
    }
    bench.create("lg", "10.64.0.21").await;
    want(&bench.local, phase_of("lg", Phase::Running)).await;
    let (volume, live) = removed_with_its_disk(&bench, "lg").await;

    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().let_go.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the removed disk is ordered let go");
    assert_eq!(
        bench.here.lock().unwrap().let_go,
        [(volume.0.clone(), vec![live.0.clone()])]
    );
    assert!(
        !bench.here.lock().unwrap().dropped.contains(&volume.0),
        "a disk whose record is gone is not frozen and pushed"
    );
    for _ in 0..15 {
        look(&bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !given_back(&bench),
        "a place is given back while a write of its layer may be on its way"
    );
    assert!(!bench.local.state().layers[&live].segments.is_empty());

    let talking = bench.here.lock().unwrap().talking.clone().unwrap();
    talking
        .send(told(wire::told::Told::LetGo(wire::TellLetGo {
            volume: volume.0.clone(),
        })))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !given_back(&bench) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the live layer's places are given back");
    assert!(bench.local.state().layers[&live].segments.is_empty());
    bench.end().await;
}

/// Below the ninth rules, a removed disk is dropped as before: frozen and
/// pushed, never let go.
#[tokio::test]
async fn below_the_ninth_rules_a_removed_disk_is_dropped_as_before() {
    let bench = Bench::new().await;
    bench.here.lock().unwrap().lets_go = true;
    bench.create("lg", "10.64.0.22").await;
    want(&bench.local, phase_of("lg", Phase::Running)).await;
    let (volume, _) = removed_with_its_disk(&bench, "lg").await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !bench.here.lock().unwrap().dropped.contains(&volume.0) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the removed disk is dropped");
    assert!(bench.here.lock().unwrap().let_go.is_empty());
    assert!(!given_back(&bench));
    bench.end().await;
}

/// A worker and its storage server both started again after a let-go of a
/// removed disk was ordered and not answered: neither knows the disk's live
/// layer from anything but held.json, which kept it when the let-go was
/// ordered. The let-go is ordered again by that layer, and its places are
/// given back once the storage server answers.
#[tokio::test]
async fn a_let_go_ordered_before_both_started_again_is_ordered_again_by_the_layer_held_json_kept() {
    let volume = VolumeName::from("lg.root");
    let live = LayerName::from("lg.root-live");
    let bench = Bench::prepared(Silences::default(), |directory, local, here| {
        local.at_the_ninth_rules();
        local
            .change(|state| {
                state.layers.insert(
                    live.clone(),
                    crate::state::Layer {
                        is: crate::state::LayerIs::Live { pushed: 0 },
                        segments: vec![crate::state::Placed {
                            on: "pool".into(),
                            at: 0,
                            by: "worker-0".into(),
                        }],
                    },
                );
            })
            .unwrap();
        here.lock().unwrap().lets_go = true;
        let held = BTreeMap::from([(
            MachineId::from("lg"),
            HeldMachine {
                volumes: vec![volume.clone()],
                let_go: vec![(volume.clone(), live.clone())],
                ..HeldMachine::default()
            },
        )]);
        std::fs::write(
            directory.join("held.json"),
            serde_json::to_vec_pretty(&held).unwrap(),
        )
        .unwrap();
    })
    .await;

    tokio::time::timeout(Duration::from_secs(10), async {
        while !given_back(&bench) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the live layer's places are given back");
    assert_eq!(
        bench.here.lock().unwrap().let_go,
        [(volume.0.clone(), vec![live.0.clone()])]
    );
    assert!(bench.local.state().layers[&live].segments.is_empty());
    assert!(
        !bench.here.lock().unwrap().dropped.contains(&volume.0),
        "it is not dropped instead"
    );
    bench.end().await;
}

/// The layer a let-go names is kept in held.json before the order is sent.
#[tokio::test]
async fn the_layer_a_let_go_names_is_kept_in_held_json_before_it_is_ordered() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    {
        let mut here = bench.here.lock().unwrap();
        here.lets_go = true;
        here.writes_on_their_way = true;
    }
    bench.create("lg", "10.64.0.23").await;
    want(&bench.local, phase_of("lg", Phase::Running)).await;
    let (volume, live) = removed_with_its_disk(&bench, "lg").await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().let_go.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the removed disk is ordered let go");
    let held = std::fs::read(bench._directory.path().join("held.json")).unwrap();
    let held: BTreeMap<MachineId, HeldMachine> = serde_json::from_slice(&held).unwrap();
    assert_eq!(held[&MachineId::from("lg")].let_go, [(volume, live)]);
    bench.end().await;
}

/// A volume worker-1 has now, as a switch leaves it on the worker it moved
/// to, whose live layer still has a place held by this worker: one granted
/// to the layer's writer since its last switch, as this worker's view of the
/// switch catches up.
fn moved_away(state: &mut State) {
    let live = LayerName::from("mv.root-live");
    state.volumes.insert(
        VolumeName::from("mv.root"),
        crate::state::Volume {
            size: 64 * MIB,
            frozen: Vec::new(),
            live: Some(live.clone()),
            open: Some("worker-1".into()),
            held: Some("worker-1".into()),
            lost: None,
            left: None,
        },
    );
    state.layers.insert(
        live,
        crate::state::Layer {
            is: crate::state::LayerIs::Live { pushed: 0 },
            segments: vec![
                crate::state::Placed {
                    on: "pool".into(),
                    at: 0,
                    by: "worker-1".into(),
                },
                crate::state::Placed {
                    on: "pool".into(),
                    at: 64 * MIB,
                    by: "worker-0".into(),
                },
            ],
        },
    );
}

/// Passes enough for any give-back to have been registered.
async fn passes(bench: &Bench) {
    told_local(bench).await;
    for _ in 0..40 {
        look(bench);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// No worker gives back a place held for the live layer of a volume that
/// still names it, whoever has the volume and whatever its storage server
/// says it keeps: the layer's writer may be writing it, and a place given
/// back is free to be granted to another layer.
#[tokio::test]
async fn no_place_of_a_live_layer_a_volume_names_is_given_back_by_a_worker_that_does_not_have_it() {
    let bench = Bench::new().await;
    bench.local.at_the_ninth_rules();
    bench.local.change(moved_away).unwrap();
    passes(&bench).await;
    assert!(!given_back(&bench), "a place of a live layer is given back");
    assert_eq!(
        bench.local.state().layers[&LayerName::from("mv.root-live")]
            .segments
            .len(),
        2
    );
    bench.end().await;
}

/// The same once the cluster is raised from the eighth rules to the ninth
/// with the volume moved away already.
#[tokio::test]
async fn no_place_of_a_live_layer_a_volume_names_is_given_back_after_a_raise_to_the_ninth_rules() {
    let bench = Bench::new().await;
    bench.local.change(moved_away).unwrap();
    passes(&bench).await;
    bench.local.at_the_ninth_rules();
    passes(&bench).await;
    assert!(!given_back(&bench), "a place of a live layer is given back");
    bench.end().await;
}

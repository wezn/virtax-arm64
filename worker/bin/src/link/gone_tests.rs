#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use crate::cluster::Local;
use crate::state::{Layer, LayerIs, Placed, State};

fn told(told: wire::told::Told) -> wire::talk_answer::Said {
    wire::talk_answer::Said::Told(wire::Told { told: Some(told) })
}

fn places(at: &[u64]) -> Option<wire::Places> {
    Some(wire::Places {
        places: at
            .iter()
            .map(|at| wire::Segment {
                on: "storage-1".into(),
                at: *at,
                r#use: None,
            })
            .collect(),
    })
}

fn whole(layer: &str, at: &[u64]) -> wire::talk_answer::Said {
    told(wire::told::Told::Whole(wire::TellWhole {
        layer: Some(wire::AnyLayer {
            kind: Some(wire::any_layer::Kind::Disk(layer.into())),
        }),
        of: places(at),
    }))
}

/// A whole that names no places, as one whose storage server did not know
/// them all, or one told before the cluster's rules 4.
fn whole_unnamed(kind: wire::any_layer::Kind) -> wire::talk_answer::Said {
    told(wire::told::Told::Whole(wire::TellWhole {
        layer: Some(wire::AnyLayer { kind: Some(kind) }),
        of: None,
    }))
}

fn kept(point: &str, at: &[u64]) -> wire::talk_answer::Said {
    told(wire::told::Told::Kept(wire::TellKept {
        point: point.into(),
        of: places(at),
    }))
}

fn cluster(directory: &tempfile::TempDir) -> Local {
    Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap()
}

fn memory_whole(layer: &str, at: Option<&[u64]>) -> wire::talk_answer::Said {
    told(wire::told::Told::Whole(wire::TellWhole {
        layer: Some(wire::AnyLayer {
            kind: Some(wire::any_layer::Kind::Memory(layer.into())),
        }),
        of: at.and_then(places),
    }))
}

fn kept_unnamed(point: &str) -> wire::talk_answer::Said {
    told(wire::told::Told::Kept(wire::TellKept {
        point: point.into(),
        of: None,
    }))
}

fn a_point() -> crate::state::Point {
    crate::state::Point {
        of: MachineId::from("m"),
        kept: crate::state::Kept::ForCallers,
        shape: crate::state::Shape {
            cpus: 1,
            memory: 64 << 20,
            boot: "root".into(),
            nets: Vec::new(),
        },
        boot: crate::state::Boot::Firmware {
            firmware: "/firmware.fd".into(),
        },
        taken: None,
        kept_in_pool: false,
        blocks: Vec::new(),
        segments: Vec::new(),
        disks: Vec::new(),
        ready: false,
        failed: false,
    }
}

/// The things reported, by name.
fn reported(cluster: &Local) -> Vec<String> {
    cluster
        .registered()
        .into_iter()
        .map(|change| match change {
            Change::Whole { layer, .. } => layer.to_string(),
            Change::Kept { point, .. } => point.to_string(),
            other => format!("{other:?}"),
        })
        .collect()
}

/// A storage server tells again, on every link, each layer it made whole and
/// each point's state it kept, until it forgets them. Of a layer or a point
/// the cluster has no record of any more, with no place held or sealed for
/// it, as one removed since, nothing is reported, which the cluster would
/// only refuse; the storage server is ordered to forget it instead, so that
/// it is told no more. So whatever the report names: its places, none at
/// all, or a place the view holds for something else.
#[tokio::test]
async fn a_whole_or_a_kept_of_what_the_cluster_has_no_record_of_is_forgotten_not_reported() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = cluster(&directory);
    cluster
        .change(|state| {
            state.occupied.insert(("storage-1".into(), 131072));
        })
        .unwrap();
    hear(&cluster, &heard, whole("lyr_removed", &[0, 4096])).await;
    hear(&cluster, &heard, kept("pnt_removed", &[8192])).await;
    hear(
        &cluster,
        &heard,
        memory_whole("mem_removed", Some(&[12288])),
    )
    .await;
    hear(
        &cluster,
        &heard,
        whole_unnamed(wire::any_layer::Kind::Disk("lyr_removed_unnamed".into())),
    )
    .await;
    hear(&cluster, &heard, memory_whole("mem_removed_unnamed", None)).await;
    hear(&cluster, &heard, kept_unnamed("pnt_removed_unnamed")).await;
    hear(&cluster, &heard, whole("lyr_on_another_s_place", &[131072])).await;
    hear(
        &cluster,
        &heard,
        memory_whole("mem_on_another_s_place", Some(&[131072])),
    )
    .await;
    hear(&cluster, &heard, kept("pnt_on_another_s_place", &[131072])).await;
    assert_eq!(
        reported(&cluster),
        Vec::<String>::new(),
        "nothing is reported"
    );
    assert_eq!(
        heard.take_forgets(),
        vec![
            AnyLayer::Disk(LayerName::from("lyr_removed")),
            AnyLayer::State(PointId::from("pnt_removed")),
            AnyLayer::Memory(MemoryLayerName::from("mem_removed")),
            AnyLayer::Disk(LayerName::from("lyr_removed_unnamed")),
            AnyLayer::Memory(MemoryLayerName::from("mem_removed_unnamed")),
            AnyLayer::State(PointId::from("pnt_removed_unnamed")),
            AnyLayer::Disk(LayerName::from("lyr_on_another_s_place")),
            AnyLayer::Memory(MemoryLayerName::from("mem_on_another_s_place")),
            AnyLayer::State(PointId::from("pnt_on_another_s_place")),
        ],
        "the storage server is ordered to forget each"
    );
    assert_eq!(heard.take_forgets(), Vec::<AnyLayer>::new(), "once");
}

/// What could be a report not applied here yet, or one the cluster may still
/// free or seal something for, is reported as before, and nothing of it is
/// forgotten: a whole is told again until the cluster has it. So is one heard
/// while this worker does not follow the cluster (its view behind, or held
/// up); a layer of disk the view has an entry for, that is an image, or that
/// a volume's chain names; a layer of memory the view stores, or has a place
/// held or sealed for; and a point the view has, or whose state has a place.
#[tokio::test]
async fn a_whole_or_a_kept_that_may_not_be_applied_yet_is_still_reported() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = cluster(&directory);
    cluster.hold(Some("behind"));
    hear(&cluster, &heard, whole("lyr_behind", &[0])).await;
    hear(&cluster, &heard, kept("pnt_behind", &[4096])).await;
    cluster.hold(None);
    cluster
        .change(|state| {
            state.layers.insert(
                LayerName::from("lyr_granted"),
                Layer {
                    is: LayerIs::Frozen { whole: false },
                    segments: vec![Placed {
                        on: "storage-1".into(),
                        at: 65536,
                        by: "worker-0".into(),
                    }],
                },
            );
            state.images.insert(LayerName::from("lyr_image"));
            state.volumes.insert(
                VolumeName::from("dsk_a"),
                crate::state::Volume {
                    size: 64 << 20,
                    frozen: vec![LayerName::from("lyr_chained")],
                    live: Some(LayerName::from("lyr_chained_live")),
                    open: None,
                    held: None,
                    lost: None,
                    left: None,
                },
            );
            state.memory.insert(
                MemoryLayerName::from("mem_known"),
                crate::state::MemoryLayer {
                    size: 4096,
                    segments: Vec::new(),
                    whole: false,
                    here: Default::default(),
                },
            );
            state
                .memory_placed
                .insert(MemoryLayerName::from("mem_placed"));
            state.points.insert(PointId::from("pnt_known"), a_point());
            state.stated.insert(PointId::from("pnt_placed"));
        })
        .unwrap();
    hear(&cluster, &heard, whole("lyr_granted", &[65536])).await;
    hear(&cluster, &heard, whole("lyr_image", &[0])).await;
    hear(&cluster, &heard, whole("lyr_chained", &[0])).await;
    hear(&cluster, &heard, whole("lyr_chained_live", &[0])).await;
    hear(&cluster, &heard, memory_whole("mem_known", None)).await;
    hear(&cluster, &heard, memory_whole("mem_placed", Some(&[8192]))).await;
    hear(&cluster, &heard, kept_unnamed("pnt_known")).await;
    hear(&cluster, &heard, kept("pnt_placed", &[12288])).await;
    let disk = |name: &str| AnyLayer::Disk(LayerName::from(name)).to_string();
    let memory = |name: &str| AnyLayer::Memory(MemoryLayerName::from(name)).to_string();
    assert_eq!(
        reported(&cluster),
        [
            disk("lyr_behind"),
            String::from("pnt_behind"),
            disk("lyr_granted"),
            disk("lyr_image"),
            disk("lyr_chained"),
            disk("lyr_chained_live"),
            memory("mem_known"),
            memory("mem_placed"),
            String::from("pnt_known"),
            String::from("pnt_placed"),
        ],
        "each is reported"
    );
    assert_eq!(
        heard.take_forgets(),
        Vec::<AnyLayer>::new(),
        "nothing is forgotten"
    );
}

/// What the forgetting rests on: the worker's view has an entry for every
/// disk layer that has a place held or sealed for it in the cluster's state,
/// even one the cluster stores nothing else of, and has every layer of memory
/// with such a place in `memory_placed`. So a whole of such a layer is
/// reported, never forgotten, whatever it names.
#[tokio::test]
async fn a_disk_layer_with_only_a_place_in_the_cluster_is_in_the_view_and_its_whole_is_reported() {
    use virtax_cluster::proto::{self as cluster_proto, segment, stored_layer_name};
    let disk = |name: &str| {
        Some(cluster_proto::StoredLayerName {
            name: Some(stored_layer_name::Name::Disk(name.into())),
        })
    };
    let agreed = virtax_cluster::state::State::from_ordered(
        cluster_proto::State {
            ..Default::default()
        },
        vec![
            cluster_proto::Segment {
                on: "storage-1".into(),
                at: 0,
                r#use: Some(segment::Use::Held(segment::Held {
                    by: "worker-0".into(),
                    layer: disk("lyr_held_only"),
                    ..Default::default()
                })),
            },
            cluster_proto::Segment {
                on: "storage-1".into(),
                at: 65536,
                r#use: Some(segment::Use::Sealed(segment::Sealed {
                    layer: disk("lyr_sealed_only"),
                })),
            },
            cluster_proto::Segment {
                on: "storage-1".into(),
                at: 131072,
                r#use: Some(segment::Use::Held(segment::Held {
                    by: "worker-0".into(),
                    layer: Some(cluster_proto::StoredLayerName {
                        name: Some(stored_layer_name::Name::Memory("mem_held_only".into())),
                    }),
                    ..Default::default()
                })),
            },
        ],
    );
    let view = crate::real::from_cluster(
        &agreed,
        &crate::real::Fitted {
            kernel: "/kernel".into(),
            command_line: String::new(),
            firmware: None,
            inside: None,
            kek: None,
        },
    );
    for layer in ["lyr_held_only", "lyr_sealed_only"] {
        assert!(
            view.layers.contains_key(&LayerName::from(layer)),
            "{layer} has an entry in the view: {:?}",
            view.layers.keys().collect::<Vec<_>>()
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = cluster(&directory);
    cluster.change(|state| *state = view.clone()).unwrap();
    assert!(
        view.memory_placed
            .contains(&MemoryLayerName::from("mem_held_only"))
            && !view
                .memory
                .contains_key(&MemoryLayerName::from("mem_held_only")),
        "a layer of memory with only a place held is placed, not stored"
    );
    for layer in ["lyr_held_only", "lyr_sealed_only"] {
        hear(
            &cluster,
            &heard,
            whole_unnamed(wire::any_layer::Kind::Disk(layer.into())),
        )
        .await;
    }
    hear(&cluster, &heard, memory_whole("mem_held_only", Some(&[0]))).await;
    assert_eq!(
        cluster.registered().len(),
        3,
        "each whole is reported, the cluster freeing what is held for it: {:?}",
        cluster.registered()
    );
    assert_eq!(
        heard.take_forgets(),
        Vec::<AnyLayer>::new(),
        "neither is forgotten"
    );
}

/// A point the cluster knows no more, whose state still has a place held by a
/// worker (a late grant of a keep the point's removal overtook): the cluster
/// frees that place when the point's kept is reported. So a kept told again
/// that names only its written place, free since, is reported while a place
/// is still held for the state, and forgotten once none is.
#[tokio::test]
async fn a_kept_of_a_point_gone_is_reported_while_a_place_is_still_held_for_its_state() {
    use virtax_cluster::proto::{self as cluster_proto, segment, stored_layer_name};
    let fitted = crate::real::Fitted {
        kernel: "/kernel".into(),
        command_line: String::new(),
        firmware: None,
        inside: None,
        kek: None,
    };
    let held_for_the_state = virtax_cluster::state::State::from_ordered(
        cluster_proto::State {
            ..Default::default()
        },
        vec![cluster_proto::Segment {
            on: "storage-1".into(),
            at: 65536,
            r#use: Some(segment::Use::Held(segment::Held {
                by: "worker-1".into(),
                layer: Some(cluster_proto::StoredLayerName {
                    name: Some(stored_layer_name::Name::State("pnt_left".into())),
                }),
                ..Default::default()
            })),
        }],
    );
    for (agreed, reported) in [
        (held_for_the_state, true),
        (virtax_cluster::state::State::default(), false),
    ] {
        let view = crate::real::from_cluster(&agreed, &fitted);
        assert!(!view.points.contains_key(&PointId::from("pnt_left")));
        let directory = tempfile::tempdir().unwrap();
        let heard = Arc::new(Hearing::default());
        let cluster = cluster(&directory);
        cluster.change(|state| *state = view.clone()).unwrap();
        hear(&cluster, &heard, kept("pnt_left", &[0])).await;
        match reported {
            true => {
                assert_eq!(
                    cluster.registered(),
                    vec![Change::Kept {
                        point: PointId::from("pnt_left"),
                        of: Some(vec![("storage-1".into(), 0)]),
                    }],
                    "reported, for the cluster to free what is still held for the state"
                );
                assert_eq!(heard.take_forgets(), Vec::<AnyLayer>::new());
            }
            false => {
                assert_eq!(cluster.registered(), Vec::<Change>::new());
                assert_eq!(
                    heard.take_forgets(),
                    vec![AnyLayer::State(PointId::from("pnt_left"))],
                    "with no place left for the state, forgotten"
                );
            }
        }
    }
}

/// A cluster as this worker's real one is while reports of its own are on
/// their way: what `pending` names is reported whole or kept, not agreed or
/// refused yet; what `granted` names has a grant on its way; and its view
/// becomes `catching_up` the moment it is asked whether it follows, as one
/// batch of agreed changes carrying the catch-up and this program's first
/// report would make it.
struct Pending {
    local: Local,
    pending: std::sync::Mutex<Vec<AnyLayer>>,
    granted: std::sync::Mutex<Vec<AnyLayer>>,
    catching_up: std::sync::Mutex<Option<State>>,
}

impl Pending {
    fn over(local: Local) -> Self {
        Self {
            local,
            pending: std::sync::Mutex::default(),
            granted: std::sync::Mutex::default(),
            catching_up: std::sync::Mutex::default(),
        }
    }
}

impl Cluster for Pending {
    fn node(&self) -> &NodeName {
        self.local.node()
    }

    fn state(&self) -> Arc<crate::state::State> {
        self.local.state()
    }

    fn own_report_pending(&self, thing: &AnyLayer) -> bool {
        self.pending.lock().unwrap().contains(thing)
    }

    fn granted_to(&self, layer: &AnyLayer) -> Vec<Placed> {
        let granted = self.granted.lock().unwrap().contains(layer);
        match granted {
            true => vec![Placed {
                on: "storage-1".into(),
                at: 0,
                by: "worker-0".into(),
            }],
            false => Vec::new(),
        }
    }

    fn follows_now(&self) -> bool {
        let caught = self.catching_up.lock().unwrap().take();
        if let Some(caught) = caught {
            self.local.change(|state| *state = caught).unwrap();
        }
        true
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.local.changes()
    }

    fn position(&self) -> u64 {
        self.local.position()
    }

    fn register(&self, change: Change) {
        self.local.register(change);
    }

    async fn decide(&self, change: Change) -> Result<(), String> {
        self.local.decide(change).await
    }

    async fn grant(&self, layer: &AnyLayer) -> Result<Placed, crate::state::Refused> {
        self.local.grant(layer).await
    }

    async fn usage(&self, usage: virtax_cluster::Usage) {
        self.local.usage(usage).await;
    }
}

/// A report of this worker's own that a thing is whole or kept, still on its
/// way, may show in its view as applied: a kept of a point the cluster knows
/// no more shows the state's places free, as the agreed change will leave
/// them. A whole or kept told again meanwhile is never forgotten, of a layer
/// of disk or memory or a point's state: it is reported, and forgotten only
/// when told again once nothing of its own is on its way.
#[tokio::test]
async fn nothing_with_a_report_of_this_worker_s_own_on_its_way_is_forgotten() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let things = [
        AnyLayer::Disk(LayerName::from("lyr_pending")),
        AnyLayer::Memory(MemoryLayerName::from("mem_pending")),
        AnyLayer::State(PointId::from("pnt_pending")),
    ];
    let cluster = Pending::over(cluster(&directory));
    *cluster.pending.lock().unwrap() = things.to_vec();
    let tell = |thing: &AnyLayer| match thing {
        AnyLayer::Disk(name) => whole(&name.0, &[0]),
        AnyLayer::Memory(name) => told(wire::told::Told::Whole(wire::TellWhole {
            layer: Some(wire::AnyLayer {
                kind: Some(wire::any_layer::Kind::Memory(name.0.clone())),
            }),
            of: places(&[4096]),
        })),
        AnyLayer::State(point) => kept(&point.0, &[8192]),
    };
    for thing in &things {
        hear(&cluster, &heard, tell(thing)).await;
    }
    assert_eq!(
        cluster.local.registered().len(),
        3,
        "each is reported while its own report is on its way: {:?}",
        cluster.local.registered()
    );
    assert_eq!(
        heard.take_forgets(),
        Vec::<AnyLayer>::new(),
        "none is forgotten"
    );
    cluster.pending.lock().unwrap().clear();
    for thing in &things {
        hear(&cluster, &heard, tell(thing)).await;
    }
    assert_eq!(
        cluster.local.registered().len(),
        3,
        "nothing more is reported"
    );
    assert_eq!(
        heard.take_forgets(),
        things.to_vec(),
        "told again once nothing of its own is on its way, each is forgotten"
    );
}

/// The three kinds told again, each of a thing the cluster has no record of.
fn three() -> ([AnyLayer; 3], impl Fn(&AnyLayer) -> wire::talk_answer::Said) {
    let things = [
        AnyLayer::Disk(LayerName::from("lyr_new")),
        AnyLayer::Memory(MemoryLayerName::from("mem_new")),
        AnyLayer::State(PointId::from("pnt_new")),
    ];
    let tell = |thing: &AnyLayer| match thing {
        AnyLayer::Disk(name) => whole(&name.0, &[0]),
        AnyLayer::Memory(name) => memory_whole(&name.0, Some(&[4096])),
        AnyLayer::State(point) => kept(&point.0, &[8192]),
    };
    (things, tell)
}

/// A grant of a thing on its way is a record the view does not show yet: a
/// whole or kept told meanwhile is reported, never forgotten.
#[tokio::test]
async fn a_whole_or_a_kept_of_a_thing_with_a_grant_on_its_way_is_reported() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Pending::over(cluster(&directory));
    let (things, tell) = three();
    *cluster.granted.lock().unwrap() = things.to_vec();
    for thing in &things {
        hear(&cluster, &heard, tell(thing)).await;
    }
    assert_eq!(reported(&cluster.local).len(), 3, "each is reported");
    assert_eq!(
        heard.take_forgets(),
        Vec::<AnyLayer>::new(),
        "none is forgotten"
    );
}

/// Whether this worker follows the cluster is asked before its view is read:
/// a view taken before the answer can be older than it, as after a restart,
/// when one batch of agreed changes carries both the catch-up (the things'
/// records) and this program's first report. Decided on the older view, a
/// report the cluster has not agreed would be forgotten and never told again.
#[tokio::test]
async fn a_view_older_than_the_answer_that_this_worker_follows_never_forgets() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Pending::over(cluster(&directory));
    let (things, tell) = three();
    let mut caught = State::new(64 << 20, Vec::new());
    caught.layers.insert(
        LayerName::from("lyr_new"),
        Layer {
            is: LayerIs::Frozen { whole: false },
            segments: Vec::new(),
        },
    );
    caught
        .memory_placed
        .insert(MemoryLayerName::from("mem_new"));
    caught.stated.insert(PointId::from("pnt_new"));
    for thing in &things {
        *cluster.catching_up.lock().unwrap() = Some(caught.clone());
        cluster
            .local
            .change(|state| *state = State::new(64 << 20, Vec::new()))
            .unwrap();
        hear(&cluster, &heard, tell(thing)).await;
    }
    assert_eq!(
        reported(&cluster.local).len(),
        3,
        "each is reported, on the view as it is once this worker follows"
    );
    assert_eq!(
        heard.take_forgets(),
        Vec::<AnyLayer>::new(),
        "none is forgotten"
    );
}

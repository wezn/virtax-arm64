use virtax_cluster::proto as cluster;
use virtax_machine::proto::Phase as Wire;

use crate::state::{AnyLayer, Change, Phase, Placed};

#[expect(
    clippy::large_enum_variant,
    reason = "a report is made and handed on at once, never kept in numbers"
)]
pub enum Reporting {
    Reported(cluster::Reported),
    Lacking(&'static str),
    Unreported,
}

fn phase(phase: Phase) -> Wire {
    match phase {
        Phase::Stopped => Wire::Stopped,
        Phase::Running => Wire::Running,
        Phase::Paused => Wire::Paused,
        Phase::Hibernated => Wire::Hibernated,
    }
}

pub(crate) fn layer(layer: &AnyLayer) -> Option<cluster::StoredLayerName> {
    use cluster::stored_layer_name::Name;
    Some(cluster::StoredLayerName {
        name: Some(match layer {
            AnyLayer::Disk(name) => Name::Disk(name.0.clone()),
            AnyLayer::Memory(name) => Name::Memory(name.0.clone()),
            AnyLayer::State(point) => Name::State(point.0.clone()),
        }),
    })
}

pub fn granted(segment: &Placed, to: &AnyLayer) -> Reporting {
    let Some(to) = layer(to) else {
        return Reporting::Lacking("a segment of a point's state");
    };
    Reporting::Reported(cluster::Reported {
        reported: Some(cluster::reported::Reported::Granted(
            cluster::reported::Granted {
                runs: Vec::new(),
                granted: Some(cluster::Segment {
                    on: segment.on.0.clone(),
                    at: segment.at,
                    r#use: Some(cluster::segment::Use::Held(cluster::segment::Held {
                        by: segment.by.0.clone(),
                        layer: Some(to.clone()),
                        ..Default::default()
                    })),
                }),
                to: Some(to),
                by: segment.by.0.clone(),
                also: Vec::new(),
            },
        )),
        ..Default::default()
    })
}

fn memory_region(region: &crate::state::Region) -> cluster::MemoryRegion {
    cluster::MemoryRegion {
        at: region.at,
        size: region.size,
        layers: region.layers.iter().map(|layer| layer.0.clone()).collect(),
    }
}

pub fn reporting(change: &Change) -> Reporting {
    use cluster::reported::Reported as R;
    let reported = match change {
        Change::Transition { machine, to, on } => R::Transition(cluster::Transition {
            machine: machine.0.clone(),
            to: phase(*to).into(),
            on: on.0.clone(),
        }),
        Change::Whole { layer: whole, .. } => match layer(whole) {
            Some(name) => R::Whole(name),
            None => R::Kept(match whole {
                AnyLayer::State(point) => point.0.clone(),
                AnyLayer::Disk(_) | AnyLayer::Memory(_) => return Reporting::Unreported,
            }),
        },
        Change::Frozen { volume, live } => R::Frozen(cluster::reported::Frozen {
            frozen: volume.0.clone(),
            live: live.0.clone(),
        }),
        Change::Here { layer, on } => R::Here(cluster::reported::Here {
            here: layer.0.clone(),
            on: on.0.clone(),
        }),
        Change::Gone { layer, on } => R::Gone(cluster::reported::Gone {
            gone: layer.0.clone(),
            on: on.0.clone(),
        }),
        Change::Kept { point, .. } => R::Kept(point.0.clone()),
        Change::Local { kept, agreed } => R::Local(cluster::reported::Local {
            layers: kept.iter().filter_map(layer).collect(),
            incarnation: agreed.0,
            sequence: agreed.1,
            ..Default::default()
        }),
        Change::DiskReady {
            disk,
            size,
            says,
            layer,
        } => R::Ready(cluster::ReadyDisk {
            disk: disk.0.clone(),
            size: *size,
            says: says.clone(),
            layer: layer
                .as_ref()
                .map(|layer| layer.0.clone())
                .unwrap_or_default(),
        }),
        Change::Ended { machine, how } => R::Ended(cluster::Ended {
            machine: machine.0.clone(),
            how: Some(match how {
                crate::state::Ended::Code(code) => cluster::ended::How::Code(*code),
                crate::state::Ended::Signal(signal) => cluster::ended::How::Signal(signal.clone()),
            }),
        }),
        Change::HoldsNothing { layer } => R::HoldsNothing(layer.0.clone()),
        Change::DiskFailed { disk, why } => R::Failed(cluster::reported::Failed {
            failed: disk.0.clone(),
            why: why.clone(),
        }),
        Change::DiskWaiting { disk, why } => R::DiskWaiting(cluster::reported::DiskWaiting {
            disk: disk.0.clone(),
            why: why.clone(),
        }),
        Change::Resolved { disk, digest } => R::Resolved(cluster::reported::Resolved {
            disk: disk.0.clone(),
            digest: digest.0.clone(),
        }),
        Change::Unreadable { layer, why } => R::Unreadable(cluster::reported::Unreadable {
            layer: layer.0.clone(),
            why: why.clone(),
        }),
        Change::Moved { machine, to, from } => R::Moved(cluster::reported::Moved {
            machine: machine.0.clone(),
            to: to.0.clone(),
            from: from.0.clone(),
        }),
        Change::Stayed {
            machine,
            why,
            doing,
            point,
        } => R::Stayed(cluster::reported::Stayed {
            machine: machine.0.clone(),
            why: why.clone(),
            doing: match doing {
                crate::state::Doing::Move => cluster::Doing::Move,
                crate::state::Doing::Hibernation => cluster::Doing::Hibernation,
                crate::state::Doing::Start => cluster::Doing::Start,
                crate::state::Doing::Run => cluster::Doing::Run,
            }
            .into(),
            at: None,
            point: point
                .as_ref()
                .map(|point| point.0.clone())
                .unwrap_or_default(),
        }),
        Change::Lost { volume, live, .. } => R::Lost(cluster::reported::Lost {
            volume: volume.0.clone(),
            live: live.0.clone(),
        }),
        Change::Found { volume, live, .. } => R::Found(cluster::reported::Found {
            volume: volume.0.clone(),
            live: live.0.clone(),
        }),
        Change::Waiting { machine, why } => R::Waiting(cluster::reported::Waiting {
            machine: machine.0.clone(),
            why: why.clone(),
        }),
        Change::Reached {
            machine,
            asked,
            memory,
        } => R::Reached(cluster::reported::Reached {
            machine: machine.0.clone(),
            asked: *asked,
            memory: *memory,
        }),
        Change::Taken {
            point,
            machine,
            taken,
        } => R::Taken(cluster::TakenHere {
            point: point.0.clone(),
            of: Some(cluster::Taken {
                memory: taken.memory.iter().map(memory_region).collect(),
                disks: taken
                    .disks
                    .iter()
                    .map(|disk| cluster::TakenDisk {
                        name: disk.name.0.clone(),
                        volume: disk.volume.0.clone(),
                        top: taken
                            .tops
                            .get(&disk.name)
                            .map(|top| top.0.clone())
                            .unwrap_or_default(),
                    })
                    .collect(),
            }),
            machine: machine.0.clone(),
        }),
        Change::Regions { machine, regions } => R::Regions(cluster::Regions {
            machine: machine.0.clone(),
            are: regions.iter().map(memory_region).collect(),
            ..Default::default()
        }),
        Change::GivenBack {
            layer: given,
            segments,
            by,
        } => R::GivenBack(cluster::reported::GivenBack {
            runs: Vec::new(),
            layer: layer(given),
            segments: segments
                .iter()
                .map(|(on, at)| cluster::SegmentAt {
                    on: on.0.clone(),
                    at: *at,
                })
                .collect(),
            node: by.0.clone(),
        }),
        Change::Dropped { volumes, by } => R::Dropped(cluster::reported::Dropped {
            node: by.0.clone(),
            volumes: volumes.iter().map(|volume| volume.0.clone()).collect(),
        }),
        Change::Pushed { .. } => return Reporting::Unreported,
    };
    let made_of = match change {
        Change::Whole { of: Some(of), .. } | Change::Kept { of: Some(of), .. } => {
            Some(cluster::Places {
                places: of
                    .iter()
                    .map(|(on, at)| cluster::SegmentAt {
                        on: on.0.clone(),
                        at: *at,
                    })
                    .collect(),
            })
        }
        _ => None,
    };
    Reporting::Reported(cluster::Reported {
        reported: Some(reported),
        made_of,
        ..Default::default()
    })
}

/// `reported` as the agreed rules have it said: from rules 5 what the
/// storage keeps is said as what it no longer keeps of what the cluster's
/// state, `agreed`, holds for `node`. A machine's regions are said whole at
/// every rule: other changes than this worker's reports take them out in the
/// cluster (a move's arrival, a hibernation, a stop, a switch), so what
/// changed since the agreed state is not what changed since the state the
/// report is applied to, and the regions left out as unchanged would be lost.
pub fn said_as_changed(
    agreed: &virtax_cluster::state::State,
    node: &str,
    mut reported: cluster::Reported,
) -> cluster::Reported {
    use cluster::reported::Reported as R;
    if let Some(R::Local(local)) = reported.reported.as_mut() {
        local_changed(agreed, node, local);
    }
    reported
}

/// Turns every layer the storage keeps, `local.layers`, into the layers
/// `agreed` holds places for by `node`, of memory or of a point's state,
/// that the storage does not keep: the only ones the cluster could let go.
fn local_changed(
    agreed: &virtax_cluster::state::State,
    node: &str,
    local: &mut cluster::reported::Local,
) {
    use cluster::segment::Use;
    use cluster::stored_layer_name::Name;
    let named = |layer: &cluster::StoredLayerName| match &layer.name {
        Some(Name::Memory(name)) => Some((1, name.clone())),
        Some(Name::State(point)) => Some((2, point.clone())),
        Some(Name::Disk(_)) | None => None,
    };
    let kept: std::collections::BTreeSet<(u8, String)> =
        local.layers.iter().filter_map(named).collect();
    let mut seen = std::collections::BTreeSet::new();
    let mut not_kept: Vec<cluster::StoredLayerName> = Vec::new();
    for (_, segment) in agreed.segments().held_by_holder(node) {
        if let Some(Use::Held(held)) = &segment.r#use
            && held.by == node
            && let Some(layer) = held.layer.as_ref()
            && let Some(name) = named(layer)
            && !kept.contains(&name)
            && seen.insert(name)
        {
            not_kept.push(layer.clone());
        }
    }
    local.layers = Vec::new();
    local.not_kept = not_kept;
    local.changed = true;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wholes_places_travel_only_once_the_fourth_rules_are_agreed() {
        let whole = |of: Option<Vec<(crate::names::PoolVolumeName, u64)>>| {
            let Reporting::Reported(reported) = reporting(&Change::Whole {
                layer: AnyLayer::Disk("v-1".into()),
                of,
            }) else {
                panic!("a whole is reported");
            };
            reported
        };
        let named = whole(Some(vec![
            ("storage-1".into(), 0),
            ("storage-1".into(), 64 << 20),
        ]));
        let places = Some(cluster::Places {
            places: vec![
                cluster::SegmentAt {
                    on: "storage-1".into(),
                    at: 0,
                },
                cluster::SegmentAt {
                    on: "storage-1".into(),
                    at: 64 << 20,
                },
            ],
        });
        assert_eq!(named.clone().made_of, places);
        assert_eq!(
            whole(None).made_of,
            None,
            "a storage server that does not know them all names none"
        );
        let Reporting::Reported(kept) = reporting(&Change::Kept {
            point: "p".into(),
            of: Some(vec![("storage-1".into(), 0)]),
        }) else {
            panic!("a kept state is reported");
        };
        assert_eq!(
            kept.clone().made_of.map(|of| of.places.len()),
            Some(1),
            "a point's kept state names its places as a whole layer does"
        );
    }

    /// From the tenth rules a capture's word names each disk's top as the
    /// record reads it (#1959): the layer a frozen disk was frozen out of,
    /// the top frozen layer of one left as it is, and none for a disk with
    /// no frozen layer, whose point disk then names no layer.
    #[test]
    fn a_capture_s_word_names_each_disk_s_top_and_none_for_a_disk_with_no_frozen_layer() {
        let disk = |name: &str| crate::state::Disk {
            name: name.into(),
            volume: format!("p1.{name}").as_str().into(),
        };
        let Reporting::Reported(reported) = reporting(&Change::Taken {
            point: "p1".into(),
            machine: "m1".into(),
            taken: crate::state::Taken {
                of: None,
                on: "worker-0".into(),
                state: crate::state::Saved(Vec::new()),
                memory: Vec::new(),
                disks: vec![disk("boot"), disk("idle"), disk("fresh")],
                tops: std::collections::BTreeMap::from([
                    ("boot".into(), "d1-live".into()),
                    ("idle".into(), "d2-base".into()),
                ]),
            },
        }) else {
            panic!("a taken point is reported");
        };
        let Some(cluster::reported::Reported::Taken(taken)) = reported.reported else {
            panic!("as taken");
        };
        let tops: Vec<(String, String)> = taken
            .of
            .expect("what was taken")
            .disks
            .into_iter()
            .map(|disk| (disk.name, disk.top))
            .collect();
        assert_eq!(
            tops,
            [
                (String::from("boot"), String::from("d1-live")),
                (String::from("idle"), String::from("d2-base")),
                (String::from("fresh"), String::new()),
            ],
            "the top read by name, absent for a disk with no frozen layer"
        );
    }

    #[test]
    fn a_ready_disk_says_the_layer_it_was_made_into() {
        let Reporting::Reported(reported) = reporting(&Change::DiskReady {
            disk: "dsk_a".into(),
            size: 1 << 30,
            says: None,
            layer: Some("image-aa0fa572d0630601cc88d8f4-n9".into()),
        }) else {
            panic!("a ready disk is reported");
        };
        let Some(cluster::reported::Reported::Ready(ready)) = reported.reported else {
            panic!("as ready");
        };
        assert_eq!(ready.layer, "image-aa0fa572d0630601cc88d8f4-n9");
    }

    #[test]
    fn a_point_taken_names_the_machine_it_was_taken_of() {
        let Reporting::Reported(reported) = reporting(&Change::Taken {
            point: "m.sleep".into(),
            machine: "m".into(),
            taken: crate::state::Taken {
                of: None,
                on: "worker-0".into(),
                state: crate::state::Saved(Vec::new()),
                memory: Vec::new(),
                disks: Vec::new(),
                tops: std::collections::BTreeMap::new(),
            },
        }) else {
            panic!("a taken point is reported");
        };
        let Some(cluster::reported::Reported::Taken(taken)) = reported.reported else {
            panic!("as taken");
        };
        assert_eq!(
            (taken.point.as_str(), taken.machine.as_str()),
            ("m.sleep", "m")
        );
    }

    #[test]
    fn segments_given_back_are_reported_with_the_node_that_held_them() {
        let Reporting::Reported(reported) = reporting(&Change::GivenBack {
            layer: AnyLayer::Disk("v-0".into()),
            segments: vec![("storage-1".into(), 64 << 20)],
            by: "worker-0".into(),
        }) else {
            panic!("segments given back are reported");
        };
        let Some(cluster::reported::Reported::GivenBack(given)) = reported.reported else {
            panic!("as given back");
        };
        assert_eq!(given.node, "worker-0");
        assert_eq!(
            given.segments,
            vec![cluster::SegmentAt {
                on: "storage-1".into(),
                at: 64 << 20
            }]
        );
        assert_eq!(given.layer, layer(&AnyLayer::Disk("v-0".into())));
    }

    #[test]
    fn what_the_worker_saw_is_reported_as_the_cluster_names_it() {
        let Reporting::Reported(reported) = reporting(&Change::Transition {
            machine: "m".into(),
            to: Phase::Hibernated,
            on: "worker-0".into(),
        }) else {
            panic!("a transition is reported");
        };
        assert_eq!(
            reported.reported,
            Some(cluster::reported::Reported::Transition(
                cluster::Transition {
                    machine: "m".into(),
                    to: Wire::Hibernated.into(),
                    on: "worker-0".into(),
                }
            ))
        );
        assert!(matches!(
            reporting(&Change::Whole {
                layer: AnyLayer::State("p".into()),
                of: None,
            }),
            Reporting::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Whole(cluster::StoredLayerName {
                    name: Some(cluster::stored_layer_name::Name::State(point))
                })),
                ..
            }) if point == "p"
        ));
        assert!(matches!(
            reporting(&Change::Regions {
                machine: "m".into(),
                regions: Vec::new()
            }),
            Reporting::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Regions(_)),
                ..
            })
        ));
        assert!(matches!(
            reporting(&Change::Resolved {
                disk: "dsk_a".into(),
                digest: "sha256:ab".into(),
            }),
            Reporting::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Resolved(cluster::reported::Resolved { disk, digest })),
                ..
            }) if disk == "dsk_a" && digest == "sha256:ab"
        ));
        assert!(matches!(
            reporting(&Change::Unreadable {
                layer: "image-ab-1".into(),
                why: "two segments are its Map segment 0".into(),
            }),
            Reporting::Reported(cluster::Reported {
                reported: Some(cluster::reported::Reported::Unreadable(cluster::reported::Unreadable { layer, why })),
                ..
            }) if layer == "image-ab-1" && why == "two segments are its Map segment 0"
        ));
        let segment = Placed {
            on: "pool".into(),
            at: 64,
            by: "worker-0".into(),
        };
        assert!(matches!(
            granted(&segment, &AnyLayer::Memory("own".into())),
            Reporting::Reported(_)
        ));
        assert!(matches!(
            granted(&segment, &AnyLayer::State("p".into())),
            Reporting::Reported(_)
        ));
    }

    #[test]
    fn a_local_report_says_where_its_worker_s_agreed_reports_stood() {
        let Reporting::Reported(reported) = reporting(&Change::Local {
            kept: vec![AnyLayer::Memory("m-1".into())],
            agreed: (3, 7),
        }) else {
            panic!("a Local is reported");
        };
        let Some(cluster::reported::Reported::Local(local)) = reported.reported else {
            panic!("a Local report");
        };
        assert_eq!((local.incarnation, local.sequence), (3, 7));
        assert_eq!(local.layers.len(), 1);
    }

    fn region(at: u64, layer: &str) -> cluster::MemoryRegion {
        cluster::MemoryRegion {
            at,
            size: 1 << 20,
            layers: vec![layer.into()],
        }
    }

    fn agreed_with(rules: u32, had: Vec<cluster::MemoryRegion>) -> virtax_cluster::state::State {
        let mut agreed = virtax_cluster::state::State::from(cluster::State {
            rules,
            ..Default::default()
        });
        let rows = (0u64..)
            .zip(had)
            .map(|(ordinal, region)| virtax_cluster::state::Region {
                ordinal,
                region: cluster::MachineRegion {
                    machine: "m".into(),
                    at: region.at,
                    size: region.size,
                    layers: region.layers,
                },
            });
        let Ok(()) = agreed.put_many::<virtax_cluster::state::Regions>(rows);
        agreed
    }

    fn regions_now(are: Vec<cluster::MemoryRegion>) -> cluster::Reported {
        cluster::Reported {
            reported: Some(cluster::reported::Reported::Regions(cluster::Regions {
                machine: "m".into(),
                are,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn said_regions(reported: cluster::Reported) -> cluster::Regions {
        match reported.reported {
            Some(cluster::reported::Reported::Regions(regions)) => regions,
            other => panic!("regions are reported: {other:?}"),
        }
    }

    #[test]
    fn a_machines_regions_are_said_whole_below_the_fifth_rules() {
        let now = vec![region(0, "a.2"), region(1 << 20, "b.1")];
        let said = said_regions(said_as_changed(
            &agreed_with(4, vec![region(0, "a.1")]),
            "worker-0",
            regions_now(now.clone()),
        ));
        assert!(!said.changed);
        assert_eq!(said.are, now);
        assert!(said.put.is_empty() && said.removed.is_empty());
    }

    #[test]
    fn from_the_fifth_rules_a_machines_regions_are_still_said_whole() {
        let now = vec![
            region(0, "a.2"),
            region(1 << 20, "b.1"),
            region(3 << 20, "d.1"),
        ];
        let said = said_regions(said_as_changed(
            &agreed_with(
                5,
                vec![
                    region(0, "a.1"),
                    region(1 << 20, "b.1"),
                    region(2 << 20, "c.1"),
                ],
            ),
            "worker-0",
            regions_now(now.clone()),
        ));
        assert!(!said.changed, "never as what changed");
        assert_eq!(said.are, now, "every region, the unchanged among them");
        assert!(said.put.is_empty() && said.removed.is_empty());
    }

    #[test]
    fn from_the_fifth_rules_the_storage_names_only_what_it_no_longer_keeps() {
        use cluster::stored_layer_name::Name;
        let memory = |name: &str| cluster::StoredLayerName {
            name: Some(Name::Memory(name.into())),
        };
        let held = |at: u64, by: &str, layer: &str| cluster::Segment {
            on: "storage-1".into(),
            at,
            r#use: Some(cluster::segment::Use::Held(cluster::segment::Held {
                by: by.into(),
                layer: Some(memory(layer)),
                ..Default::default()
            })),
        };
        let agreed = virtax_cluster::state::State::from_ordered(
            cluster::State {
                rules: 5,
                ..Default::default()
            },
            vec![
                held(0, "worker-0", "kept.1"),
                held(1, "worker-0", "lost.1"),
                held(2, "worker-0", "lost.1"),
                held(3, "worker-1", "theirs.1"),
            ],
        );
        let reported = cluster::Reported {
            reported: Some(cluster::reported::Reported::Local(
                cluster::reported::Local {
                    layers: vec![memory("kept.1")],
                    incarnation: 3,
                    sequence: 7,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let Some(cluster::reported::Reported::Local(local)) =
            said_as_changed(&agreed, "worker-0", reported).reported
        else {
            panic!("what the storage keeps is reported");
        };
        assert!(local.changed);
        assert!(local.layers.is_empty(), "nothing is said whole");
        assert_eq!(
            local.not_kept,
            vec![memory("lost.1")],
            "once, and only this worker's"
        );
        assert_eq!((local.incarnation, local.sequence), (3, 7));
    }

    /// A cluster at the fifth rules with machine `m` running on worker-0,
    /// whose regions are `had`.
    fn cluster_with(had: &[cluster::MemoryRegion]) -> virtax_cluster::state::State {
        let mut agreed = crate::machines_held::with(
            cluster::State {
                rules: 5,
                ..Default::default()
            },
            [cluster::Placed {
                id: "m".into(),
                on: Some("worker-0".into()),
                phase: virtax_machine::proto::Phase::Running.into(),
                ..Default::default()
            }],
        );
        let rows = (0u64..)
            .zip(had)
            .map(|(ordinal, region)| virtax_cluster::state::Region {
                ordinal,
                region: cluster::MachineRegion {
                    machine: "m".into(),
                    at: region.at,
                    size: region.size,
                    layers: region.layers.clone(),
                },
            });
        let Ok(()) = agreed.put_many::<virtax_cluster::state::Regions>(rows);
        agreed
    }

    /// The worker's view still has a machine's regions that the cluster has
    /// already taken out by a change of another (a move's arrival, a
    /// hibernation, a switch, as after a wake on this worker): what it
    /// reports of the regions it has now leaves the cluster with all of
    /// them, and never with none.
    #[test]
    fn a_machines_regions_reported_after_the_cluster_forgot_them_are_all_in_the_cluster() {
        let now = vec![region(0, "m.under"), region(1 << 20, "m.own")];
        let view = cluster_with(&now);
        let mut forgot = cluster_with(&[]);
        let said = said_as_changed(&view, "worker-0", regions_now(now.clone()));
        let applied = virtax_cluster::apply::apply_to(
            &mut forgot,
            cluster::Change {
                change: Some(cluster::change::Change::Reported(cluster::Reported {
                    by: "worker-0".into(),
                    ..said
                })),
            },
        );
        assert!(
            matches!(applied, virtax_cluster::apply::Outcome::Done(_)),
            "the report is taken: {applied:?}"
        );
        let regions: Vec<(u64, Vec<String>)> = forgot
            .table::<virtax_cluster::state::Regions>()
            .of_machine("m")
            .map(|region| (region.at, region.layers.clone()))
            .collect();
        assert_eq!(
            regions,
            now.iter()
                .map(|region| (region.at, region.layers.clone()))
                .collect::<Vec<_>>(),
            "the cluster knows every region of the machine"
        );
    }
}

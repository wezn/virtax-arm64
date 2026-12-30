use std::sync::Arc;

use super::*;
use crate::cluster::Local;
use crate::state::State;

#[tokio::test]
async fn a_volume_told_dropped_is_no_longer_frozen_as_this_worker_heard_it() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Frozen(wire::TellFrozen {
            volume: "dsk_a".into(),
            live: "dsk_a.2".into(),
            top: "dsk_a.1".into(),
        })),
    )
    .await;
    assert_eq!(
        heard.read(|heard| heard.frozen.get(&VolumeName::from("dsk_a")).cloned()),
        Some(LayerName::from("dsk_a.2"))
    );
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Dropped(wire::TellDropped {
            volume: "dsk_a".into(),
        })),
    )
    .await;
    assert_eq!(
        heard.read(|heard| heard.frozen.get(&VolumeName::from("dsk_a")).cloned()),
        None,
        "once the volume is let go, what this worker last froze of it is no longer its live layer: it is warmed again over the chain the state names"
    );
}

/// A storage server started again alone, which names the layer a warm
/// volume's writes go to, is believed over a freeze this worker heard of it
/// before: its last word wins, whichever kind it is.
#[tokio::test]
async fn a_warm_that_names_its_live_layer_wins_over_an_older_freeze() {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let volume = VolumeName::from("dsk_a");
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Frozen(wire::TellFrozen {
            volume: "dsk_a".into(),
            live: "dsk_a.2".into(),
            top: "dsk_a.1".into(),
        })),
    )
    .await;
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Warm(wire::TellWarm {
            volume: "dsk_a".into(),
            live: "dsk_a.3".into(),
            held: false,
        })),
    )
    .await;
    assert_eq!(
        heard.read(|heard| (
            heard.frozen.get(&volume).cloned(),
            heard.lives.get(&volume).cloned()
        )),
        (None, Some(LayerName::from("dsk_a.3"))),
        "the older freeze is forgotten and the layer the warm named is the one"
    );
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Warm(wire::TellWarm {
            volume: "dsk_a".into(),
            live: String::new(),
            held: false,
        })),
    )
    .await;
    assert_eq!(
        heard.read(|heard| heard.lives.get(&volume).cloned()),
        None,
        "a warm from a storage server that does not say forgets what one said"
    );
}

/// A volume ordered given up is taken as given up only once the storage
/// server says it is dropped; a GiveUp it refuses leaves it to be let go
/// again, as it was.
#[tokio::test]
async fn a_volume_is_given_up_only_once_the_storage_server_says_so() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 << 20, Vec::new()),
        )
        .unwrap(),
    );
    let link = Link::open(directory.path().join("nobody.sock"), cluster.clone());
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let volume = VolumeName::from("dsk_a");
    let state = |link: &Link| {
        link.heard.read(|heard| {
            (
                heard.giving_up.contains(&volume),
                heard.given_up.contains(&volume),
            )
        })
    };
    link.order(Order::GiveUp(volume.clone()));
    assert_eq!(state(&link), (true, false), "ordered, not answered");
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Failed(wire::TellFailed {
            order: Some(wire::Ordered {
                order: Some(wire::ordered::Order::GiveUp(wire::OrderGiveUp {
                    volume: "dsk_a".into(),
                })),
                trace: None,
            }),
            why: "volume dsk_a is not released".into(),
            ..Default::default()
        })),
    )
    .await;
    assert_eq!(state(&link), (false, false), "refused: not given up");
    assert!(
        !link
            .heard
            .read(|heard| heard.give_up_refused.contains(&volume)),
        "a failure that does not say the layer takes writes is retried as a GiveUp"
    );
    link.order(Order::GiveUp(volume.clone()));
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Failed(wire::TellFailed {
            order: Some(wire::Ordered {
                order: Some(wire::ordered::Order::GiveUp(wire::OrderGiveUp {
                    volume: "dsk_a".into(),
                })),
                trace: None,
            }),
            why: "volume dsk_a is not released: its live layer takes writes here".into(),
            takes_writes: true,
            no_room: false,
        })),
    )
    .await;
    assert!(
        link.heard
            .read(|heard| heard.give_up_refused.contains(&volume)),
        "refused because the layer takes writes: let go by a Drop from then on"
    );
    link.order(Order::GiveUp(volume.clone()));
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Dropped(wire::TellDropped {
            volume: "dsk_a".into(),
        })),
    )
    .await;
    assert_eq!(state(&link), (false, true), "given up once it says dropped");
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Warm(wire::TellWarm {
            volume: "dsk_a".into(),
            live: "dsk_a.1".into(),
            held: false,
        })),
    )
    .await;
    assert_eq!(
        state(&link),
        (false, false),
        "warm again, it may be let go again"
    );
}

/// A volume let go as it is and taken back (a straight move called off, or a
/// machine brought back) is no longer warm as this worker heard it, as the
/// storage server answers a release and a resume with neither: what it writes
/// the volume to stays known, so a capture after it does not wait.
#[tokio::test]
async fn what_the_storage_server_writes_a_volume_to_stays_known_across_a_release_and_a_resume() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 << 20, Vec::new()),
        )
        .unwrap(),
    );
    let link = Link::open(directory.path().join("nobody.sock"), cluster.clone());
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let volume = VolumeName::from("dsk_a");
    let known = |link: &Link| link.heard.read(|heard| heard.says_what_it_writes(&volume));
    assert!(
        !known(&link),
        "nothing is known before the storage server says"
    );
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Warm(wire::TellWarm {
            volume: "dsk_a".into(),
            live: "dsk_a.1".into(),
            held: false,
        })),
    )
    .await;
    assert!(known(&link), "told warm, with the layer it writes to");
    link.order(Order::Release(volume.clone()));
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Released(wire::TellReleased {
            volume: "dsk_a".into(),
            live: "dsk_a.1".into(),
            ..Default::default()
        })),
    )
    .await;
    link.order(Order::Resume(volume.clone()));
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Resumed(wire::TellResumed {
            volume: "dsk_a".into(),
        })),
    )
    .await;
    assert!(
        !link.heard.read(|heard| heard.warm.contains(&volume)),
        "no longer warm as heard: neither answer says so"
    );
    assert!(
        known(&link),
        "but what it writes the volume to is still known"
    );
}

/// What the link makes of a Dropped told for `dsk_behind`, which the storage
/// server said it does not serve, after `ordered`: whether the volume is
/// heard dropped, whether the cluster is told so, and the orders failed.
async fn told_dropped_after(ordered: Order) -> (bool, bool, Vec<(Order, String)>) {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    heard.ordered(&ordered);
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Behind(wire::TellBehind {
            volume: "dsk_behind".into(),
            live: "dsk_behind.1".into(),
            why: String::new(),
        })),
    )
    .await;
    hear(
        &cluster,
        &heard,
        told(wire::told::Told::Dropped(wire::TellDropped {
            volume: "dsk_behind".into(),
        })),
    )
    .await;
    let volume = VolumeName::from("dsk_behind");
    assert!(
        heard.unanswered(&|_| true).is_empty(),
        "the Drop is answered either way"
    );
    (
        heard.read(|heard| heard.dropped.contains(&volume) && !heard.behind.contains_key(&volume)),
        cluster
            .registered()
            .iter()
            .any(|change| matches!(change, Change::Dropped { .. })),
        heard.read(|heard| heard.failed.clone()),
    )
}

/// A Dropped told for a disk the storage server does not serve, after a Drop
/// not for a removal (as a server of a build before answers one), never lets
/// the disk go: the worker knows the machine is not removed. The Drop fails,
/// the disk stays held, and the cluster hears nothing of a drop.
#[tokio::test]
async fn a_dropped_told_for_a_disk_not_served_whose_machine_is_not_removed_keeps_it_held() {
    let stop = Order::Drop {
        volume: VolumeName::from("dsk_behind"),
        removed: false,
    };
    let (dropped, told_cluster, failed) = told_dropped_after(stop.clone()).await;
    assert!(!dropped, "the disk is still not served, and not dropped");
    assert!(!told_cluster, "the cluster is not told it is dropped");
    assert_eq!(failed, vec![(stop, DROPPED_NOT_SERVED.to_owned())]);
}

/// The same Dropped after a Drop for a removal of the disk's machine lets it
/// go, as any drop does.
#[tokio::test]
async fn a_dropped_told_for_a_disk_not_served_whose_machine_is_removed_lets_it_go() {
    let (dropped, told_cluster, failed) = told_dropped_after(Order::Drop {
        volume: VolumeName::from("dsk_behind"),
        removed: true,
    })
    .await;
    assert!(dropped);
    assert!(told_cluster);
    assert!(failed.is_empty(), "{failed:?}");
}

/// A volume given up and then ordered warm again, as a start tried again
/// orders it, is no longer given up, whether or not the storage server ever
/// says it is warm: the next letting go gives it up again and waits for its
/// dropped, instead of waiting for a dropped the warm cleared and nothing
/// says again.
#[tokio::test]
async fn a_volume_given_up_and_ordered_warm_again_is_to_be_given_up_again() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 << 20, Vec::new()),
        )
        .unwrap(),
    );
    let link = Link::open(directory.path().join("nobody.sock"), cluster.clone());
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let volume = VolumeName::from("dsk_a");
    let state = |link: &Link| {
        link.heard.read(|heard| {
            (
                heard.giving_up.contains(&volume) || heard.given_up.contains(&volume),
                heard.dropped.contains(&volume),
            )
        })
    };
    link.order(Order::GiveUp(volume.clone()));
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Dropped(wire::TellDropped {
            volume: "dsk_a".into(),
        })),
    )
    .await;
    assert_eq!(state(&link), (true, true), "given up and dropped");
    for warm in [Order::WarmHeld(volume.clone()), Order::Warm(volume.clone())] {
        link.order(warm);
        assert_eq!(
            state(&link),
            (false, false),
            "ordered warm again, never told so: neither given up nor dropped, to be given up again"
        );
        link.order(Order::GiveUp(volume.clone()));
        hear(
            cluster.as_ref(),
            &link.heard,
            told(wire::told::Told::Dropped(wire::TellDropped {
                volume: "dsk_a".into(),
            })),
        )
        .await;
        assert_eq!(state(&link), (true, true), "given up and dropped again");
    }
}

/// What the storage server writes a volume to is its word on this
/// conversation only: once it starts again, what it said before, warm or
/// frozen, is not known until it says it anew, so that a hold never steps
/// from a layer the storage server may not write any more.
#[tokio::test]
async fn what_a_storage_server_said_it_writes_a_volume_to_is_not_its_word_once_it_starts_again() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 << 20, Vec::new()),
        )
        .unwrap(),
    );
    let link = Link::open(directory.path().join("nobody.sock"), cluster.clone());
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let volume = VolumeName::from("dsk_a");
    let known = |link: &Link| link.heard.read(|heard| heard.says_what_it_writes(&volume));
    let warm = || {
        told(wire::told::Told::Warm(wire::TellWarm {
            volume: "dsk_a".into(),
            live: "dsk_a.1".into(),
            held: false,
        }))
    };
    hear(cluster.as_ref(), &link.heard, warm()).await;
    assert!(known(&link), "told warm on this conversation");
    super::not_said_yet_for_test(&link.heard);
    assert!(
        !known(&link),
        "a storage server started again: what it said before is not its word"
    );
    hear(cluster.as_ref(), &link.heard, warm()).await;
    assert!(known(&link), "told warm on the new conversation");
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Frozen(wire::TellFrozen {
            volume: "dsk_a".into(),
            live: "dsk_a.2".into(),
            top: "dsk_a.1".into(),
        })),
    )
    .await;
    super::not_said_yet_for_test(&link.heard);
    assert!(
        !known(&link),
        "nor what it froze it to before it started again"
    );
}

/// A layer the storage server says holds nothing while the rules are below
/// the tenth, as it says each once a run, at the start a roll gives every
/// worker before the raise, is kept: once the rules are raised it is
/// relayed, and the record takes it out of every chain, with no restart.
#[tokio::test]
async fn a_layer_said_to_hold_nothing_before_the_raise_is_relayed_after_it() {
    let directory = tempfile::tempdir().unwrap();
    let cluster = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 << 20, Vec::new()),
        )
        .unwrap(),
    );
    let (volume, empty) = (VolumeName::from("dsk_a"), LayerName::from("dsk_a-empty"));
    let image = LayerName::from("dsk_a-image");
    cluster
        .change(|state| {
            state.images.insert(image.clone());
            state.volumes.insert(
                volume.clone(),
                crate::state::Volume {
                    size: 64 << 20,
                    frozen: vec![image.clone(), empty.clone()],
                    live: Some(LayerName::from("dsk_a-live")),
                    open: None,
                    held: None,
                    lost: None,
                    left: None,
                },
            );
        })
        .unwrap();
    let link = Link::open(directory.path().join("nobody.sock"), cluster.clone());
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let chain = || cluster.state().volumes[&volume].frozen.clone();
    hear(
        cluster.as_ref(),
        &link.heard,
        told(wire::told::Told::Empty(wire::TellEmpty {
            layers: vec![image.0.clone(), empty.0.clone()],
        })),
    )
    .await;
    link.heard.relay_said_empty(cluster.as_ref());
    assert_eq!(
        chain(),
        vec![image.clone(), empty.clone()],
        "below the tenth rules nothing is taken out"
    );
    cluster.at_the_tenth_rules();
    let proposed = || {
        cluster
            .registered()
            .iter()
            .filter(|change| matches!(change, Change::HoldsNothing { .. }))
            .count()
    };
    link.heard.relay_said_empty(cluster.as_ref());
    assert_eq!(
        chain(),
        vec![image.clone()],
        "raised, the layer said before is taken out of the chain, an image's kept"
    );
    let once = proposed();
    assert_eq!(once, 2, "each layer said before the raise is relayed");
    for _ in 0..5 {
        link.heard.relay_said_empty(cluster.as_ref());
    }
    assert_eq!(
        proposed(),
        once,
        "the image's layer, still in a chain, is not proposed again at every pass"
    );
}

/// From the twelfth rules, a Dropped told for a disk the storage server
/// does not serve, after a Drop for its machine's removal that was on its
/// way before the worker heard so (or sent again on a new conversation):
/// the disk is let go only once the record marks it lost by this worker.
/// Before that the Drop fails, the disk stays heard not served, and the
/// cluster hears nothing of a drop; once marked, the same answer lets it go.
#[tokio::test]
async fn from_the_twelfth_rules_a_dropped_for_a_removal_lets_a_disk_not_served_go_only_once_marked_lost()
 {
    let directory = tempfile::tempdir().unwrap();
    let heard = Arc::new(Hearing::default());
    let cluster = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    cluster.at_rules(12);
    let volume = VolumeName::from("dsk_behind");
    let row = |lost: Option<NodeName>| crate::state::Volume {
        size: 64 << 20,
        frozen: Vec::new(),
        live: Some(LayerName::from("dsk_behind.1")),
        open: None,
        held: Some(NodeName::from("worker-0")),
        lost,
        left: None,
    };
    cluster
        .change(|state| {
            state.volumes.insert(volume.clone(), row(None));
        })
        .unwrap();
    let told =
        |told: wire::told::Told| wire::talk_answer::Said::Told(wire::Told { told: Some(told) });
    let removal = Order::Drop {
        volume: volume.clone(),
        removed: true,
    };
    heard.ordered(&removal);
    let behind = || {
        told(wire::told::Told::Behind(wire::TellBehind {
            volume: "dsk_behind".into(),
            live: "dsk_behind.1".into(),
            why: String::new(),
        }))
    };
    let dropped = || {
        told(wire::told::Told::Dropped(wire::TellDropped {
            volume: "dsk_behind".into(),
        }))
    };
    let told_cluster = |cluster: &Local| {
        cluster
            .registered()
            .iter()
            .any(|change| matches!(change, Change::Dropped { .. }))
    };
    hear(&cluster, &heard, behind()).await;
    hear(&cluster, &heard, dropped()).await;
    assert!(
        heard.unanswered(&|_| true).is_empty(),
        "the Drop is answered"
    );
    assert_eq!(
        heard.read(|heard| heard.failed.clone()),
        vec![(removal.clone(), DROPPED_AWAITS_MARK.to_owned())],
        "as failed, to be asked again"
    );
    assert!(
        heard.read(|heard| heard.behind.contains_key(&volume) && !heard.dropped.contains(&volume)),
        "still heard not served, not dropped"
    );
    assert!(
        !told_cluster(&cluster),
        "the cluster hears nothing of a drop"
    );
    cluster
        .change(|state| {
            state
                .volumes
                .insert(volume.clone(), row(Some(NodeName::from("worker-0"))));
        })
        .unwrap();
    heard.ordered(&removal);
    hear(&cluster, &heard, dropped()).await;
    assert!(
        heard.read(|heard| heard.dropped.contains(&volume) && !heard.behind.contains_key(&volume)),
        "let go once marked"
    );
    assert!(told_cluster(&cluster), "and the cluster told so");
}

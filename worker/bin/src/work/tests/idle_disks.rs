//! A machine's disk that is not written to between its captures, as the
//! rules before the tenth have it: each capture freezes every disk, so the
//! idle disk's chain grows by a layer that holds nothing each time.

use super::overtaken::eventually;
use super::*;

/// Makes `machine`, running on its root disk with a second disk `data` that
/// nothing writes to.
async fn create_with_idle_disk(bench: &Bench, machine: &str, address: &str) {
    for name in ["root", "data"] {
        want(
            &bench.local,
            Want::Volume {
                volume: format!("{machine}.{name}").as_str().into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
    }
    want(
        &bench.local,
        Want::Create {
            machine: machine.into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: eth0(address),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: ["root", "data"]
                .into_iter()
                .map(|name| Disk {
                    name: name.into(),
                    volume: format!("{machine}.{name}").as_str().into(),
                })
                .collect(),
            begin: None,
        },
    )
    .await;
    want(&bench.local, phase_of(machine, Phase::Running)).await;
}

/// Captures `machine` into `point` and waits until the point is ready.
async fn captured(bench: &Bench, machine: &str, point: &str) {
    want(
        &bench.local,
        Want::Capture {
            machine: machine.into(),
            point: point.into(),
        },
    )
    .await;
    want(
        &bench.local,
        until(Awaited::Ready {
            point: point.into(),
        }),
    )
    .await;
}

/// Has the storage server say `machine`'s disks were written, as a guest
/// writing them would make it.
fn written(bench: &Bench, machine: &str) {
    let mut here = bench.here.lock().unwrap();
    for name in ["root", "data"] {
        here.written.insert(format!("{machine}.{name}"));
    }
}

fn frozen(bench: &Bench, volume: &str) -> usize {
    bench.local.state().volumes[&VolumeName::from(volume)]
        .frozen
        .len()
}

/// Before the tenth rules, a machine captured a hundred times has a hundred
/// frozen layers more on each of its disks, the idle one too.
#[tokio::test]
async fn before_the_tenth_rules_a_machine_captured_a_hundred_times_freezes_its_idle_disk_each_time()
{
    let bench = Bench::new().await;
    create_with_idle_disk(&bench, "m-idle", "10.64.0.3").await;
    let (root, data) = (frozen(&bench, "m-idle.root"), frozen(&bench, "m-idle.data"));
    for round in 0..100 {
        captured(&bench, "m-idle", &format!("p-idle-{round}")).await;
    }
    assert_eq!(frozen(&bench, "m-idle.root"), root + 100);
    assert_eq!(
        frozen(&bench, "m-idle.data"),
        data + 100,
        "the idle disk is frozen at every capture, as before the tenth rules"
    );
    bench.end().await;
}

fn chain(bench: &Bench, volume: &str) -> Vec<LayerName> {
    bench.local.state().volumes[&VolumeName::from(volume)]
        .frozen
        .clone()
}

/// From the tenth rules a disk not written since it was last frozen is not
/// frozen again: a machine captured a hundred times whose root disk is
/// written before each capture and whose second disk never is freezes the
/// root at every capture, and the second disk never, whether or not it has
/// a frozen layer; the newest point's disks name the disks' chains as they
/// are.
#[tokio::test]
async fn from_the_tenth_rules_a_machine_captured_a_hundred_times_freezes_an_unwritten_disk_at_most_once()
 {
    let bench = Bench::new().await;
    bench.local.at_the_tenth_rules();
    create_with_idle_disk(&bench, "m-ten", "10.64.0.4").await;
    let (root, data) = (frozen(&bench, "m-ten.root"), frozen(&bench, "m-ten.data"));
    for round in 0..100 {
        bench
            .here
            .lock()
            .unwrap()
            .written
            .insert(String::from("m-ten.root"));
        captured(&bench, "m-ten", &format!("p-ten-{round}")).await;
    }
    assert_eq!(
        frozen(&bench, "m-ten.root"),
        root + 100,
        "the disk written before each capture is frozen at each"
    );
    assert_eq!(
        frozen(&bench, "m-ten.data"),
        data,
        "the idle disk is never frozen, frozen layers or none"
    );
    let newest = bench.local.state().points[&PointId::from("p-ten-99")].clone();
    let taken = newest.taken.expect("the newest point is taken");
    assert_eq!(taken.disks.len(), 2, "the newest point has both disks");
    for disk in &taken.disks {
        let source = format!("m-ten.{}", disk.name);
        assert_eq!(
            chain(&bench, disk.volume.0.as_str()),
            chain(&bench, &source),
            "the newest point's disk {} names its disk's chain as it is",
            disk.name
        );
    }
    bench.end().await;
}

/// Hibernates `machine` and wakes it again, waiting for each.
async fn hibernated_and_woken(bench: &Bench, machine: &str) {
    for wanted in [Phase::Hibernated, Phase::Running] {
        want(
            &bench.local,
            Want::Want {
                machine: machine.into(),
                phase: wanted,
            },
        )
        .await;
        want(&bench.local, phase_of(machine, wanted)).await;
    }
}

/// From the tenth rules a hibernation and its wake freeze no disk that was
/// not written since it was last frozen; before them each hibernation
/// freezes every disk.
#[tokio::test]
async fn a_hibernation_freezes_an_unwritten_disk_before_the_tenth_rules_and_not_from_them() {
    for tenth in [false, true] {
        let bench = Bench::new().await;
        if tenth {
            bench.local.at_the_tenth_rules();
        }
        let machine = if tenth { "m-sleep-10" } else { "m-sleep-9" };
        create_with_idle_disk(&bench, machine, "10.64.0.5").await;
        written(&bench, machine);
        captured(&bench, machine, &format!("{machine}-first")).await;
        let before: Vec<usize> = ["root", "data"]
            .map(|name| frozen(&bench, &format!("{machine}.{name}")))
            .to_vec();
        hibernated_and_woken(&bench, machine).await;
        let after: Vec<usize> = ["root", "data"]
            .map(|name| frozen(&bench, &format!("{machine}.{name}")))
            .to_vec();
        match tenth {
            true => assert_eq!(
                after, before,
                "nothing is frozen again from the tenth rules"
            ),
            false => assert_eq!(
                after,
                before.iter().map(|n| n + 1).collect::<Vec<_>>(),
                "every disk is frozen at a hibernation before the tenth rules"
            ),
        }
        bench.end().await;
    }
}

/// From the tenth rules, a frozen layer the record takes out of the chain
/// of a disk open here (one that holds nothing) is taken out of that chain
/// by this worker's storage server too; before them nothing is ordered.
#[tokio::test]
async fn a_layer_the_record_takes_out_of_a_chain_here_is_unchained_from_the_tenth_rules() {
    for tenth in [false, true] {
        let bench = Bench::new().await;
        if tenth {
            bench.local.at_the_tenth_rules();
        }
        let machine = if tenth { "m-out-10" } else { "m-out-9" };
        create_with_idle_disk(&bench, machine, "10.64.0.6").await;
        written(&bench, machine);
        captured(&bench, machine, &format!("{machine}-first")).await;
        let volume = VolumeName::from(format!("{machine}.data").as_str());
        let empty = chain(&bench, &volume.0)
            .first()
            .cloned()
            .expect("the disk has a frozen layer");
        tokio::time::sleep(Duration::from_millis(300)).await;
        bench
            .local
            .change(|state| {
                if let Some(found) = state.volumes.get_mut(&volume) {
                    found.frozen.retain(|layer| *layer != empty);
                }
            })
            .unwrap();
        let ordered =
            || -> Vec<(String, Vec<String>)> { bench.here.lock().unwrap().unchained.clone() };
        let since = std::time::Instant::now();
        while ordered().is_empty() && since.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        match tenth {
            true => assert_eq!(
                ordered(),
                [(volume.0.clone(), vec![empty.0.clone()])],
                "the layer the record took out is taken out here"
            ),
            false => assert!(
                ordered().is_empty(),
                "nothing is unchained before the tenth rules"
            ),
        }
        bench.end().await;
    }
}

/// From the tenth rules a worker that starts again does not keep open a
/// layer the record took out of a chain before it started: the storage
/// server still keeps it, no chain of the record names it, and the worker
/// has it taken out of the chain of each volume it first sees here.
/// Before them nothing is ordered.
#[tokio::test]
async fn a_layer_the_record_took_out_before_this_worker_started_is_unchained_at_its_first_sight() {
    for tenth in [false, true] {
        let bench = Bench::new().await;
        if tenth {
            bench.local.at_the_tenth_rules();
        }
        let orphan = "dsk-taken-out-before";
        bench.here.lock().unwrap().local.push(wire::AnyLayer {
            kind: Some(wire::any_layer::Kind::Disk(orphan.to_owned())),
        });
        let machine = if tenth { "m-start-10" } else { "m-start-9" };
        create_with_idle_disk(&bench, machine, "10.64.0.7").await;
        let ordered =
            || -> Vec<(String, Vec<String>)> { bench.here.lock().unwrap().unchained.clone() };
        let since = std::time::Instant::now();
        while ordered().len() < 2 && since.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut said = ordered();
        said.sort();
        match tenth {
            true => assert_eq!(
                said,
                ["data", "root"]
                    .map(|name| (format!("{machine}.{name}"), vec![orphan.to_owned()]))
                    .to_vec(),
                "each volume first seen here has the orphan taken out of its chain"
            ),
            false => assert!(
                said.is_empty(),
                "nothing is unchained before the tenth rules"
            ),
        }
        bench.end().await;
    }
}

/// From the tenth rules a pinned layer the storage server cannot open, and
/// so refuses to take out of a chain, keeps no other layer in it: each layer
/// a volume first seen here may have open is ordered out on its own, and
/// those that open are taken out.
#[tokio::test]
async fn at_first_sight_a_pinned_layer_that_does_not_open_keeps_no_other_layer_in_a_chain() {
    let bench = Bench::new().await;
    bench.local.at_the_tenth_rules();
    let (orphan, pinned) = ("dsk-taken-out-before", "dsk-pinned-unopenable");
    {
        let mut here = bench.here.lock().unwrap();
        for layer in [orphan, pinned] {
            here.local.push(wire::AnyLayer {
                kind: Some(wire::any_layer::Kind::Disk(layer.to_owned())),
            });
        }
        here.unopenable.insert(pinned.to_owned());
    }
    let machine = "m-pinned";
    create_with_idle_disk(&bench, machine, "10.64.0.13").await;
    let done = || -> Vec<(String, Vec<String>)> { bench.here.lock().unwrap().unchained.clone() };
    let since = std::time::Instant::now();
    while done().len() < 2 && since.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut said = done();
    said.sort();
    assert_eq!(
        said,
        ["data", "root"]
            .map(|name| (format!("{machine}.{name}"), vec![orphan.to_owned()]))
            .to_vec(),
        "each volume first seen here has the layer that opens taken out, the pinned one refused alone"
    );
    bench.end().await;
}

/// A worker at the tenth rules whose storage server is of a build before
/// them, which reads no freeze's if_written, freezes the idle disk at each
/// capture as before them: the server answers frozen, the point names the
/// layer frozen as its disk's top, and nothing is refused. Once the server is
/// of this build, the idle disk is frozen no more.
#[tokio::test]
async fn at_the_tenth_rules_a_storage_server_of_an_older_build_freezes_as_before_and_nothing_is_refused()
 {
    let bench = Bench::new().await;
    bench.local.at_the_tenth_rules();
    create_with_idle_disk(&bench, "m-old", "10.64.0.6").await;
    {
        let mut here = bench.here.lock().unwrap();
        here.freezes_whatever = true;
        here.says_no_top = true;
    }
    let data = frozen(&bench, "m-old.data");
    for round in 0..3 {
        captured(&bench, "m-old", &format!("p-old-{round}")).await;
    }
    assert_eq!(
        frozen(&bench, "m-old.data"),
        data + 3,
        "an older server freezes the idle disk at each capture"
    );
    let taken = bench.local.state().points[&PointId::from("p-old-2")]
        .taken
        .clone()
        .expect("the newest point is taken");
    assert_eq!(taken.disks.len(), 2, "the newest point has both disks");
    for disk in &taken.disks {
        let source = chain(&bench, &format!("m-old.{}", disk.name));
        let named = chain(&bench, disk.volume.0.as_str());
        assert_eq!(
            named, source,
            "the newest point's disk {} names its disk's chain, the layer just frozen at its top",
            disk.name
        );
        assert_eq!(
            taken.tops.get(&disk.name),
            source.last(),
            "with no top said, the top is the layer this worker's freeze froze"
        );
        if disk.name.0 == "data" {
            assert_eq!(
                named.len(),
                data + 3,
                "the point's data disk ends at the layer the older server froze last"
            );
        }
    }
    {
        let mut here = bench.here.lock().unwrap();
        here.freezes_whatever = false;
        here.says_no_top = false;
    }
    for round in 3..6 {
        captured(&bench, "m-old", &format!("p-old-{round}")).await;
    }
    assert_eq!(
        frozen(&bench, "m-old.data"),
        data + 3,
        "a server of this build leaves the idle disk as it is"
    );
    bench.end().await;
}

/// From the tenth rules a capture held while this worker's view is behind
/// its storage server by `behind` freezes (the record applied them, the view
/// not yet) is not asked whether the disk was written: answered from the
/// view, a disk left as it is would be named under a top that lacks those
/// freezes' layers. It is frozen as before, the point's disk names as its
/// top the layer its storage server said it froze, the one it wrote, and has
/// every layer under it.
async fn held_with_the_view_behind(behind: usize, address: &str) {
    let bench = Bench::new().await;
    bench.local.at_the_tenth_rules();
    let machine = format!("m-lag-{behind}");
    create_with_idle_disk(&bench, &machine, address).await;
    let root = VolumeName::from(format!("{machine}.root").as_str());
    for point in 0..=behind {
        bench.here.lock().unwrap().written.insert(root.0.clone());
        captured(&bench, &machine, &format!("p-{machine}-{point}")).await;
    }
    let record = bench.local.record().volumes[&root].clone();
    let (after, written) = (
        record.frozen.clone(),
        record.live.clone().expect("the disk's live layer"),
    );
    // The view as it was before the last `behind` freezes, all in the
    // record and none in this worker's view.
    let (frozen, live) = (
        after[..after.len() - behind].to_vec(),
        Some(after[after.len() - behind].clone()),
    );
    assert!(
        !frozen.is_empty(),
        "the view behind still has a frozen layer"
    );
    bench.local.view_behind(root.clone(), frozen, live);
    let point = format!("p-{machine}-held");
    captured(&bench, &machine, &point).await;
    bench.local.caught_up();
    let taken = bench.local.state().points[&PointId::from(point.as_str())]
        .taken
        .clone()
        .expect("the point is taken");
    assert_eq!(
        taken.tops.get(&BlockName::from("root")),
        Some(&written),
        "the root's top is the layer its storage server wrote and froze"
    );
    let disk = taken
        .disks
        .iter()
        .find(|disk| disk.name.0 == "root")
        .expect("the point has the root disk");
    let mut whole = after.clone();
    whole.push(written);
    assert_eq!(
        chain(&bench, &disk.volume.0),
        whole,
        "the point's disk has every layer, those the view lacked too"
    );
    bench.end().await;
}

#[tokio::test]
async fn from_the_tenth_rules_a_capture_held_with_the_view_behind_keeps_the_freeze_before_it() {
    held_with_the_view_behind(1, "10.64.0.8").await;
}

#[tokio::test]
async fn from_the_tenth_rules_a_capture_held_with_the_view_two_freezes_behind_keeps_them_all() {
    held_with_the_view_behind(2, "10.64.0.9").await;
}

#[tokio::test]
async fn from_the_tenth_rules_a_capture_held_with_the_view_three_freezes_behind_keeps_them_all() {
    held_with_the_view_behind(3, "10.64.0.10").await;
}

/// From the tenth rules a capture held while this worker's storage server is
/// `behind` freezes behind the record (the record froze the disk while this
/// worker did not, as copies agreed while its program was down do) steps
/// through each, and the point's disk names as its top the layer the last
/// step froze, never the layer the storage server wrote as the hold began:
/// that top would leave the point without the layers of the steps.
async fn held_with_the_storage_server_behind(behind: usize, address: &str) {
    let bench = Bench::new().await;
    bench.local.at_the_tenth_rules();
    let machine = format!("m-late-{behind}");
    create_with_idle_disk(&bench, &machine, address).await;
    let root = VolumeName::from(format!("{machine}.root").as_str());
    bench.here.lock().unwrap().written.insert(root.0.clone());
    captured(&bench, &machine, &format!("p-{machine}-0")).await;
    let ahead: Vec<LayerName> = (1..=behind)
        .map(|step| LayerName::from(format!("{machine}.root-ahead-{step}").as_str()))
        .collect();
    bench
        .local
        .change(|state| {
            for layer in &ahead {
                let volume = state.volumes.get_mut(&root).expect("the root volume");
                let was = volume.live.replace(layer.clone());
                volume.frozen.extend(was.clone());
                if let Some(was) = was.and_then(|was| state.layers.get_mut(&was)) {
                    was.is = crate::state::LayerIs::Frozen { whole: false };
                }
                state.layers.insert(
                    layer.clone(),
                    crate::state::Layer {
                        is: crate::state::LayerIs::Live { pushed: 0 },
                        segments: Vec::new(),
                    },
                );
            }
        })
        .unwrap();
    let after = bench.local.record().volumes[&root].frozen.clone();
    let point = format!("p-{machine}-held");
    captured(&bench, &machine, &point).await;
    let taken = bench.local.state().points[&PointId::from(point.as_str())]
        .taken
        .clone()
        .expect("the point is taken");
    assert_eq!(
        taken.tops.get(&BlockName::from("root")),
        ahead.last(),
        "the root's top is the layer the last step froze"
    );
    let disk = taken
        .disks
        .iter()
        .find(|disk| disk.name.0 == "root")
        .expect("the point has the root disk");
    let mut whole = after.clone();
    whole.extend(ahead.last().cloned());
    assert_eq!(
        chain(&bench, &disk.volume.0),
        whole,
        "the point's disk has every layer, each step's too"
    );
    bench.end().await;
}

#[tokio::test]
async fn from_the_tenth_rules_a_capture_held_two_freezes_behind_names_the_last_step_s_layer_its_top()
 {
    held_with_the_storage_server_behind(2, "10.64.0.11").await;
}

#[tokio::test]
async fn from_the_tenth_rules_a_capture_held_three_freezes_behind_names_the_last_step_s_layer_its_top()
 {
    held_with_the_storage_server_behind(3, "10.64.0.12").await;
}

/// From the tenth rules a disk is asked whether it was written only while
/// this worker's view has the layer its storage server writes: not when the
/// storage server has not said which, nor when the view lacks the volume.
#[test]
fn a_disk_whose_storage_server_has_not_said_what_it_writes_is_never_asked_if_written() {
    let volume = crate::state::Volume {
        size: 64 * MIB,
        frozen: vec![LayerName::from("v-0")],
        live: Some(LayerName::from("v-1")),
        open: None,
        held: None,
        lost: None,
        left: None,
    };
    let has = |found: Option<&crate::state::Volume>, here: Option<&str>| {
        crate::work::view_has_what_it_writes(found, here.map(LayerName::from).as_ref())
    };
    assert!(has(Some(&volume), Some("v-1")), "its live layer");
    assert!(has(Some(&volume), Some("v-0")), "one of its frozen layers");
    assert!(!has(Some(&volume), Some("v-2")), "a freeze the view lacks");
    assert!(!has(Some(&volume), None), "not said which it writes");
    assert!(!has(None, None), "a volume the view lacks, nothing said");
    assert!(!has(None, Some("v-1")), "a volume the view lacks");
}

/// From the tenth rules the top a hold names where its storage server says
/// none (a build before) is the layer its last step froze, read from the
/// steps as the hold takes them: one cut at another waiting point's top to
/// a single step names the layer the storage server wrote, never a step the
/// hold left to that point's own hold.
#[test]
fn the_top_a_hold_names_where_its_storage_server_says_none_is_its_last_taken_step_s() {
    let layers = |names: &[&str]| -> Vec<LayerName> {
        names.iter().map(|name| LayerName::from(*name)).collect()
    };
    let here = LayerName::from("x1");
    let froze = |steps: &[&str]| crate::work::last_step_froze(&layers(steps), Some(&here));
    assert_eq!(
        froze(&["x2", "x3", "own"]),
        Some(LayerName::from("x3")),
        "every step taken: the one before the last"
    );
    assert_eq!(
        froze(&["x2"]),
        Some(here.clone()),
        "cut to one step: the layer the storage server wrote"
    );
    assert_eq!(
        froze(&["x2", "x3"]),
        Some(LayerName::from("x2")),
        "cut to two steps: the first"
    );
    assert_eq!(
        crate::work::last_step_froze(&[], None),
        None,
        "nothing said and no step: none"
    );
}

/// From the tenth rules a hold waits for its own freezes, whatever an earlier
/// hold was answered: a disk an earlier capture left as it is (answered
/// unwritten) and that this hold freezes without asking (its view behind the
/// storage server) is not taken as kept again by that old answer. The hold
/// waits until this freeze is answered, and the point's top for the disk is
/// the layer this hold froze. The storage server's silence is given long
/// enough that the hold never gives up while its freeze is held back: one
/// hold, one freeze, whatever the host's load.
#[tokio::test]
async fn from_the_tenth_rules_a_hold_waits_for_its_own_freeze_whatever_an_earlier_hold_was_answered()
 {
    let bench = Bench::with_silences(crate::work::Silences {
        any: Duration::from_secs(60),
        saving: Duration::from_secs(60),
    })
    .await;
    bench.local.at_the_tenth_rules();
    let machine = "m-own";
    create_with_idle_disk(&bench, machine, "10.64.0.13").await;
    let (root, data) = (
        VolumeName::from(format!("{machine}.root").as_str()),
        VolumeName::from(format!("{machine}.data").as_str()),
    );
    bench.here.lock().unwrap().written.insert(root.0.clone());
    captured(&bench, machine, "p-own-0").await;
    assert!(
        bench
            .shared
            .parts
            .link
            .heard
            .read(|heard| heard.unwritten.contains_key(&data)),
        "the idle disk was answered unwritten"
    );
    // The view behind the storage server for the data disk: the next hold
    // freezes it without asking whether it was written.
    bench.local.view_behind(
        data.clone(),
        Vec::new(),
        Some(LayerName::from("m-own.data-elsewhere")),
    );
    {
        let mut here = bench.here.lock().unwrap();
        here.written.insert(root.0.clone());
        here.freezing_slowly_unasked = true;
    }
    want(
        &bench.local,
        Want::Capture {
            machine: machine.into(),
            point: "p-own-1".into(),
        },
    )
    .await;
    let own_freeze = || {
        !bench
            .shared
            .parts
            .link
            .heard
            .unanswered(&|order| {
                matches!(order, crate::link::Order::Freeze { volume, if_written: false, .. } if *volume == data)
            })
            .is_empty()
    };
    eventually(
        "the hold orders its own freeze of the idle disk",
        own_freeze,
    )
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        own_freeze()
            && bench.local.record().points[&PointId::from("p-own-1")]
                .taken
                .is_none(),
        "the hold waits for its own freeze, not an earlier hold's answer"
    );
    bench.here.lock().unwrap().freezing_slowly_unasked = false;
    want(
        &bench.local,
        Want::Wait {
            on: Awaited::Ready {
                point: "p-own-1".into(),
            },
            seconds: 60,
        },
    )
    .await;
    bench.local.caught_up();
    let taken = bench.local.state().points[&PointId::from("p-own-1")]
        .taken
        .clone()
        .expect("the point is taken");
    let top =
        taken.tops.get(&BlockName::from("data")).cloned().expect(
            "the data disk has a top: the layer this hold froze, not an earlier answer's none",
        );
    assert!(
        bench.local.record().volumes[&data].frozen.contains(&top),
        "the data disk's top {top} is a layer this hold froze"
    );
    bench.end().await;
}

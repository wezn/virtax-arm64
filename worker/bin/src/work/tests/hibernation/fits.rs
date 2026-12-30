//! A host whose module puts no memory away, with too little memory
//! available for what a machine made here may take: its own memory and the
//! layers it starts over that this worker does not have yet. Its start is
//! called off, saying so; a wake waits, saying so, and goes through once the
//! host has the room.

use super::*;

const TOO_LITTLE: &str = "the host has too little memory for it";

fn too_little(staged: &Staged, room: Option<u64>) {
    *staged.memories.available.lock().unwrap() = room;
}

async fn until_worker_says(machine: &str, words: &str) -> String {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(why) = worker_says(machine).filter(|why| why.contains(words)) {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker says why the machine is not made here")
}

/// A point of a machine hibernated, the machine itself gone, and a disk
/// copied from the point's for a machine to start from it.
pub(super) async fn a_point_of_a_machine_gone(
    staged: &Staged,
    source: &str,
    point: &str,
    disk: &str,
) {
    staged.machine(source, SMALL).await;
    staged.hibernate(source).await;
    staged.until_phase(source, model::Phase::Hibernated).await;
    staged
        .propose(cluster::change::Change::CaptureMachine(
            cluster::CaptureMachine {
                machine: source.into(),
                point: point.into(),
                made: None,
                described: None,
                disks: vec![cluster::CapturedDisk {
                    name: "boot".into(),
                    disk: format!("{disk}-copy"),
                    live: format!("{disk}-copy-live"),
                }],
            },
        ))
        .await;
    staged.wake_and_compare(source).await;
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: source.into(),
            force: true,
            grace: 0,
        }))
        .await;
    staged.until_phase(source, model::Phase::Stopped).await;
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: source.into(),
            },
        ))
        .await;
    staged
        .propose(cluster::change::Change::CopyDisk(cluster::CopyDisk {
            id: disk.into(),
            made: None,
            disk: format!("{disk}-copy"),
            described: None,
            live: format!("{disk}-live"),
            source_live: String::new(),
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_from_a_point_the_host_has_too_little_memory_for_is_called_off_saying_so_and_a_later_one_runs()
 {
    let staged = Staged::up(54).await;
    a_point_of_a_machine_gone(&staged, "mch-fit-src", "pnt-fit", "dsk-fit-new").await;
    too_little(&staged, Some(SMALL / 2));
    staged
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: "mch-fit-new".into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Point(model::FromPoint {
                        point: "pnt-fit".into(),
                        disk: "dsk-fit-new".into(),
                    })),
                }),
                described: None,
                devices: Vec::new(),
                on: String::new(),
            },
        ))
        .await;
    let off = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(off) = staged.said_called_off("mch-fit-new") {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is called off");
    assert_eq!(off.doing(), cluster::Doing::Start);
    assert!(
        off.why.starts_with(&format!("{TOO_LITTLE}: it may take ")),
        "the machine says why: {}",
        off.why
    );
    assert!(
        off.why.contains(", 0.06 GiB of its own and ")
            && off.why.ends_with(", and the host has 0.03 GiB available"),
        "and names the figures: {}",
        off.why
    );
    let placed = staged.placed("mch-fit-new").expect("the machine is there");
    assert_eq!(placed.phase(), model::Phase::Stopped);
    assert_eq!(
        placed.wanted(),
        model::Phase::Stopped,
        "nothing starts it again"
    );
    too_little(&staged, None);
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-fit-new".into(),
                on: String::new(),
            },
        ))
        .await;
    staged
        .until_phase("mch-fit-new", model::Phase::Running)
        .await;
    assert_eq!(
        staged.memories.wrong(),
        Vec::<String>::new(),
        "the machine started later has the point's memory"
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_the_host_has_too_little_memory_for_waits_hibernated_saying_so_and_wakes_once_it_has()
 {
    let staged = Staged::up(55).await;
    staged.machine("mch-fit-wake", SMALL).await;
    staged.hibernate("mch-fit-wake").await;
    staged
        .until_phase("mch-fit-wake", model::Phase::Hibernated)
        .await;
    too_little(&staged, Some(SMALL / 2));
    staged.wake("mch-fit-wake").await;
    let why = until_worker_says("mch-fit-wake", TOO_LITTLE).await;
    assert!(
        why.contains(", 0.06 GiB of its own and ")
            && why.ends_with(", and the host has 0.03 GiB available"),
        "the machine names the figures: {why}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let placed = staged.placed("mch-fit-wake").expect("the machine is there");
    assert_eq!(
        placed.phase(),
        model::Phase::Hibernated,
        "it stays hibernated"
    );
    assert_eq!(
        placed.wanted(),
        model::Phase::Running,
        "and is still wanted woken"
    );
    too_little(&staged, None);
    staged
        .until_phase("mch-fit-wake", model::Phase::Running)
        .await;
    assert_eq!(staged.memories.wrong(), Vec::<String>::new());
    staged.down().await;
}

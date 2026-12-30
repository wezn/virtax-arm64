//! A host module that has no room for a layer of memory however long it is
//! waited for (its keep reached and its file to put memory away in full):
//! the storage server says so by the answer's kind, and the worker orders it
//! no more while the host is as it was. A wake waits, hibernated and saying
//! so; a start is called off; both say the layer's size, the keep and the
//! room left. A refusal of another kind is ordered again, as before.

use super::fits::a_point_of_a_machine_gone;
use super::*;

const GIB: u64 = 1 << 30;
const NO_ROOM: &str = "the host has no room for its memory: ";

/// What the module holds: `keep` machines may hold, `in_memory` they hold,
/// and `room` left in the file to put memory away in.
fn held(keep: u64, in_memory: u64, room: u64) -> Option<crate::memory::PutAwayHeld> {
    Some(crate::memory::PutAwayHeld {
        keep,
        in_memory,
        put_away: 8 * GIB,
        room,
    })
}

fn refusing(
    staged: &Staged,
    errno: Option<i32>,
    put_away_held: Option<crate::memory::PutAwayHeld>,
) {
    *staged.memories.refusing_brings.lock().unwrap() = errno;
    *staged.memories.put_away_held.lock().unwrap() = put_away_held;
}

fn brings(staged: &Staged) -> usize {
    staged.memories.brings_begun.load(Ordering::SeqCst)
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

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_the_module_has_no_room_for_waits_hibernated_saying_so_and_orders_nothing_more_until_the_host_changes()
 {
    let staged = Staged::up(57).await;
    staged.machine("mch-no-room", SMALL).await;
    staged.hibernate("mch-no-room").await;
    staged
        .until_phase("mch-no-room", model::Phase::Hibernated)
        .await;
    refusing(&staged, Some(libc::ENOSPC), held(GIB, GIB, 0));
    let before = brings(&staged);
    staged.wake("mch-no-room").await;
    let why = until_worker_says("mch-no-room", NO_ROOM).await;
    assert!(
        why.ends_with(", while machines here may hold 1.00 GiB and the file to put memory away in has 0.00 GiB left"),
        "the machine names the keep and the room left: {why}"
    );
    let ordered = brings(&staged) - before;
    assert_eq!(ordered, 1, "the layer is ordered once");
    assert_eq!(
        staged.memories.let_go_bringing().len(),
        1,
        "what the refused bring laid in the module is let go"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        brings(&staged) - before,
        ordered,
        "and not again while the host is as it was"
    );
    let placed = staged.placed("mch-no-room").expect("the machine is there");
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
    // Room is made on the host: the layer is ordered again, and comes.
    refusing(&staged, None, held(GIB, GIB, 2 * GIB));
    staged
        .until_phase("mch-no-room", model::Phase::Running)
        .await;
    assert_eq!(staged.memories.wrong(), Vec::<String>::new());
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_from_a_point_the_module_has_no_room_for_is_called_off_saying_so() {
    let staged = Staged::up(58).await;
    a_point_of_a_machine_gone(&staged, "mch-no-room-src", "pnt-no-room", "dsk-no-room-new").await;
    refusing(&staged, Some(libc::ENOSPC), held(GIB, GIB, 0));
    let before = brings(&staged);
    staged
        .propose(cluster::change::Change::CreateMachine(
            cluster::CreateMachine {
                id: "mch-no-room-new".into(),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Point(model::FromPoint {
                        point: "pnt-no-room".into(),
                        disk: "dsk-no-room-new".into(),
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
            if let Some(off) = staged.said_called_off("mch-no-room-new") {
                return off;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is called off");
    assert_eq!(off.doing(), cluster::Doing::Start);
    assert!(
        off.why.starts_with(NO_ROOM)
            && off.why.ends_with(", while machines here may hold 1.00 GiB and the file to put memory away in has 0.00 GiB left"),
        "the machine says why, with the figures: {}",
        off.why
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(brings(&staged) - before, 1, "its memory was ordered once");
    let placed = staged
        .placed("mch-no-room-new")
        .expect("the machine is there");
    assert_eq!(placed.phase(), model::Phase::Stopped);
    assert_eq!(
        placed.wanted(),
        model::Phase::Stopped,
        "nothing starts it again"
    );
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hand_in_refused_another_way_is_ordered_again_as_before() {
    let staged = Staged::up(59).await;
    staged.machine("mch-big", SMALL).await;
    staged.hibernate("mch-big").await;
    staged
        .until_phase("mch-big", model::Phase::Hibernated)
        .await;
    // A module of a build before answers EFBIG for want of room and for a
    // write past the layer's end alike: a failure that passes.
    refusing(&staged, Some(libc::EFBIG), held(GIB, GIB, 0));
    let before = brings(&staged);
    staged.wake("mch-big").await;
    tokio::time::timeout(PATIENCE, async {
        while brings(&staged) - before < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the layer is ordered again and again");
    assert!(
        worker_says("mch-big").is_none_or(|why| !why.contains(NO_ROOM)),
        "and nothing says the host has no room"
    );
    refusing(&staged, None, held(GIB, GIB, 0));
    staged.until_phase("mch-big", model::Phase::Running).await;
    staged.down().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_the_module_had_no_room_for_goes_through_once_a_machine_there_lets_memory_go() {
    let staged = Staged::up(60).await;
    staged.machine("mch-no-room-freed", SMALL).await;
    staged.hibernate("mch-no-room-freed").await;
    staged
        .until_phase("mch-no-room-freed", model::Phase::Hibernated)
        .await;
    refusing(&staged, Some(libc::ENOSPC), held(GIB, GIB, 0));
    let before = brings(&staged);
    staged.wake("mch-no-room-freed").await;
    until_worker_says("mch-no-room-freed", NO_ROOM).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        brings(&staged) - before,
        1,
        "ordered once while the module holds as it did"
    );
    // A machine there stops: what machines hold falls, the file's room is
    // as it was, and the module now takes the layer.
    refusing(&staged, None, held(GIB, GIB / 2, 0));
    staged
        .until_phase("mch-no-room-freed", model::Phase::Running)
        .await;
    assert!(
        brings(&staged) - before >= 2,
        "ordered again once what the module holds changed"
    );
    staged.down().await;
}

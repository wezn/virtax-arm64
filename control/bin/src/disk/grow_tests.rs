use virtax_cluster::proto;
use virtax_cluster::state::{Disks, State};
use virtax_control_api::disk::GrowRequest;
use virtax_machine::proto as model;

use super::grown;
use crate::api::lagging::Lagging;

const GIB: u64 = 1 << 30;

fn a_disk(ready: bool) -> State {
    let mut state = State::from(proto::State {
        rules: 14,
        ..Default::default()
    });
    let Ok(_) = state.put::<Disks>(model::Disk {
        id: String::from("dsk_g"),
        size: GIB,
        ready,
        ..Default::default()
    });
    state
}

fn grow() -> GrowRequest {
    GrowRequest {
        disk: String::from("dsk_g"),
        size: 20 * GIB,
    }
}

/// A disk still being made from its image would have the image's size again
/// once it is made: it is not grown until it is ready.
#[tokio::test]
async fn a_disk_still_being_made_is_not_grown() {
    let cluster = Lagging::level(a_disk(false));
    let refused = grown(&cluster, grow()).await.expect_err("a disk not ready");
    assert_eq!(
        crate::failure::detail_name(&refused).as_deref(),
        Some("virtax.machine.NotReady"),
        "{refused:?}"
    );
    let kept = cluster.leader.lock().expect("leader");
    assert_eq!(
        kept.table::<Disks>()
            .get(&String::from("dsk_g"))
            .map(|disk| disk.size),
        Some(GIB)
    );
}

#[tokio::test]
async fn a_disk_ready_is_grown() {
    let cluster = Lagging::level(a_disk(true));
    let disk = grown(&cluster, grow()).await.expect("grown");
    assert_eq!(disk.size, 20 * GIB);
}

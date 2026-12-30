//! A disk its worker said is lost is refused before anything is proposed:
//! its copy, and the start and capture of a machine that has it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use virtax_cluster::proto;
use virtax_cluster::state::{Disks, Machines, State};
use virtax_control_api::disk::CopyRequest;
use virtax_control_api::machine::CaptureRequest;
use virtax_machine::proto::{self as model, DiskLost, Phase};

use super::{captured, started};
use crate::api::lagging::Lagging;

/// At the twelfth rules: dsk_1, lost by worker-1, the boot disk of mch_1,
/// stopped.
fn a_machine_whose_disk_is_lost() -> State {
    let mut state = State::from(proto::State {
        rules: 12,
        ..Default::default()
    });
    let Ok(_) = state.put::<Disks>(model::Disk {
        id: String::from("dsk_1"),
        ready: true,
        lost: Some(String::from("worker-1")),
        ..Default::default()
    });
    let Ok(_) = state.put::<Machines>(proto::Placed {
        id: String::from("mch_1"),
        phase: Phase::Stopped as i32,
        wanted: Phase::Stopped as i32,
        shape: Some(model::Shape {
            devices: vec![model::Device {
                kind: Some(model::device::Kind::Block(model::BlockDevice {
                    name: String::from("boot"),
                    disk: String::from("dsk_1"),
                    mount_at: None,
                })),
            }],
            ..Default::default()
        }),
        ..Default::default()
    });
    state
}

fn counted(agrees: &Lagging) -> Arc<AtomicUsize> {
    let proposed = Arc::new(AtomicUsize::new(0));
    let counting = Arc::clone(&proposed);
    *agrees.crossing.lock().expect("crossing") = Box::new(move |_| {
        counting.fetch_add(1, Ordering::Relaxed);
    });
    proposed
}

fn lost(refused: &tonic::Status) {
    assert_eq!(
        crate::failure::detail_of::<DiskLost>(refused),
        Some(DiskLost {
            disk: String::from("dsk_1"),
            worker: String::from("worker-1"),
        }),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_lost_disk_is_not_copied_nor_its_machine_started_or_captured_and_nothing_is_proposed() {
    let agrees = Lagging::level(a_machine_whose_disk_is_lost());
    let proposed = counted(&agrees);
    lost(
        &started(&agrees, String::from("mch_1"))
            .await
            .expect_err("refused"),
    );
    lost(
        &captured(
            &agrees,
            CaptureRequest {
                machine: String::from("mch_1"),
                described: None,
            },
        )
        .await
        .expect_err("refused"),
    );
    lost(
        &crate::disk::copied(
            &agrees,
            CopyRequest {
                disk: String::from("dsk_1"),
                described: None,
            },
        )
        .await
        .expect_err("refused"),
    );
    assert_eq!(proposed.load(Ordering::Relaxed), 0, "nothing is proposed");
}
